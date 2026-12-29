# 点单先记账：WAL 的 32KB 帧、fsync 与撕裂尾

> 一句话：`crates/furnacedb-kv/src/wal.rs` 的 `WalWriter` / `read_records` / `read_file_records` 实现 32KB 分块、7 字节头、CRC32C 封账的先写日志后改内存；`crates/furnacedb-kv/src/db/write.rs:apply_locked` 里先记 WAL 再进 MemTable，`crates/furnacedb-kv/src/db/open.rs:DB::open` 用 `read_file_records` 重放恢复。（符号以源码为准）

## 1 生活比喻

饭馆有条铁律：服务员接到点单，先在防油小本上记一笔（WAL），再喊厨房开火（改 MemTable）。哪怕厨房突然着火（进程被 `kill -9` 或掉电），小本还在；重开后照本把没做完的单子补上，已经答应客人的菜绝不丢。

小本用的是 32KB 一页的方格纸（`WAL_BLOCK_SIZE = 32 * 1024`），每条记录开头贴 7 字节邮票（`WAL_HEADER_SIZE = 7`）：4 字节 masked CRC32C + 2 字节长度 + 1 字节类型。一句话写不下就跨页：首页贴 `First`、中间页贴 `Middle`、尾页贴 `Last`，一页能装下就贴 `Full`；一页只剩不到 7 字节时用零填满（`Zero` 补零），下一页从头再来。关店时把本子按页刷进保险柜（`sync` → `sync_all`），早上开店从第一页念到第一条坏页为止（`read_records`）——坏页之后的全部不要，宁可少认，不可错认。

## 2 为什么需要它

MemTable 在内存里，进程一死就没了。WAL 提供“已确认写的持久化前缀”，并满足三条 LSM 恢复需求：

1. **写前记账**：`DB::apply_locked` 先给 `Batch` 分配 `seq = last_seq + 1`，编码成 batch 字节，`log.add_record(&enc)`，按 `WriteOptions.sync`（默认 `true`）调 `sync_wal_locked`，然后才 `mem.apply_batch` 和 `last_seq = new_last`；
2. **批量原子性**：一个 `Batch` 编成一条逻辑 WAL 记录（可能跨多个物理块），恢复时整条重组后再 `Batch::decode` 并依次应用；撕裂的尾记录被丢弃，不会出现“半个 batch”；
3. **窗口回收**：flush 把旧 MemTable 写成 SST 并持久化 manifest 后，`remove_flushed_wals_locked` 删除对应 `log_num` 的 WAL；重开的 DB 会用新编号继续写，避免旧日志被重复回放。

相关旋钮：`Options::disable_wal`（跳过 WAL 写入，牺牲崩溃持久性）、`Options::wal_dir`（把 WAL 放到单独目录）、`WriteOptions { sync }`（`DB::set_with_options` 可关闭单次 fsync）、`DB::log_data`（只进 WAL 不进键空间的负载，随 batch 走同一写路径）。

## 3 长什么样

```
物理文件 = 连续若干 32KiB 逻辑块（最后一块可不满）：
块内每条记录：
+--------------------+-----------------+----------------+-------------------+
| masked_crc32c u32LE| length u16 LE   | type u8        | payload[length]   |
+--------------------+-----------------+----------------+-------------------+
  7B header；CRC32C 覆盖 [type 字节] ++ payload，再 mask_crc

type 枚举 WalRecordType (#[repr(u8)])：
  Zero=0（补零/跳过本块）  Full=1（完整记录）
  First=2                  Middle=3                Last=4

跨块示例：payload = 100KB（32KiB 块，header 7B）
  块0: First  (32761B)  →  块1: Middle (32768B)  →  块2: Middle (32768B) ...
  → 块3: Last (剩余)，最后再读记录时由 read_records 拼回原 payload
块尾剩余 < 7B：写 0 填充到块边界，block_offset 归零
```

| 常量/字段 | 值/类型 | 含义 |
|---|---|---|
| `WAL_BLOCK_SIZE` | `32 * 1024` | 物理分块大小 |
| `WAL_HEADER_SIZE` | `7` | 4B masked CRC + 2B 长度 + 1B 类型 |
| `WalRecordType` | `Zero=0, Full=1, First=2, Middle=3, Last=4` | `from_u8` 私有，未知字节返回 `None` |
| `WalWriter.buf` | `pub Vec<u8>` | 内存中已帧化的全部 WAL 字节 |
| `WalWriter.block_offset` | `pub usize` | 当前块内已写偏移，用于算 `leftover/avail` |
| `WalWriter.synced_len` | `pub usize` | `buf` 中已落盘的前缀长度 |
| `WalWriter::add_record` | `pub fn(&mut self, payload: &[u8])` | 只追加到 `buf`，不分片错误、不返回 `Result` |
| `WalWriter::sync` | `pub fn(&mut self, path: impl AsRef<Path>) -> Result<()>` | 尾写 + `sync_all`；尺寸不符则全量重写修复 |
| `WalWriter::reset` | `pub fn(&mut self)` | 清空 `buf`、归零 `block_offset`/`synced_len` |
| `read_records` | `pub fn(data: &[u8]) -> Vec<Vec<u8>>` | 容错重组逻辑记录，坏/截断即停并返回已完整前缀 |
| `read_file_records` | `pub fn(path) -> Result<Vec<Vec<u8>>>` | 缺失文件返回 `Ok(vec![])`，其他 I/O 错返回 `Err` |
| `WalWriter` derive | `Clone, Debug, Default` | 内存对象，无长期打开的 `File` 句柄 |

复杂度：

| 操作 | 代价 | 说明 |
|---|---|---|
| `add_record` | O(payload 长度) | 内存切帧，每片算一次 CRC32C；每 32KB 至多一次 7B header + 补零 |
| `sync` | O(未落盘 tail) 写 + fsync；异常时 O(全部 buf) 重写 | `buf.len() == synced_len` 时直接返回；不重复 fsync |
| `read_records` | O(文件字节数) | 一遍扫描，坏 CRC/截断立即 `break`，返回之前完整记录 |
| 空间 | O(写入量) | 由 flush 后的 `remove_flushed_wals_locked` 与轮转回收 |

## 4 源码实现

`crates/furnacedb-kv/src/wal.rs` 核心签名：

```rust
pub struct WalWriter { pub buf: Vec<u8>, pub block_offset: usize, pub synced_len: usize }
impl WalWriter {
    pub fn new() -> Self;
    pub fn bytes_buffered(&self) -> usize;
    pub fn add_record(&mut self, payload: &[u8]);
    pub fn sync(&mut self, path: impl AsRef<Path>) -> Result<()>;
    pub fn reset(&mut self);
}
pub fn read_records(data: &[u8]) -> Vec<Vec<u8>>;
pub fn read_file_records(path: impl AsRef<Path>) -> Result<Vec<Vec<u8>>>;
```

- **帧格式与 CRC**：`emit(typ, payload)` 先算 `crc32c(&[typ as u8], 0)` 再对 payload 链式算 `crc32c(payload, crc)`，用 `mask_crc` 旋转加常数掩盖后写 4 字节 LE，再写 `payload.len() as u16` LE 与 type 字节，最后追加 payload；`block_offset += 7 + payload.len()`。`add_record` 不碰文件：空 payload 的 `while !remaining.is_empty()` 一次都不进（不产生记录）；否则循环取 `leftover = WAL_BLOCK_SIZE - block_offset`，若 `leftover < WAL_HEADER_SIZE` 就向 `buf` 补 `leftover` 个 0 并重置 `block_offset = 0`；计算本片容量 `avail = 32768 - block_offset - 7`，取 `frag_len = min(avail, remaining.len())`，按“是否首片/是否尾片”选 `Full/First/Middle/Last` 发出，剩余切片继续。
- **`sync` 的增量与修复两条路**：`sync` 先比较 `buf.len() == synced_len`，相等直接 `Ok(())`。否则以 `OpenOptions::new().write(true).open(path)` 打开（`NotFound` 时用 `create(true).write(true).truncate(false)` 创建），读 metadata：若 `meta.len() != synced_len as u64`（文件被外部截断、写过垃圾或上一次半落），标记 `repaired = true` 并放弃尾写，`drop(f)` 后用 `std::fs::write(path, &self.buf)` 全量覆盖并重新 `open(write)` + `sync_all()`；否则 `seek(SeekFrom::Start(synced_len))` + `write_all(&buf[synced_len..])` + `sync_all()`。成功后更新 `synced_len = buf.len()`。所有 I/O 错经 `Error::from_io` 映射成保留 `ErrorKind` 的 `Error::Io`，没有裸 `unwrap`。`reset` 清空缓冲，供 `DB::rotate_memtable_locked` 切新日志号后复用同一个 `WalWriter` 对象。
- **读侧的容错语义**：`read_records` 是纯函数，返回 `Vec<Vec<u8>>`（不是 `Result`）。主循环条件 `off + WAL_HEADER_SIZE <= data.len()`；若当前块剩余不足 7 字节，直接跳到下一块边界 `off += 32KiB - block_off`；读 header 用 `get_u32_le/get_u16_le` 越界返回 `None` 即 `break`；`typ == 0 && length == 0` 视为零填充跳到下一块；若剩余字节不足 `7 + length` 则 `break`（撕裂尾）；`typ > 4` 时按 `length` 合法前提下跳过该条（不拼进结果）；CRC 重算不匹配立即 `break`。`Full` 直接产出记录；`First` 清空 `cur` 置 `in_fragment=true`；`Middle` 仅在 `in_fragment` 时续拼；`Last` 在 `in_fragment` 时拼接并产出；`Zero` 忽略。因为遇坏即停，结果永远是文件中“从头开始连续完整的逻辑记录前缀”。`read_file_records` 读到 `NotFound` 返回 `Ok(Vec::new())`，其余 I/O 错返回 `Err`。
- **DB 写路径接线（`db/write.rs`、`db/open.rs`）**：`apply_locked(&mut Batch, WriteOptions)` 先 `check_writable()`（只读/关闭返回 `ReadOnly`/`Closed`），空 batch 直接返回；先校验 `range_keys` 的 kind 与 `start < end`（非法区间返回 `Corruption`/`EmptyRange`，避免把坏 batch 写进日志后再失败——即 `invalid_range_key_does_not_poison_wal` 测的语义）；然后 `dirty = true`、`base = last_seq + 1`、`b.seq = base`、`enc = b.encode()`；若非 `disable_wal` 则 `log.add_record(&enc)`，`wopts.sync` 为真时 `sync_wal_locked()`（拼出 `wal_path(wal_dir(), wal_num)` 调 `log.sync`）；更新 `metrics.wal_bytes/log_data_bytes`；接着 `mem.apply_batch(b, base)`、处理 range-dels/range-keys、`last_seq = new_last`、记录事务冲突索引、`maybe_rotate_and_flush_locked()`。`rotate_memtable_locked` 分配新 `log_num`、把旧 MemTable 推入 `immutables`、`log.reset()`、对新 WAL 调 `sync_wal_locked()` 物化空文件并持久化 manifest；flush 删除旧 WAL 前先通过 `persist_keyspans_if_dirty_locked` 落稳区间侧车，避免只存在于 WAL 的区间键随日志删除而丢失。
- **恢复路径（`DB::open`）**：打开时按 `wal_dir()`（`Options::wal_dir` 非空用它，否则用 DB 目录）扫描编号 `1..upper`（`upper = next_file + 4`，`next_file < 4` 时取 8）的 `.log` 文件，`read_file_records` 返错或为空就跳过；对每条逻辑记录 `Batch::decode(payload)`，解码失败就 `continue`（坏 batch 不拖垮整个库）；若 `batch.seq == 0` 用 `replayed_max + 1` 兜底；点操作按 `base + idx` 写入 `replay_mem`，同时重建 `inner.range_dels`/`range_keys` 并记录 `ReplaySpan` 供后续 `materialize_range_del`；更新 `next_file` 至少大于最大 WAL 编号，记录 `replayed_wals`。若存在活日志，把重放结果作为 `inner.mem` 并分配新的 `wal_num`，flush 该重放 MemTable 后 `remove_flushed_wals_locked` 会一并删除 `replayed_wals` 中的旧文件；没有活日志则创建空 MemTable 和新 WAL 编号并持久化 manifest。
- **所有权与与旧实现差异**：`WalWriter` 只拥有内存 `Vec<u8>`，不长期持有 `File`，每次 `sync(path)` 临时打开/创建并同步，`Drop` 自动释放缓冲；`DB` 中由 `Mutex<DbInner>` 保护 `log` 与 `wal_num`。Zig 原版 `readRecords` 返回错误联合与 `ArrayList`，Rust 版 `read_records` 无分配失败/错误分支可恢复，直接返回已完整前缀；`sync` 保留 `synced_len` 增量尾写与尺寸不符时的全量重写修复；`read_file_records` 把缺失文件当空日志是 Rust 版的显式约定。WAL 物理格式与 Zig 真值向量 `testdata/zigvec/wal.bin` 逐字节兼容。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交建立 `src/kv/wal.zig`，32KB 分块、7B 头、masked CRC32C、`Zero/Full/First/Middle/Last` 帧型与重组一次到位，被 `batch.zig` 的 WAL 负载编码直接使用。
- **`870ba01`**：WAL 增量 `sync`——新增 `synced_len`，只写 `buf[synced_len..]` 尾巴，文件尺寸与 `synced_len` 不一致时退回全量重写，消除每次 sync 全量覆写的写放大。
- **`f74f507`**：安全加固把 WAL/blob 落盘统一走 fsync，manifest 改 tmp+fsync+rename，解析收敛到 `checkedSlice`；同轮修正 range-del 重放复活问题。
- **`ab92fea`**：接线 `on_wal_created` 事件（在 rotate 分配新编号时触发）、多处 seq 记账改按 `Batch::point_len()`，并统一墓碑编码分支。
- **`4db914b`**：断电证据——新增 `scripts/crash-loop.sh`（随机 `kill -9` + verify + 批次前缀断言 + `v == id*7` 值函数），hostile 测试增加 WAL 全偏移截断 sweep，把“任意切点都是记录前缀”变成常驻测试。
- **Rust 移植 `fbaf754`**：落地 `wal.rs` 的 `WalRecordType` `#[repr(u8)]`、`WalWriter { buf, block_offset, synced_len }`、容错 `read_records -> Vec<Vec<u8>>`、`read_file_records`（缺失文件→空）、`DB::open` 重放循环与 `replayed_wals` 回收；`write` 路径用 `Error::from_io` 映射 I/O 错，读侧越界访问统一走 `get_u16_le/get_u32_le`，库路径零 panic；新增 `zig_vector_wal`、`hostile_wal_records_bounded`、`hostile_wal_every_truncation_prefix` 等测试。
- **`c2c5a15`（PR #1 Rust 补齐）**：懒迭代器对拍覆盖多轮写/删/flush/compact，WAL 重放与快照恢复的正确性由既有 `db_*_wal*` 测试承接；`80484c8` 合并 PR #1。
- **`807fb27`**：crash-loop 在 `kill -9` 后轮询等待整个进程组消失再跑 `verify`，避免高负载下残留的 `sql` 写进程与 `verify` 争抢固定 `MANIFEST.tmp` 名称导致偶发 `ENOENT`（不是 WAL 格式问题，但直接关系断电恢复测试的可靠性）。

## 6 动手玩

实验 1——分片、截断与真值向量：

```sh
cargo test -p furnacedb-kv --lib wal::tests::wal_roundtrip_fragmentation_and_truncation
cargo test -p furnacedb-kv --lib wal::tests::zig_vector_wal
cargo test -p furnacedb-kv --lib wal::tests::hostile_wal_records_bounded
cargo test -p furnacedb-kv --lib wal::tests::hostile_wal_every_truncation_prefix
```

第一条对 32KB 块做 2 倍多长的 payload 分片并逐字节截断 0..=len 验证只得到合法前缀；最后一条对三条记录的所有字节切口断言结果始终是 `[a]`、`[a,bb]`、`[a,bb,ccc]` 之一。

实验 2——撕裂尾与崩溃循环：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-wal
./target/release/furnacedb put /tmp/ds-wal a 1
./target/release/furnacedb put /tmp/ds-wal b 2
ls -t /tmp/ds-wal/*.log              # 每次 put 会轮转 WAL，取最新的一个
latest=$(ls -t /tmp/ds-wal/*.log | head -1)
printf 'xx' >> "$latest"              # 模拟写到一半掉电
./target/release/furnacedb get /tmp/ds-wal a   # 仍应输出 1
./target/release/furnacedb verify /tmp/ds-wal  # ok: ... levels, ... files, ... entries
BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10
```

> 若追加字节恰好构成完整记录头而非撕裂尾，`verify` 可能报 `Corruption`；用 `printf 'xx'` 只有 2 字节，不够 7 字节头，读取端会直接忽略这段尾巴。

实验 3——DB 级 WAL 测试与 Rust 小练习：

```sh
cargo test -p furnacedb-kv --lib db::tests::db_basic_put_get_delete_reopen_wal
cargo test -p furnacedb-kv --lib db::tests::db_corrupt_wal_tail_and_corrupt_sst_do_not_panic
cargo test -p furnacedb-kv --lib db::tests::stale_wal_replay_does_not_resurrect_merge_operands
cargo test -p furnacedb-kv --lib db::tests::wal_replay_collision_and_old_wal_cleanup
cargo test -p furnacedb-kv --lib db::tests::invalid_range_key_does_not_poison_wal
```

```rust
use furnacedb_kv::{read_records, WalWriter, WAL_BLOCK_SIZE};
let mut w = WalWriter::new();
w.add_record(b"hello");
let big = vec![7u8; WAL_BLOCK_SIZE * 2 + 123];
w.add_record(&big);
w.add_record(b"tail");
let recs = read_records(&w.buf);
assert_eq!(recs.len(), 3);
assert_eq!(recs[0], b"hello");
assert_eq!(recs[1], big);
assert_eq!(recs[2], b"tail");
// 取 buf 中点截断：它落在 big 的分片中途，结果只剩完整的 hello
let cut = w.buf.len() / 2;
assert_eq!(read_records(&w.buf[..cut]), vec![b"hello".to_vec()]);
```

再思考：`WalWriter::reset` 后 `synced_len` 是否归零？为什么 rotate 后旧文件要等 flush 完成、manifest 持久化后才能删？

## 7 自测 4 问

1. WAL 的 7 字节头里分别是什么？CRC 覆盖哪些字节？
   <details><summary>答案</summary>4 字节小端 masked CRC32C + 2 字节小端 payload 长度（u16，单片上限 32761 字节）+ 1 字节记录类型。CRC32C 先以 type 字节为初始输入再链式吃 payload，最后 `mask_crc` 旋转加 `0xa282ead8` 写入头部，不覆盖长度字段本身。</details>

2. 一个块只剩 5 字节时 `add_record` 怎么办？读取端怎么同步跳过？
   <details><summary>答案</summary>剩余 `< WAL_HEADER_SIZE(7)` 放不下任何记录头，`add_record` 用 0 填满这 5 字节并把 `block_offset` 重置为 0，下一条记录从下一块开头写。`read_records` 发现当前块剩余 `< 7` 字节直接 `off += 32KiB - block_off` 跳到下一块；若恰好在块首读到全零 header（type=0 且 length=0）也跳到下一块。</details>

3. `synced_len` 的作用是什么？`sync` 什么时候走全量重写？
   <details><summary>答案</summary>它记录 `buf` 中已经落盘的前缀长度，正常 `sync` 只 `seek(synced_len)` 写 `buf[synced_len..]` 并 `sync_all`。如果打开文件后发现 `metadata.len() != synced_len`（外部截断、半截写、文件被改动），说明磁盘状态与内存前缀假设不一致，就改用 `std::fs::write(path, &buf)` 全量覆盖并再次 fsync，然后更新 `synced_len`。</details>

4. 读到一条 CRC 错误的记录后，为什么不再继续尝试后面的字节？`read_records` 为什么返回 `Vec` 而不是 `Result`？
   <details><summary>答案</summary>WAL 是“前缀有效”的日志：坏记录可能是撕裂尾、位翻转或对齐错位，继续往后解析无法区分“后面的有效记录”与“碰巧通过 CRC 的垃圾”，会破坏原子 batch 语义；直接停止只返回之前完整记录最安全。`read_records` 对字节输入没有外部可恢复错误（越界读用 checked getter 变 `None` 然后 break），分配失败由 Rust OOM 处理，因此返回纯 `Vec<Vec<u8>>`；真正区分文件 I/O 错误由 `read_file_records -> Result` 负责。</details>

## 8 误区与扩展

- **误区 1：“WAL 里存的是 key/value 明文表”** → 纠正：WAL 只是不透明帧层，payload 是 `crates/furnacedb-kv/src/batch.rs:Batch::encode` 的原子批次编码（含点操作、range-del、range-key、log_data 等）；WAL 自己只负责分块、CRC、类型与重组，不解释键值语义。
- **误区 2：“`sync` 等于 `write`”** → 纠正：`write_all` 只进操作系统页缓存，进程崩溃可能仍存活但掉电/内核崩溃会丢；`sync` 里调用 `sync_all()`（fsync）后才算落盘。`WriteOptions::default().sync = true`，但 `set_with_options(..., WriteOptions { sync: false })` 或 `disable_wal` 会放弃这条保证。
- **误区 3：“坏了一条记录就跳过它继续读后面的”** → 纠正：`read_records` 遇截断/CRC 错/非法长度立即 `break`，结果只保留此前完整记录前缀；这是“宁可少认不可错认”的崩溃恢复前提，`hostile_wal_every_truncation_prefix` 对每个字节切口断言这一点。
- **误区 4：“`DB::open` 重放 WAL 后旧 `.log` 立刻删除”** → 纠正：重放出的 MemTable 仍活跃时旧 WAL 要保留到它被 flush 成 SST 且 manifest 持久化之后，`remove_flushed_wals_locked` 才会清理该 `log_num` 及 `replayed_wals`；期间 `next_file`/`wal_num` 分配会跳过已占用编号（`wal_replay_collision_and_old_wal_cleanup` 锁定）。
- **下一步**：读 [Manifest](manifest.md) 看 flush 后如何记录版本并安全停用旧 WAL → [Batch](batch.md) 看写批编码 → [内存表](memtable.md) 看重放后的 MemTable；扩展阅读 `../docs/03-WAL-黑匣子.md`、`../.algorithms/wal-recovery.md`、`../.algorithms/crc.md`、`../.commit/4db914b-crash-evidence.md`、`../.commit/f74f507-security-hardening.md`、`../.commit/870ba01-perf-caches-pruning.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
