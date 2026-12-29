# WAL 重放与撕裂截断：飞机黑匣子与只认前缀的账本（wal-recovery）

> 一句话：解决“kill-9 后哪些写算数”——像飞机黑匣子：每笔账装入 32 KiB 分块的标准帧、封口盖 CRC 火漆，坏帧即停只认前缀，重开时按编号重放；源码锚点 `crates/furnacedb-kv/src/wal.rs:WalWriter/read_records/read_file_records`、`crates/furnacedb-kv/src/db/open.rs:DB::open + db/write.rs:apply_locked` 与 `scripts/crash-loop.sh`。行号会漂移，以符号名为准。

## 1 生活比喻

后厨的小票本不是随手撕张便签，而是活页夹里的标准信封：每个物理块 32 KiB，每笔记录都有 `[4 字节掩码 CRC][2 字节长度][1 字节类型]` 的封口条（7 字节头），后面跟载荷；CRC 先把类型字节算进去，再连载荷一起算，最后做 LevelDB 风格 mask。

如果一笔账很长，跨块拆成 `First/Middle/Last` 几段信封；块尾放不下 7 字节头就补零跳过。飞机失事（进程被 kill-9）后，调查员（`read_records`）从偏移 0 顺序拆信：长度越界、CRC 对不上、最后一段没配齐——立刻停止，只把前面完整记录交出来，这叫**前缀语义**。宁可丢未确认的尾，不把半截脏账当成真账。

`WalWriter::sync` 负责把小票本里自上次 sync 后的尾巴追加落盘并 `sync_all`；`DB::open` 再逐文件重放有效 `Batch` 到新的 MemTable。`scripts/crash-loop.sh` 则每天随机拉闸，验证重开后批次整批在/整批不在。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 无帧化/无 CRC | 半截写入被当有效记录，读出撕裂值 | `68f5aed` 建立 WAL 黑匣子初版 |
| 坏帧后继续读 | 断电后偏移已不可信，后面可能是错位垃圾 | `f74f507` 硬化解析边界；Rust `read_records` 遇到 CRC/长度错误直接 `break` |
| 每次 sync 全量重写 | WAL 越长写放大越狠 | `870ba01` 加 `synced_len` 增量尾写；Rust `WalWriter::sync` 保留该策略 |
| 只写不 fsync / 元数据非原子 | 已确认数据还在页缓存，或 manifest 写半截库打不开 | `f74f507` 补 fsync 与临时文件原子替换；Rust `persist_manifest_locked` |
| 自称 crash-safe 却没有证据 | 没人知道任意 kill 点究竟会丢什么 | `4db914b` 落地 `crash-loop.sh` 与全偏移截断 sweep |
| SIGKILL 后立刻 verify | 被杀进程组里还活着的写进程与 verify 抢 `MANIFEST.tmp` | `807fb27` 在 verify 前轮询等待整个进程组消失 |

## 3 怎么做

写路径：

```
Batch::encode
  → WalWriter::add_record(payload)
       循环切块：块剩余 < 7B 则补零到块尾
       每段 typ ∈ {Full, First, Middle, Last}
       emit: crc = crc32c(type, 0) → crc32c(payload, crc) → mask_crc
       写 [masked_crc u32 LE][len u16 LE][type u8][payload]
  → 需要持久化时 WalWriter::sync(path)
       无新字节且文件不存在/长度匹配 → 返回（不创建空 WAL）
       无新字节但文件长度不符 → tmp+fsync+rename 原子重写修复
       有未落盘字节且长度匹配 → 从同步点尾写并 sync_all
       长度不符（外部截断/撕裂）→ tmp+fsync+rename 全量重写并 sync_all
  → DB::apply_locked 再更新 MemTable 与序列号
```

WAL 帧布局：

```
物理块 32 KiB（WAL_BLOCK_SIZE）
+----------------+------------+--------+-------------------+-----+
| masked_crc u32 | len u16 LE | type   | payload[len]      | ... |
+----------------+------------+--------+-------------------+-----+
type: 0=Zero(块尾填充) 1=Full 2=First 3=Middle 4=Last
CRC 覆盖: crc32c([type]) 再续算 payload，最后 mask_crc
```

读/恢复路径：

```
DB::open(dir, opts)
  → opts.validate()；load_version(dir)（MANIFEST 缺失/损坏按选项处理）
  → for n in 1..(next_file+4)（next_file<4 时到 8）:
        read_file_records(wal_path(dir, n))
          → 缺文件返回空；逐帧检查块边界/padding/长度/CRC
          → CRC 不符、截断、非法长度 → break（保留此前完整记录）
          → First/Middle/Last 重组，未闭合片段丢弃
        Batch::decode 成功才重放；失败批次跳过
        点操作写入 replay MemTable；range_del 记 spans；更新 last_seq 水位
  → 有有效日志：把 replay MemTable 设为活跃表，挂起旧 WAL 待 flush 后清理
                 按原 seq 物化 range_del，持久化 MANIFEST
  → 无有效日志：新建空 MemTable 与新 WAL 编号
```

| 项 | 取值/复杂度 | 说明 |
|---|---|---|
| 物理块大小 | 32 KiB（`WAL_BLOCK_SIZE`） | 经典 WAL 块尺寸，跨块自动分片 |
| 帧头 | 7 B：`crc u32 LE + len u16 LE + type u8` | 记录长度上限由 `u16` 单帧约束 |
| 恢复代价 | O(WAL 字节数) | 顺序扫描；坏帧即停（前缀语义） |
| 同步代价 | 每次 sync 一次文件 `sync_all`（或长度不符时全量重写） | 默认 `WriteOptions { sync: true }`，可用 `sync=false` 或 `disable_wal` 换吞吐 |
| WAL 清理 | flush 成功后删除已重放/已落盘 WAL | `remove_flushed_wals_locked` 管 `replayed_wals` 与 `replay_mem_log` |
| 损坏语义 | CRC 失败 = 截断点，不是跳过；`Zero` 跳到下一块 | 批次解码失败在重放时跳过，不污染已有 MemTable |

## 4 源码实现

- `crates/furnacedb-kv/src/wal.rs`：
  - 常量 `WAL_BLOCK_SIZE = 32 * 1024`、`WAL_HEADER_SIZE = 7`；`WalRecordType { Zero, Full, First, Middle, Last }` 带 `from_u8`。
  - `WalWriter { buf: Vec<u8>, block_offset: usize, synced_len: usize }`：`new/default` 建空缓冲；`bytes_buffered` 可观测缓冲量；私有 `emit` 计算 CRC 并追加头+载荷；`add_record` 处理跨块切分、块尾补零与类型判定；`sync(path)` 无新字节且文件长度匹配时直接返回；无新字节但文件被外部截断/缺失时也走临时文件原子重写修复；长度不符统一 tmp+fsync+rename 重写，最后更新 `synced_len`；`reset` 清缓冲与偏移，供 `rotate_memtable_locked` 切换新 WAL。
  - `read_records(data: &[u8]) -> Vec<Vec<u8>>`：不返回 `Result`，设计上把截断当正常恢复路径。用 `get_u32_le`/`get_u16_le` 取头；`typ_int == 0 && length == 0` 跳到下一块；`data.len() - off < 7 + length` 或 CRC 不匹配立即 `break`；CRC 合法但 `typ_int > 4` 也立即 `break`（不再跳过未知类型）；重组 `Full` 与 `First/Middle/Last`，孤立 `Middle/Last` 忽略。`read_file_records` 读取文件，`NotFound` 视为空，其他 IO 错误返回 `Err(Error::Io)`。
  - `zig_vector_wal` 对照 `testdata/zigvec/wal.bin` 验证逐字节兼容；`hostile_wal_every_truncation_prefix` 对每个字节切口断言输出是记录前缀；`hostile_wal_records_bounded` 用 `FURNACE_SEED` 驱动的确定性变异跑 300 轮。
- `crates/furnacedb-kv/src/db/{write,flush,open,keyspans}.rs`：`apply_locked`（`db/write.rs`）在写 MemTable 前调用 `self.log.add_record(&enc)`，`wopts.sync` 为真时 `sync_wal_locked` 调 `WalWriter::sync`；`rotate_memtable_locked` 分配新 `log_num`、把旧表推入 `immutables`、`log.reset()`、同步新 WAL 并持久化 manifest；`flush_immutables_locked`（`db/flush.rs`）成功落盘并登记 L0 后，先由 `remove_flushed_wals_locked` 调用 `persist_keyspans_if_dirty_locked` 把 `RANGEDELS/RANGEKEYS` 侧车原子落稳，再清除对应 `.log`（否则只存在于 WAL 的区间键会随日志删除丢失）。`DB::open`（`db/open.rs`）负责日志扫描、`Batch::decode`、重放回放表、严格 `load_keyspans`、range_del 物化与 manifest 持久化；`persist_manifest_locked` 写 `MANIFEST.tmp`、`fsync_path`、`fs::rename`、再写 `CURRENT`（没有目录 fsync）。
- 错误与所有权：`Batch::decode` 对截断/非法 kind/超界计数返回 `Error::Corruption`，重放循环选择跳过坏批次，但 manifest 损坏会让 `DB::open` 直接失败；WAL `sync`/文件读返回 `Result`，错误经 `Error::from_io` 保留 `ErrorKind`。payload 均是 owned `Vec<u8>`，`WalWriter` 由 `DbInner` 持有，无手工释放。
- 崩溃脚本 `scripts/crash-loop.sh`：建 40 批×50 行（`v = id*7`）顺序 `INSERT`，随机时刻对后台进程组 `kill -9 -- -$WPID`，轮询 `kill -0 -- -$WPID` 直到整组退出，再跑 `verify` 与 SQL `SELECT`，用 `awk` 断言“批次 full×k 后 empty×(n-k)”且无 `PARTIAL`/`HOLE`、无撕裂值。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` 首提交建立 32 KiB 分块 WAL 与恢复重放；`870ba01` 加 `synced_len` 增量同步、避免每次全量重写；`f74f507` 安全大扫除补 `checkedSlice` 边界检查、WAL/blob fsync、manifest 临时文件原子替换；`4db914b` 新增 `scripts/crash-loop.sh`、WAL 全偏移截断 sweep 与 blob GC 重跑。详见 `../.commit/68f5aed-lsm-foundation.md`、`../.commit/870ba01-perf-caches-pruning.md`、`../.commit/f74f507-security-hardening.md`、`../.commit/4db914b-crash-evidence.md`。
- Rust 完整移植 `fbaf754`：用 `Vec<u8>`/`Result` 重写 `wal.rs`，保持与 `testdata/zigvec/wal.bin` 逐字节一致；`DB::open` 继承旧日志清理与 range-del 补偿（避免重放旧 WAL 让 merge 操作数复活，见 `stale_wal_replay_does_not_resurrect_merge_operands`），并让 `Buffer` 增量 sync 在外部截断时整文件重写；新增 `db_corrupt_wal_tail_and_corrupt_sst_do_not_panic`。
- 架构分层 `85366eb`：DB 启动/写/flush/侧车拆到 `src/db/` 子模块，修复区间侧车在 flush 删 WAL 前未落盘的问题，并让损坏侧车在 `DB::open` 直接返回 `Corruption`（回归 `db_range_key_survives_wal_removal_without_close`、`db_corrupt_keyspan_sidecars_fail_open_loudly`）。
- 后续修复 `c2c5a15`：补齐懒迭代/快照克隆 parity；`6a0ad94` 稳定墙钟回环网络测试；`807fb27` 在 crash-loop 中等待 SIGKILL 进程组完全消失后再 `verify`，修复高负载 CI 上 `MANIFEST.tmp`/`CURRENT` 与残留写进程竞争导致的偶发 `ENOENT`（详见 `../.commit/807fb27-raft-removal-and-crash-wait.md`）。

## 6 动手玩

1. WAL 帧、截断与字节向量：

```sh
cargo test -p furnacedb-kv --lib wal_roundtrip_fragmentation_and_truncation
cargo test -p furnacedb-kv --lib hostile_wal_every_truncation_prefix
cargo test -p furnacedb-kv --lib hostile_wal_records_bounded
cargo test -p furnacedb-kv --lib zig_vector_wal
```

2. 重放与损坏尾部：

```sh
cargo test -p furnacedb-kv --lib db_basic_put_get_delete_reopen_wal
cargo test -p furnacedb-kv --lib db_corrupt_wal_tail_and_corrupt_sst_do_not_panic
cargo test -p furnacedb-kv --lib wal_replay_collision_and_old_wal_cleanup
cargo test -p furnacedb-kv --lib wal_replay_tolerates_invalid_empty_range_key
```

3. 真 kill-9 循环（先编译 release）：

```sh
cargo build --release --workspace
BIN=./target/release/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 3
```

预期：随机杀 3 轮，每轮 `iter N ok`，最后 `ALL 3 ITERS PASSED`；`verify` 必须退出 0，SQL 行只能是若干完整 50 行批次。

4. 小 Rust 实验（手搓 WAL 并逐字节截断）：

```rust
use furnacedb_kv::{read_records, WalWriter, WAL_BLOCK_SIZE};

fn main() {
    let mut w = WalWriter::new();
    w.add_record(b"alpha");
    let big = vec![7u8; WAL_BLOCK_SIZE + 99];
    w.add_record(&big);
    w.add_record(b"omega");
    assert_eq!(read_records(&w.buf).len(), 3);

    for cut in 0..=w.buf.len() {
        let recs = read_records(&w.buf[..cut]);
        assert!(recs.len() <= 3);
        let total: usize = recs.iter().map(Vec::len).sum();
        assert!(total <= cut); // 永不 panic，也不凭空多出字节
    }
    println!("every cut is a safe prefix");
}
```

## 7 自测 3 问

1. **问：为什么坏帧后面全丢，而不是跳过坏帧继续读？**
   <details><summary>答案</summary>掉电撕裂后，帧头里的长度本身也可能不可信；跳过坏帧意味着你假设下一段偏移还对齐，实际可能是错位垃圾。前缀语义（`[0..K)` 完整生效，`[K..)` 丢弃）是唯一能从日志损坏中确定性推出的安全边界，Crash 后未 fsync 的尾巴本来就可以丢。</details>

2. **问：`WalWriter::sync` 和 `DB::sync_all` 到底做了什么？**
   <details><summary>答案</summary>`WalWriter::sync` 把自 `synced_len` 之后的新字节追加写入当前 WAL 文件并调用文件 `sync_all`；若发现磁盘长度与 `synced_len` 不符，则用内存中完整缓冲重写并同步。`DB::sync_all` 还会持久化 `MANIFEST`（tmp+fsync+rename）与 `RANGEKEYS/RANGEDELS`。注意 Rust 实现没有目录 fsync，目录项掉电风险由当前实现诚实保留。</details>

3. **问：`disable_wal = true` 或 `WriteOptions { sync: false }` 什么时候能用？**
   <details><summary>答案</summary>只在可丢数据、纯压测或上层另有可靠日志时使用；默认 `Options::default().disable_wal == false`、`WriteOptions::default().sync == true`。关掉 WAL 后写入仍会进 MemTable 并在 flush 后落 SST，但进程在 flush 前崩溃，MemTable 中的写会全部丢失；`sync=false` 只省 fsync，仍保留 WAL 记录供正常重启重放。</details>

## 8 误区与扩展

- **误解“CRC 对不上就跳过那一帧继续往后读”。** 纠正：WAL 遇到 CRC 失败或长度越界会立即 `break`，只返回前面的完整记录；`Zero` 填充类型只是块尾对齐，不是数据记录。
- **误解“未知帧类型可以跳过继续读”。** 纠正：`6286c5d` 起 `read_records` 先校验 CRC 不匹配立即停；即使 CRC 合法，`type > 4` 也立即停止（跳过未知帧会重同步进垃圾/伪造数据）。`Batch::decode` 对非法 kind 返回 `Corruption`，重放时跳过坏批次。
- **误解“WAL 越大越安全”。** 纠正：WAL 越大重启越慢；flush 落盘并持久化 manifest 后 `remove_flushed_wals_locked` 会删除已重放旧日志，靠定期 flush/轮转控制恢复时间。
- **误解“crash-loop 通过 = 数据全在”。** 纠正：脚本证明的是“任意 kill 点后能干净重开 + 批次前缀性 + 值函数无撕裂”，即已确认前缀不丢且不出现半批/空洞；未 fsync 的尾部丢失是允许的，真正的数据保全仍要靠 `sync=true`、副本与备份。

延伸阅读：[WAL 黑匣子](../docs/03-WAL-黑匣子.md)、[种子与恶意输入](../docs/20-种子与恶意输入.md)、[WAL 数据结构](../.data-structures/wal.md)、[Batch](../.data-structures/batch.md)、[Manifest](../.data-structures/manifest.md)、[安全硬化手记](../.commit/f74f507-security-hardening.md)、[崩溃证据手记](../.commit/4db914b-crash-evidence.md)、[crash-loop 进程组修复](../.commit/807fb27-raft-removal-and-crash-wait.md)、[CRC 校验](crc.md)。
