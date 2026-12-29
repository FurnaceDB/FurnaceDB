# 脏水测试电池：喂解析器喝脏水，只许拒收、不许爆管（hostile）

> 一句话：解决“解析器遇到坏人怎么办”——像验收新水管：全偏移截断、位翻转、坏版本/标签、恶意长度、随机垃圾全灌一遍，只能干净返回错误；源码锚点 `crates/furnacedb-kv/src/util/encoding.rs:decode_uvarint/checked_slice`（门面 `util.rs` 重导出），以及分布在各 crate `#[cfg(test)]` 里的 hostile 用例（`crates/furnacedb-kv/src/{wal,sstable,batch,manifest,blob}.rs` 与 `util/tests.rs`、`table_reader/{header,iter,tests}.rs`、`crates/furnacedb-sql/src/tests/exec.rs`、`crates/furnacedb-vec/src/tests/{codec,index}.rs`、`crates/furnacedb-raft/src/{codec,node,persist,store}.rs`、`crates/furnacedb-replication/src/tests/`）。行号会漂移，以符号名为准。

## 1 生活比喻

新水管验收不能只放清水：老师傅端来一桶“脏水”往管口灌——

- **锯短的水管**：把合法 WAL/SST/manifest/wire 帧在**每一个字节偏移**截断；
- **掺沙子的水**：合法帧后面追加随机尾字节，看严格解码器是否拒绝；
- **塞石头**：改版本号、消息 tag、枚举 kind、压缩 ctype；
- **高压水枪**：把长度/计数改成 `u32::MAX`、varint 连续十个 `0x80`、压缩声明输出 4 GiB；
- **随机浑水**：确定性 PRNG 生成随机字节或少量位翻转。

合格水管只允许两种表现：要么正常解出合法子集（比如 WAL 前缀），要么返回 `Err(Error::Corruption/Truncated/Overflow/TooLarge/...)`；绝不允许 panic、越界读、OOM 狂分配、静默解析出错误数据。Rust 版还免去了历史 Zig 测试里 testing allocator 的泄漏检查——所有缓冲都是 `Vec`/`Arc`/`Mutex`，RAII 自动释放，但“结果必须有界且不崩”的断言一条不少。

## 2 为什么需要它

| 不灌脏水 | 后果 | 仓库里的对应历史 |
|---|---|---|
| varint 没有十字节上限 | 十个 `0x80` 继续移位可触发 panic（真 bug 1） | `104d6f2` 修 `decodeUvarint`，第 10 字节延续/末字节 >1 即 `Overflow` |
| `TableReader::open` 失败不清理部分状态 | 脏 SST 让打开半途返回却泄漏内存（真 bug 2） | `104d6f2` 修清理；Rust `Arc`/`Vec` ownership 自然无泄漏，仍保留失败路径测试 |
| 压缩长度直接按声明分配 | 恶意 preamble 声称数 GB 触发 OOM-killer | `f74f507`/`5e1dbca` 历史加 1 GiB 上限；Rust Snappy/LZ4/Zstd 同样封顶（`6286c5d` 收紧到 64 MiB） |
| 只测合法输入与正常路径 | 上线后一条脏 SQL/坏块就能打崩进程 | `496680d` 起 SQL hostile、`46b5dbf` 向量 hostile、`4db914b` WAL 全偏移截断；Rust 分 crate 移植电池 |
| 解析用裸切片/`unwrap` | 越界或坏枚举在库代码里 panic | `f74f507` `checkedSlice` 收口；Rust `fbaf754` 清掉非测试路径所有 `unwrap/expect/panic!` |

## 3 怎么做

电池四象限（`FURNACE_SEED` 只改变“哪几枪打在哪”，不改变断言）：

```
1. 全偏移截断：
     for cut in 0..=valid.len():
        parse(&valid[..cut])  → 只能是合法前缀或 Err(...)，绝不 panic/越界
2. 位翻转/变异：
     确定性 xorshift64* 选 1..3 个字节 XOR 随机非零值；解析结果长度/条目有界
3. 尾赃/随机垃圾：
     append 随机字节 或 生成随机输入；严格格式必须拒绝，WAL 只保留完整前缀
4. 恶意长度/计数/标签：
     u32::MAX 计数、11 字节 varint、声明输出 >64 MiB、未知版本/tag/ctype/kind
     → 在分配前快速返回 Overflow/TooLarge/Corruption/UnsupportedCompression
```

当前 Rust 仓库里的电池清单（全部是真实存在的测试模块，不是单一 `hostile_test.rs`）：

| 对象 | 测试名（`crate::path`） | 灌法与断言 |
|---|---|---|
| WAL 帧 | `furnacedb-kv::wal::tests::hostile_wal_records_bounded` | `FURNACE_SEED` 派生种子，300 轮截断/位翻转/垃圾；输出总字节 ≤ 输入长度 |
| WAL 全偏移 | `furnacedb-kv::wal::tests::hostile_wal_every_truncation_prefix` | 对三记录缓冲每个 `cut` 断言结果是原记录前缀 |
| varint/切片 | `furnacedb-kv::util::tests::varint_roundtrip` / `checked_slice_bounds` | 十连 `0x80` → `Overflow`；越界切片 → `Corruption` |
| Batch | `furnacedb-kv::batch::tests::batch_hostile_u32_counts_fail_fast` | `u32::MAX` 操作数/超长扩展计数快速失败 |
| SST 构建器/块 | `furnacedb-kv::sstable::tests::hostile_restart_count_and_order` | 超大 restart 数、乱序 key、重复 finish、未知 ctype 干净报错 |
| SST 文件 | `furnacedb-kv::table_reader::tests::sstable_hostile_inputs_never_panic` | 每 7 字节截断 + 200 轮截断/翻转/垃圾/尾赃；`open/ensure/get/block_iterator` 都不 panic |
| Manifest | `furnacedb-kv::manifest::tests::manifest_hostile_inputs` | 每个长度截断 + 尾部追加 `x` 都拒绝 |
| Blob | `furnacedb-kv::blob::tests::blob_hostile_offsets` | 空/短输入、`offset=u64::MAX` 返回 `Corruption` |
| 压缩 | `snappy_known_literal_vector_and_hostile`、`lz4_hostile`、`zstd_decode_rejects_output_beyond_declared_length`、`zstd_rejects_truncated_and_overflow_prefixes` | 坏流/超大声明/截断前缀均受控；与已知向量往返 |
| SQL | `furnacedb-sql::tests::exec::sql_hostile_garbage_fragments_no_panic`、`vector_sql_hostile_garbage_fragments_no_panic`、`tests::security::*` | 词法/语法片段随机拼接 200 轮；深层括号/一元/NOT/函数调用、深层求值 AST、指数别名展开与别名链均返回 `NestingTooDeep`，不栈溢出 |
| 向量 | `furnacedb-vec::tests::codec::hostile_vector_bytes_never_panic`、`index::hostile_centroid_images_never_panic`、`index::centroid_image_edge_and_hostile_inputs` | 随机字节/坏头/坏维度/坏量化 tag/超界计数不 panic |
| Raft | `furnacedb-raft::codec::tests::codec_rejects_hostile_inputs`、`node::tests::hostile_append_entries_are_rejected_without_mutation`、`persist::tests::hostile_records_fail_closed`、`store::tests::store_rejects_hostile_op_bytes` | 全前缀截断、尾赃、坏版本/tag、超限 entries/voters、坏存储记录都 fail-closed |
| 复制 | `test_ring_rejects_hostile_shapes`、`test_hint_stash_rejects_hostile_inputs_and_full_stashes`、`test_pb_hostile_no_primary_no_candidate_no_quorum`、`test_chain_hostile_rejoin_and_empty_chain` | 坏 ring 描述、满/坏 hint、无主/无 quorum、恶意 rejoin 有确定错误 |
| 端到端 | `furnacedb-kv::db::tests::db_corrupt_wal_tail_and_corrupt_sst_do_not_panic`、`db_corrupt_manifest_rejected` | 真坏文件打开/读取返回错误而非 panic |

成本与收益：单测毫秒到秒级，CI 每轮全跑；恶意变异是确定性的（同种子同序列），回归失败可本地原样复现。种子解析见 `util::test_seed`：读 `FURNACE_SEED`，支持 `0x` 十六进制、前导 `0` 八进制、十进制，未设置/非法返回 0；WAL/TableReader 在种子 0 时用固定默认值 `0x4057113`，SQL/向量 hostile 使用固定 `Rng64` 种子（不受环境变量影响）。

## 4 源码实现

- `crates/furnacedb-kv/src/util.rs` / `util/encoding.rs`：`decode_uvarint` 是总闸之一，循环用 `i >= 10` 与 `i == 9` 双重守卫，任何超长/截断返回 `Overflow`/`Truncated`；`checked_slice` 用 `u64` 剩余长度比较避免 `pos+len` 溢出；`get_u16_le/get_u32_le/get_u64_le` 返回 `Option`；`test_seed()` 解析环境变量；`BlockCache::new(0)` 也有界（只保留至多一条最新项）。测试用 `HostileMut` 结构体（xorshift64*）手写变异器，不引入外部 fuzz 依赖。
- `crates/furnacedb-kv/src/wal.rs`：`read_records` 内部所有读取用 `get_u32_le/get_u16_le` 与显式 `data.len() - off` 比较；截断/CRC 错 `break`；测试 `hostile_wal_records_bounded` 对翻转/垃圾断言 `recs.iter().map(len).sum() <= input.len()`，控制组仍解出 3 条。
- `crates/furnacedb-kv/src/sstable.rs` 与 `table_reader.rs`（解析在 `table_reader/header.rs`、游标在 `table_reader/iter.rs`）：`decode_block` 所有 varint 错误映射 `Corruption`，`shared > last_key.len()`、`non_shared/value_len` 超 `restarts_off-pos` 直接拒绝；`verify_block` 先查长度/CRC/压缩 tag；`parse_header` 用 `range_in` 拦 footer/handle 越界、`decode_block` 解 filter/index 均 fail-closed。`sstable_hostile_inputs_never_panic` 每 7 字节切一刀并跑 200 轮随机变异，覆盖内存 reader 的 `open/ensure_entries/get/block_iterator`。
- `crates/furnacedb-kv/src/errors.rs`：所有解析错误落到 typed `Error`，没有 stringly error；测试可精确断言 `Err(Error::Corruption)`/`Overflow`/`TooLarge`；`Error::Io` 保留 `ErrorKind` 区分缺文件与真 IO 错。
- `crates/furnacedb-sql/src/tests/exec.rs`：`sql_hostile_garbage_fragments_no_panic` 用片段表（`SELECT `、`FROM t`、`WHERE `、未闭合引号、`999...`、`OR 1=1` 等）随机拼 1–4 段跑 200 轮，先 `query` 失败再 `exec`；`vector_sql_hostile_garbage_fragments_no_panic` 覆盖向量 DDL/距离函数/坏向量字面量/`REINDEX`/`DROP` 片段；`Error::is_bad_sql()` 汇总词法/语法错误类（含 `NestingTooDeep`）。`crates/furnacedb-sql/src/tests/security.rs` 钉住四类递归边界：解析嵌套上限 32、求值深度上限 128、别名深度 64、别名总展开节点 4096；`parse/parser.rs` 每层守卫递减计数，`select/project.rs:subst_inner` 用节点预算阻止指数级 AST 复制。
- `crates/furnacedb-vec/src/codec.rs`/`index.rs`：`decode_view` 检查 `len >= 2`、dims `1..=4096`、长度精确 `2+4*dims`；`parse_text` 解析中即按 `MAX_DIMS` 截断，防超长字面量先攒几百万 f32；`decode_centroids` 手写 varint 最多 5 字节、检查 nlists/dims/quant/payload 精确长度；`sq8_decode_view` 检查 10B 头、dims、span 有限且非负；所有 hostile 测试断言不 panic。
- `crates/furnacedb-raft/src/codec.rs`/`node.rs`/`persist.rs`/`store.rs`：wire codec 版本/ tag/尾长严格；`decode_conf_change_payload`/voter 数量上限 `MAX_WIRE_VOTERS=4096`、地址长度上限；节点对恶意 Append/快照/存储状态返回 `Corruption` 且不改内存状态；持久化记录解码失败即拒绝打开；测试 `codec_rejects_hostile_inputs` 对整帧每个前缀截断并篡改各字段。
- 跨 crate 边界：`furnacedb_sql::SQL` 用 `Result` 暴露语法/执行/存储错误；CLI `run` 转成 `CliError` 与退出码（usage=2、not found=1、sql 错=1）；库没有 `unsafe`（SQL crate `#![forbid(unsafe_code)]`），不依赖 FFI 读输入。

## 5 在本仓库的演进

- 历史 Zig 阶段：`f74f507` 先做全链溢出安全与 `checkedSlice` 收拢；`104d6f2` 落地独立 hostile 电池并抓出两个真 bug——`decodeUvarint` 十字节延续导致移位计数 panic、`TableReader::open` 失败路径只释放部分 malloc 造成泄漏——同时接入 `FURNACE_SEED` 与 CI seed 矩阵；`496680d` SQL 层自带 hostile 电池；`46b5dbf` 补向量字节/文本/指标/图片/SQL 脏输入；`c64527f` 懒解码适配电池；`4db914b` 加 WAL 全偏移截断 sweep 与 crash-loop。记录见 `../.commit/104d6f2-hostile-battery.md`、`../.commit/f74f507-security-hardening.md`、`../.commit/4db914b-crash-evidence.md`。
- Rust 完整移植 `fbaf754`：因为 Cargo workspace 按 crate 拆分，电池也分布到各模块 `#[cfg(test)] mod tests` 而非单文件；用 Rust 所有权/RAII 替代手工 allocator，失败路径自动释放；将 Zig 的 error union 换成 typed `Error`，并把库代码非测试路径的 `.unwrap()/.expect()/panic!` 全部清掉（统一 `get_u*_le` 与 `checked_slice` 风格）；同时保留固定真值向量互操作测试（`testdata/zigvec/*`、`testdata/zigdb`）。
- 后续修复 `c2c5a15` 补齐旧表被压缩删除后的 reopen 与懒迭代器 parity（新增“数据块坏掉要通过 `err()` 暴露”类测试）；`6a0ad94` 修回环 TCP 墙钟测试稳定性；`807fb27` 修被移除 Raft 节点骚扰与 crash-loop 进程组等待。这些使全工作区 `cargo test --workspace` 与种子矩阵可重复运行。

## 6 动手玩

1. 分模块跑脏水电池：

```sh
cargo test -p furnacedb-kv --lib hostile_wal_records_bounded
cargo test -p furnacedb-kv --lib hostile_wal_every_truncation_prefix
cargo test -p furnacedb-kv --lib sstable_hostile_inputs_never_panic
cargo test -p furnacedb-kv --lib manifest_hostile_inputs
cargo test -p furnacedb-kv --lib batch_hostile_u32_counts_fail_fast
```

2. 换种子与跨 crate：

```sh
FURNACE_SEED=42 cargo test -p furnacedb-kv --lib hostile_wal_records_bounded
cargo test -p furnacedb-sql --lib sql_hostile_garbage_fragments_no_panic
cargo test -p furnacedb-vec --lib hostile_centroid_images_never_panic
cargo test -p furnacedb-raft --lib codec_rejects_hostile_inputs
cargo test -p furnacedb-raft --lib hostile_append_entries_are_rejected_without_mutation
```

3. 全工作区回归（debug 与 release 都可跑）：

```sh
cargo test --workspace
cargo test --workspace --release
```

4. 小 Rust 实验（手灌脏水，断言只返回错误）：

```rust
use furnacedb_kv::util::{checked_slice, decode_uvarint};
use furnacedb_kv::{read_records, WalWriter};

fn main() {
    assert_eq!(decode_uvarint(&[0x80; 11]), Err(furnacedb_kv::Error::Overflow));
    assert_eq!(decode_uvarint(&[0x80]), Err(furnacedb_kv::Error::Truncated));
    assert_eq!(checked_slice(b"abc", 2, 5), Err(furnacedb_kv::Error::Corruption));

    let mut w = WalWriter::new();
    w.add_record(b"hello");
    w.add_record(b"world");
    let valid = w.buf.clone();
    for cut in 0..=valid.len() {
        let recs = read_records(&valid[..cut]);
        assert!(recs.len() <= 2);
        assert!(recs.iter().map(Vec::len).sum::<usize>() <= cut);
    }
    let mut flipped = valid.clone();
    flipped[10] ^= 0xff;
    let _ = read_records(&flipped); // 不应 panic，最多退化为空前缀
    println!("hostile inputs handled cleanly");
}
```

## 7 自测 3 问

1. **问：为什么截断测试要“全偏移”，而不是抽查几个边界？**
   <details><summary>答案</summary>掉电/撕裂可能发生在任意字节：帧头中间、varint 中间、压缩载荷中间、footer 里。抽查会漏“刚好截在长度字段一半”“刚好截在 varint 第 10 字节”这类最毒的点；`hostile_wal_every_truncation_prefix` 对每个 `cut` 都断言结果仍是合法记录前缀，`manifest_hostile_inputs` 对每个长度都要求拒绝。</details>

2. **问：脏水电池证明了什么、没证明什么？**
   <details><summary>答案</summary>它证明解析器面对坏输入**不 panic、不越界、不无界分配、不把坏帧当有效数据**（鲁棒性/安全边界）。它不证明合法输入的查询语义正确——那由 `db_*`/`sql_*`/`vector_*` 功能测试、metamorphic 对拍和 chaos 收敛测试分别负责。两类测试互补，不能互相替代。</details>

3. **问：Rust 版为什么不需要 Zig 那种“测试分配器检查泄漏”？**
   <details><summary>答案</summary>Rust 的 `Vec`/`String`/`Arc`/`MutexGuard` 在作用域结束时自动 `Drop`，错误路径用 `?` 提前返回也会按栈展开规则释放局部值；没有手工 `allocator.free`，所以“open 失败忘记 free image”这类泄漏在安全 Rust 中不会发生。但仍有资源层面的风险（文件句柄、锁、内存峰值、OOM 分配上限），所以 hostile 测试继续断言有界输出与错误行为，并刻意避免 `unsafe`/手写 FFI。</details>

## 8 误区与扩展

- **误解“fuzz 就是随机乱跑，红了看运气”。** 纠正：本仓电池是确定性 PRNG 变异 + `FURNACE_SEED` 控制种子，默认种子 0 映射固定常量；同一输入/种子必复现同一条解析路径，失败可本地重放，不依赖外部 fuzzer 基础设施。
- **误解“覆盖率 100% 就能发现恶意输入问题”。** 纠正：合法功能测试覆盖不到“声明长度 4 GiB”“`num_restarts=u32::MAX`”“尾多一字节”“未知 kind”这些畸形分支；必须专门构造边界值和攻击性长度，并断言错误类型/不 panic。
- **误解“`Result` 返回类型本身就能防止 bug”。** 纠正：错误类型只规定签名；如果解码器内部用裸切片/裸加法仍会 panic，所以仍需 `checked_slice`、`checked_add`、`get_u*_le` 与逐字段范围检查，`fbaf754` 清掉库代码非测试路径的 `unwrap/expect/panic!` 才让“零 panic 收口”成立。
- **误解“所有格式都该严格拒绝任何尾部字节”。** 纠正：WAL 帧/流式记录依赖前缀语义；`Batch::decode` 为了扩展性允许旧前缀并忽略未识别的尾部扩展段（但已识别段内仍严格），manifest/RAFT 帧则要求尾字节精确耗尽；设计要按格式语义区分，而不是一刀切。

延伸阅读：[种子与恶意输入](../docs/20-种子与恶意输入.md)、[WAL 数据结构](../.data-structures/wal.md)、[SSTable 结构](../.data-structures/sstable.md)、[hostile 电池手记](../.commit/104d6f2-hostile-battery.md)、[安全硬化手记](../.commit/f74f507-security-hardening.md)、[崩溃证据手记](../.commit/4db914b-crash-evidence.md)、[CRC 校验](crc.md)、[确定性混沌](chaos.md)。
