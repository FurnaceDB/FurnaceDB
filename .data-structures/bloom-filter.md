# 宁可错放不可错杀：布隆过滤器与七次探针

> 一句话：`crates/furnacedb-kv/src/util.rs` 的 `BloomFilter` 与 `wyhash_with_seed` 提供双哈希位图判定，`crates/furnacedb-kv/src/sstable.rs` 的 `TableBuilder` 为每张表内嵌 1KB filter 块（`FILTER_BYTES=1024`、`FILTER_PROBES=7`），`crates/furnacedb-kv/src/table_reader.rs` 的 `TableReader::may_contain`/`may_contain_prefix` 在点查前做整表跳过。（符号以源码为准）

## 1 生活比喻

图书馆每本书末都夹着一张固定大小的试纸，上面有 8192 个小格（1024 字节 × 8 位）。书里每出现一个**人名**（用户键），管理员就用 7 种不同姿势往试纸上涂 7 个点（7 次探针）；同一个人名出现在多个版本里也没关系，格子上只是重复涂同一个位置。读者来问“这本书里有没有‘张伟’”，管理员按同样的 7 种姿势查试纸：

- 只要有一个格子没涂黑——“**肯定没有**”，连书页都不用翻，直接换下一本；
- 7 个格子全黑——“**可能有**”，进去翻目录和数据块确认；偶尔白跑一趟（误判/假阳性），但永远不会把“书里明明有”说成“没有”（无假阴性）。

试纸只能“越涂越黑”，没有橡皮擦：删除一个键不需要也不可能把对应格子擦掉，因为那些格子是多个名字共享的。LSM 的文件又是只读的，旧数据最终整本被 compaction 淘汰，试纸随之退休。

## 2 为什么需要它

没有 Bloom 时，点查一个不存在的键要从 MemTable 一路翻到 L0、L1…L6：每张候选表都要定位索引、读块、解压、CRC、解码，磁盘 I/O 与 CPU 双重放大。Bloom filter 把“不在这个文件”的判定压缩成几次内存哈希：

- **先过滤整表**：`TableReader::get_chain`/`is_shadowed` 一进来就查 `may_contain`，未命中直接 `Ok(None)`/`Ok(false)`，不读任何数据块；
- **固定 1KB 简化成本核算**：每张表固定 `FILTER_BYTES = 1024`（8192 位），`FILTER_PROBES = 7`，不随表大小变化，`TableBuilder` 与 `TableReader` 无需协商参数；代价是大表里 key 越多误判率越高，小表则非常准；
- **兼容真值向量**：哈希与置位方式与 Zig/Go 参考实现逐字节一致（`BloomFilter::for_keys(100, 10)` 对 `hello/world/furnace` 的输出由 `testdata/zigvec/bloom.bin` 锁定）；
- **可扩展的通用版**：`BloomFilter::for_keys(num_keys, bits_per_key)` 支持按 key 数量与每 key 位数动态选大小，`bits_per_key_to_probes` 用 `k ≈ bpk * 0.69` 选探针数；SST 内嵌版采用固定参数。

## 3 长什么样

```
filter 块（作为普通块压缩并贴 5B 封条后写进 SST）：
+----------------+-------------------+----------------+-----------------+
| bits_len u32LE | bits[1024] (8192b)| probes u8 (=7) | ctype + masked  |
+----------------+-------------------+----------------+ CRC32C (5B)     |

置位/查询：双哈希法（double hashing）
h64 = wyhash_with_seed(0, key)
h   = (h64 as u32) ^ ((h64 >> 32) as u32)      // 折叠成 32 位初值
delta = h.rotate_left(15)
重复 probes 次：
    bitpos = h % nbits                          // nbits = bits.len()*8
    add: bits[bitpos>>3] |= 1 << (bitpos & 7)
    may_contain: 对应位为 0 ⇒ 立即 false；全为 1 ⇒ true
    h = h.wrapping_add(delta)                   // 线性步进，7 次都不重算 hash
```

| 参数/符号 | 值/定义 | 含义 |
|---|---|---|
| `FILTER_BYTES` | `1024` | 每张 SST 内嵌 filter 位图字节数 |
| `FILTER_PROBES` | `7` | 每条用户键置位/查询的探针数 |
| 位图总位数 `m` | `8192` | `1024 × 8` |
| 哈希 | `util.rs:wyhash_with_seed(0, key)` | 与 Zig `std.hash.Wyhash.hash(0, ...)` 兼容的 64 位哈希 |
| `BloomFilter.bits` | `Vec<u8>` | owned 位图字节 |
| `BloomFilter.num_probes` | `u8` | 探针数 |
| `BloomFilter::for_keys` | `(num_keys: usize, bits_per_key: u32) -> Self` | 通用构造：`bits_per_key < 1` 取 10，总位数至少 64 |
| `bits_per_key_to_probes` | `pub fn(bits_per_key: u32) -> u8` | `k = bpk*69/100`，夹在 `[1, 30]` |
| `TableReader::may_contain` | `pub fn(&self, user_key: &[u8]) -> bool` | 内嵌 filter 查询；空 filter 恒 true |
| `TableReader::may_contain_prefix` | `pub fn(&self, user_key, Option<PrefixExtractor>) -> Result<bool>` | 全键 Bloom 未中时可用提取器回退扫描 |

误判率（标准 Bloom，`m` 位、`n` 键、`k` 探针）：

```
p ≈ (1 - e^(-k·n/m))^k        最优探针 k* = (m/n)·ln2
本仓库固定 m=8192, k=7：
n=100  → p ≈ 0.8% 左右      n=1000 → p ≈ 8% 量级（随 n 增长迅速变差）
```

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `add` / `may_contain`（通用或内嵌） | O(k)=O(7) 次内存访问 | 只算 wyhash + 7 次取模与位测试，不碰盘 |
| `TableBuilder::filter_add` | O(k) 每条 entry | 对**用户键**置位，同键多版本重复置位 |
| filter 块大小 | 固定 4 + 1024 + 1 = 1029 字节（压缩前） | 再经与数据块相同的 codec 压缩并加 5B 封条 |
| 空间 | 每表 1KB 级 | 换来大量缺席点查零块读取 |

## 4 源码实现

`crates/furnacedb-kv/src/util.rs`（实现位于 `util/bloom.rs`，哈希在 `util/hash.rs`，门面重导出不变）的通用实现（节选）：

```rust
pub struct BloomFilter { pub bits: Vec<u8>, pub num_probes: u8 }
impl BloomFilter {
    pub fn for_keys(num_keys: usize, bits_per_key: u32) -> Self;
    pub fn with_bytes(nbytes: usize, num_probes: u8) -> Self;
    pub fn add(&mut self, key: &[u8]);
    pub fn may_contain(&self, key: &[u8]) -> bool;
}
pub fn bits_per_key_to_probes(bits_per_key: u32) -> u8;
```

- **通用 `BloomFilter` 的细节**：`for_keys` 把 `bits_per_key` 为 0 的情况落到默认 10，`num_keys.saturating_mul(bpk)` 后若小于 64 位则抬到 64 位，`nbytes = nbits.div_ceil(8)`，`bits` 初始化为全零；探针数由 `bits_per_key_to_probes` 计算，`(bpk * 69) / 100` 后夹在 `[1, 30]`。`add` 与 `may_contain` 循环完全对称：`nbits == 0` 时 `add` 直接返回、`may_contain` 返回 `true`（fail-open，空试纸不敢说“没有”）；否则 `h64 = wyhash_with_seed(0, key)`，折叠 `h = (h64 as u32) ^ ((h64 >> 32) as u32)`，`delta = h.rotate_left(15)`，每次 `bitpos = h % nbits`，用 `|= 1 << (bitpos & 7)` 置位或 `>> (bitpos & 7)) & 1 == 0` 提前返回 false，然后 `h = h.wrapping_add(delta)`。`u32` 的折叠加法溢出用 `wrapping_add` 明确语义，不依赖 debug/release 溢出差异。
- **SST 内嵌版（`sstable.rs`）**：`TableBuilder` 构造时 `filter_bits: vec![0u8; FILTER_BYTES]`；`add` 对每条 entry 调 `decode_internal_parts(enc_key)?` 取用户键后执行私有 `filter_add`，逻辑与通用 `BloomFilter` 的 `add` 相同但探针数固定 `FILTER_PROBES`、位图大小固定 `FILTER_BYTES`。`finish` 组装 `FILTER_BYTES as u32`（小端）++ `filter_bits` ++ `FILTER_PROBES`，交给 `write_block_with_trailer_compressed` 压缩落盘并拿到 `BlockHandle`，把偏移/长度写进 footer 的 filter 位置。`add` 遇到不足 8 字节/编码失败的内部键会返回 `Err(Error::Corruption)`，不会 panic。
- **Reader 侧（`table_reader/header.rs`，`table_reader.rs` 门面重导出）**：`parse_header` 读取 filter 块（`read_range_copy` 覆盖 `flen + 5` 字节），`verify_block` 验 CRC/解压，再检查 `fdata.len() >= 5`、读 `blen u32`、用 `range_in` 确认 `4 + blen + 1` 合法，然后复制 `filter_bits` 与 `filter_probes` 存进 `TableReaderInner`。`may_contain` 返回 `bool`（无 I/O、无错误分支）：`filter_bits` 为空或位数为 0 返回 true；否则用同一套折叠+`rotate_left(15)`+步进公式逐探针检查，任一 0 位立即 false。`get_chain`/`is_shadowed` 在开头 `if !self.may_contain(user_key) { return Ok(None/Ok(false)); }`，所以 Bloom 未中连 `find_start_block` 与 `decode_data_block` 都不会调用。
- **`may_contain_prefix` 的真实语义**：它不是独立的“前缀 Bloom 位图”。函数先调 `may_contain(user_key)`，命中直接返回 `Ok(true)`；全键未中时，只有传入 `Some(prefix_extractor)` 才会 `ensure_entries()` 解完整张表，然后遍历 `all_entries`，解码每条用户键、调用提取器比较前缀，找到任意同前缀键就返回 `Ok(true)`，否则 `Ok(false)`；没有提取器直接 `Ok(false)`。调用方要清楚：带前缀提取器的回退路径会触发全表解码，适合离线统计/极端剪枝场景；普通 DB 迭代剪枝走的是 `blockprop.rs:PrefixFilter` 对 `FileMeta` 边界键的区间判断（`db.rs:file_relevant_for_iter`），不是这里。
- **所有权、错误与不变式**：位图在 Builder 和 Reader 中各持有一份 owned `Vec<u8>`，Reader 侧 `Arc<TableReaderInner>` 共享后不可变，无锁并发读安全（`may_contain` 只读不可变字段）；`TableReader` 打开损坏的 filter 块在 `parse_header` 阶段返回 `Corruption`/`UnsupportedCompression`，不会带病运行。关键不变式：一旦某键被 `add` 过，之后任何时刻 `may_contain(key)` 必须为 true（无假阴性）；位只置 1 不清 0；空 filter 行为 fail-open。历史对照：Zig 原版把 filter 逻辑内嵌在 SST 模块并复用通用 `BloomFilter`；Rust 版保留两套（`util.rs:BloomFilter` 与 `TableReader` 内嵌 filter）但共享 `wyhash_with_seed(0, ...)` 与同一折叠公式，`TableReader::may_contain` 直接操作解析阶段缓存的 `filter_bits/filter_probes`，不构造临时 `BloomFilter`。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交在 `sstable.zig` 内置 1024 字节、7 探针 filter 块并落盘，同步提供 `util.BloomFilter` 通用实现与真值向量测试。
- **`870ba01`**：优化线把 `may_containPrefix`/表属性统计接入迭代器文件剪枝，减少无谓 open/解码；blob 整镜像进 block cache。
- **`c64527f`**：按需读块后明确“Bloom 未中不碰数据块/scratch”——Rust 版对应为 `get_chain` 开头提前返回 `Ok(None)`，不调用 `decode_data_block`。
- **`104d6f2` / `f74f507`**：恶意输入与安全审计轮次把 `decode_uvarint` 上界、块范围判定 `range_in`、`checked_slice` 收紧，filter 块解析也走这些 fail-closed 检查。
- **`168b876`**：`Options::zstd_level` 同时作用于数据块、filter 块与 index 块（Rust `TableBuilder` 把 `zstd_level` 传给 `write_block_with_trailer_compressed`，filter 块同样被压缩）。
- **架构分层 `500e450`**：`BloomFilter` 移入 `util/bloom.rs`、`wyhash_with_seed` 移入 `util/hash.rs`、filter 解析移入 `table_reader/header.rs`，公开路径与行为不变。
- **Rust 移植 `fbaf754`**：`BloomFilter` 与 `wyhash_with_seed` 落在 `util.rs` 并保留 `zig_vector_bloom` 真值测试；`sstable.rs` 的 `FILTER_BYTES/FILTER_PROBES` 与 `TableBuilder::filter_add` 对接固定位图；`table_reader.rs` 的 `parse_header` 在打开阶段解出 filter 块，`may_contain` 无锁只读；`fmt`/`clippy` 与无 panic 收口一并完成。
- **`c2c5a15`（PR #1 Rust 补齐）**：懒迭代器与表过滤端到端测试把 `prefix`/`table_filter` 路径跑通；`80484c8` 合并 PR #1。后续 `807fb27` 只动 Raft 与 crash-loop，不再触碰 Bloom。

## 6 动手玩

实验 1——基础语义与真值向量：

```sh
cargo test -p furnacedb-kv --lib util::tests::bloom_basic
cargo test -p furnacedb-kv --lib util::tests::zig_vector_bloom
```

第一条构造 `BloomFilter::for_keys(100, 10)`，插入 `hello/world` 后断言命中，且未插入的长随机串返回 false；第二条把 `bits` 与 `testdata/zigvec/bloom.bin` 逐字节比对。

实验 2——SST 内嵌 filter 与读取：

```sh
cargo test -p furnacedb-kv --lib sstable::tests::sst_matches_zig_vectors
cargo test -p furnacedb-kv --lib table_reader::tests::sstable_chain_merge_and_shadow
```

第二条里 `r.may_contain(b"r")` 为 true（存在空值 SET），同时 `r.get` 能返回空值而不是 `NotFound`；把 `TableBuilder` 的 `FILTER_BYTES` 临时改小再跑 `zig_vector_sstables_readable` 会怎样？为什么不应在未同步夹具前改常量？

实验 3——亲手量误判率：

```rust
use furnacedb_kv::BloomFilter;
let mut bf = BloomFilter::for_keys(1000, 10); // 约 10 bits/key，探针 6
for i in 0..1000 { bf.add(format!("key-{i}").as_bytes()); }
let mut fp = 0usize;
for i in 0..10_000 {
    if bf.may_contain(format!("absent-{i}").as_bytes()) { fp += 1; }
}
println!("false positive rate ~= {}", fp as f64 / 10_000.0);
// 把 bits_per_key 改成 20/30 再跑，观察误判率下降；对照 p ≈ (1 - e^{-kn/m})^k
```

再用内嵌固定 1KB 版思考：往单张表写 100、1000、5000 个不同用户键（`FILTER_BYTES` 恒为 1024），按同法统计误判率，观察它随 key 数上升的趋势；这说明为什么生产上应控制单表条目数或未来支持动态 filter 大小。

## 7 自测 4 问

1. Bloom filter 的两句核心语义是什么？能用来“确认存在”吗？
   <details><summary>答案</summary>返回“没有”时一定没有（无假阴性）；返回“可能有”时可能其实没有（有假阳性）。因此它只能用来安全跳过文件，不能作为存在性证明，最终确认仍要读数据块。</details>

2. 空 filter（`filter_bits.is_empty()` 或位数为 0）查询返回什么？为什么？
   <details><summary>答案</summary>返回 `true`（fail-open）。没有试纸就没有依据跳过表，只能保守地当作“可能有”，继续走索引与数据块；宁可多读一次，不可漏读。</details>

3. 删除一个 key 需要清除 Bloom 里对应的位吗？
   <details><summary>答案</summary>不需要也不可能。多个 key 共享位图位置，清一位会误伤其他 key 造成假阴性；本仓库把 `DEL` 当作普通写入照样记录，文件只读不可变，过期数据靠 compaction 整表淘汰。</details>

4. `TableReader::may_contain_prefix` 是独立的前缀 Bloom 吗？
   <details><summary>答案</summary>不是。当前 Rust 实现先做全键 `may_contain(user_key)`，若命中直接 true；仅在全键未中且调用方传入 `Some(prefix_extractor)` 时，才调用 `ensure_entries()` 解完整张表并扫描每条用户键提取前缀做回退匹配；无提取器则直接 false。因此带提取器的回退会触发全表解码，别把它当作廉价的独立前缀位图。</details>

## 8 误区与扩展

- **误区 1：“Bloom 说有就一定有”** → 纠正：有假阳性；误判率随表内 key 数上升（固定 8192 位时 1000 个 key 已明显可感），所以分布式的“布隆说存在”只能当过滤，不能当真相。
- **误区 2：“探针越多越好”** → 纠正：探针过多会把位图迅速涂满，误判率反而升高；最优值约 `k* = (m/n)·ln2`，`bits_per_key_to_probes` 用 `bpk*0.69` 并夹在 `[1,30]` 正是这个近似。
- **误区 3：“前缀查用的是另一张前缀 Bloom 位图”** → 纠正：标准点查用固定 1KB 位图按完整用户键置位/查询；`may_contain_prefix` 的当前实现只是全键未中后的解码扫描回退，另一条迭代剪枝路径是 `PrefixFilter` 对文件首尾键做区间判断，二者不是同一层机制。
- **误区 4：“Bloom 位图存在内存缓存里，随缓存驱逐失效”** → 纠正：filter 块随 SSTable 文件持久化，打开 reader 时由 `parse_header` 解码进 `TableReaderInner` 的 owned `filter_bits`，由 `Arc` 共享，生命周期与 reader 一致，不依赖 `BlockCache`/`FileCache` 的内容。
- **下一步**：读 [SSTable](sstable.md) 看 filter 块在文件里的位置 → [块缓存](block-cache.md) 看缓存如何与表配合 → [Manifest](manifest.md) 看表级边界剪枝；扩展阅读 `../docs/11-边角关键-印章耳朵与缓存.md`、`../.algorithms/ondemand-read.md`、`../.algorithms/prefix-coding.md`、`../.commit/870ba01-perf-caches-pruning.md`、`../.commit/c64527f-ondemand-block-reads.md`。
