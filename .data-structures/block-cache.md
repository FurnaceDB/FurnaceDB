# 把“每次点查重新解压一页”改成共享活页夹：有界解码块缓存

> 一句话：`crates/furnacedb-kv/src/table_reader.rs` 的 `DecodedBlockCache` 按
> `(file_num, block_index)` 有界缓存已验证的 `Arc<DecodedBlock>`；`DB` 的
> `get_cached_reader_locked` 打开文件背衬 reader 并接上共享缓存，`BlockCache`
> 不再缓存整张 SST 镜像、只保留 Blob 原始镜像；`FileCache` 按 `file_num` FIFO
> 缓存 `Arc<TableReader>` 句柄。默认 `block_cache_capacity = 8 MiB`、
> `file_cache_capacity = 32`。（符号以源码为准）

## 1 生活比喻

读者反复翻同一本书的同一页，管理员给每本不可变的书准备了一册透明活页夹：

- **解码块缓存（`DecodedBlockCache`）**：把已经“验过防伪、翻译好”的单页正文夹在
  活页夹里，键是 `(file_num, block_index)`，值是不可变 `Arc<DecodedBlock>`。
  同一页再次被点查/块游标访问时，不用再 `pread`、解压、校验 CRC、解前缀压缩，
  直接拿这份只读译文。活页夹容量按估算字节封顶，满了按 FIFO 淘汰最老页；表号
  被压缩/删除时整本表的页一起抽走。
- **文件夹（`FileCache`）**：把已经拆封登记好的 `TableReader` 按文件号摆成 FIFO
  书架，默认最多 32 个。点查、统计/检查/GC 路径先看书架，避免每次重新 `open` +
  解析 footer/filter/index。
- **大件行李推车（`BlockCache`）**：仍缓存**整份 BLOB 文件的原始字节镜像**
  （键 `blob-{file_num}`），命中时直接从镜像解析 `BlobRecord` 并校验 key/len。
  SST 不再走整文件镜像——文件背衬 reader + 位置读 + 解码块缓存比“先读整张表
  进内存”更省内存也更快。
- **只读镜像背衬（`TableReader::open(data)`）**：当调用方/测试显式交入整张表
  字节时仍存在；DB 自己的 `get_cached_reader_locked` 现在一律打开文件背衬 reader
  并接上共享解码缓存；文件句柄用位置读 `read_at`/`seek_read`，不共享 seek 光标、
  不需要文件互斥锁。

活页夹与推车各自按 `block_cache_capacity` 字节封顶（见 capacity=0 细节差异），
所以热点缓存不会无限涨。删除表/blob 时必须显式失效对应键，否则可能读到“僵尸字节”。

## 2 为什么需要它

没有解码块缓存时，热点 key 反复点查会重复：`open`/parse header、位置读数据块、
`verify_block` 的 CRC/解压、`decode_block` 的前缀还原。`FileCache` 只省了文件打开与
header 解析，块解码仍每访问一次做一遍。更早的实现还把整张 SST 读进 `BlockCache`
（键 `sst-{n}`）再建内存 reader，大表点查一个块也占整表内存。

- **解码块缓存省“重复读盘 + 解压 + CRC + 解码”**：命中返回 `Arc<DecodedBlock>`
  只克隆指针；缓存条目只在成功解码/校验后插入，坏块不会污染缓存。
- **键含 `file_num` 与 `block_index`**：不同表/不同块不会串；删除/压缩旧表时
  `evict_caches_locked(file_num)` 一次失效整表所有块。
- **`FileCache` 省“反复打开 + 解析头”**：按 `file_num` FIFO，容量有界。
- **可观测与可调**：`Options::block_cache_capacity`、`file_cache_capacity`；
  `get_metrics_locked` 把解码缓存 hit/miss 加到 `Metrics::block_cache_hits/misses`
  （Blob `BlockCache` 自身命中仍计原字段）。
- **历史教训**：旧 Zig 版曾因迭代器借用缓存里的条目切片，在 `FileCache` 驱逐后
  发生 use-after-free（`c8c1320`）；Rust 用 owned `Vec`/`Arc<TableReader>` 与
  `Arc<DecodedBlock>` 从类型层面消除这类悬垂。

## 3 长什么样

```
一次 DB 点查（db.rs:get_at_locked → get_cached_reader_locked）：
  FileCache.lookup(file_num) ──hit──► Arc<TableReader>（metrics.file_cache_hits++）
        │ miss（metrics.file_cache_misses++）
        ▼
  TableReader::open_file_cached("<n>.sst", n, decoded_block_cache.clone())
        │  只读 footer/filter/index 元数据；共享 File + 缓存句柄
        ▼
  FileCache.insert(n, Arc<TableReader>) ──► get_chain(...)
        ▼
  DecodedBlockCache.lookup((file_num, block_index)) ──hit──► Arc<DecodedBlock>
        │ miss
        ▼
  read_file_range(File, offset, ...) 位置读 → verify_block(CRC+解压) → decode_block
        ▼
  DecodedBlockCache.insert((file_num, block_index), Arc<DecodedBlock>)（按预算驱逐）

Blob 大值读取（db.rs:resolve_value_locked，本提交未改）：
  BlockCache.lookup("blob-{n}") ──hit──► 整份 BLOB-n.blob 原始镜像 ──► 解析并校验 key/len
        │ miss
        ▼
  fs::read("BLOB-{n}.blob") ──► BlockCache.insert("blob-{n}", bytes) ──► 解析并校验 key/len
```

| 缓存 | 键 | 值 | 淘汰策略 | 容量与默认 |
|---|---|---|---|---|
| `FileCache` | `file_num: u64` | `Arc<TableReader>` | 严格 FIFO：`order: Vec<u64>` 队头先出，`lookup` 不刷新顺序 | `file_cache_capacity = 32`（`new(0)` 规范化为 32） |
| `DecodedBlockCache` | `(file_num: u64, block_index: usize)` | `Arc<DecodedBlock>` | 有界字节预算：`HashMap` + `VecDeque<(key, generation)>` 队头淘汰；同键不重复插入 | `block_cache_capacity`（默认 8 MiB）；0 表示完全关闭（不存也不计 hit/miss） |
| `BlockCache` | `Vec<u8>`（DB 用 `blob-{n}`） | `Vec<u8>` 原始字节副本 | FIFO-ish clock：`entries: Vec` + `index` + `clock_hand`，按 `used_bytes` 驱逐 | `block_cache_capacity`（默认 8 MiB）；`BlockCache::new(0)` 自身最多保底 1 条，但 DB 容量 0 时跳过调用 |
| 表级统计 | — | `EntriesState` 的 `all_entries/cached_*` | 随 reader 生命周期 | `ensure_entries` 后保留全量条目 |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `FileCache::lookup/insert/evict` | 平均 O(1)；`evict`/`insert` 找位置 O(n) | 小容量下可接受 |
| `DecodedBlockCache::lookup/insert` | 平均 O(1)；驱逐跳过陈旧队列项均摊 O(1) | 锁内只做哈希表操作；解码/读盘在锁外；命中克隆 `Arc` 不复制键值 |
| `DecodedBlockCache::invalidate_file` | O(该文件的缓存块数) | 压缩/FIFO/excise 删除输入表时调用，统计计数保留 |
| `BlockCache::lookup/insert` | 平均 O(1)；驱逐时每项 O(n) 修正索引 | Blob 原始镜像使用 |
| 空间 | 有界 | 解码缓存与 Blob 镜像缓存各自按 `block_cache_capacity` 封顶（同时活跃时约两份预算上限） |

## 4 源码实现

`DecodedBlockCache`（`crates/furnacedb-kv/src/table_reader.rs`）：

```rust
pub(crate) struct DecodedBlockCache { inner: Arc<Mutex<DecodedBlockCacheInner>> }
struct DecodedBlockCacheInner {
    capacity_bytes: usize, used_bytes: usize, next_generation: u64,
    map: HashMap<(u64, usize), CachedDecodedBlock>,
    order: VecDeque<((u64, usize), u64)>, hits: u64, misses: u64,
}
struct CachedDecodedBlock { block: Arc<DecodedBlock>, size: usize, generation: u64 }
```

- **容量与计量**：`decoded_block_size` 对 keys/values 字节 + 每项 24B + 容器 32B
  粗估；按 `used_bytes` 封顶。单块超过预算仍能正常解码返回，只是不写缓存；
  `capacity=0` 时 `lookup/insert` 直接返回且不增加 hit/miss。
- **驱逐与失效**：插入前从 `order` 队头弹出，generation 匹配才真正删除并扣
  `used_bytes`；`invalidate_file(file_num)` 移除该文件全部块；`clear()` 清空条目
  保留累计 hit/miss。
- **`TableReader` 接线**：`TableReaderInner` 增加
  `decoded_cache: Option<(DecodedBlockCache, u64)>`；`TableReader::open_file_cached`
  供 DB 使用；`reopen()` 按路径或 Linux `/proc/self/fd` 回退时保留同一
  `(cache, file_num)`。`decode_data_block` 先查缓存，未中才调用
  `decode_data_block_uncached`（位置读 → `verify_block` → `decode_block`）并插入；
  `BlockIterator.block` 改为 `Option<Arc<DecodedBlock>>`；`ensure_entries` 逐块走
  同一路径再克隆进 `EntriesState`。
- **DB 接线（`db.rs`）**：`DbInner` 新增 `decoded_block_cache: DecodedBlockCache`；
  `get_cached_reader_locked` 命中 `FileCache` 返回 `Arc`，未中则
  `TableReader::open_file_cached(&sst_path, file_num, cache.clone())` 打开文件背衬
  reader 并插入 `FileCache`；不再读整表镜像。`evict_caches_locked` 同时
  `file_cache.evict` 与 `decoded_block_cache.invalidate_file`；
  `free_resources_locked` 清空缓存；`get_metrics_locked` 合并解码缓存 hit/miss。
  `open_file_table_for_iter_locked` 仍保持主线的直接 `TableReader::open_file`，
  懒迭代器句柄池化留给独立优化。
- **Blob 镜像**：`resolve_value_locked` 保持主线行为，小大 blob 都按
  `blob-{n}` 在 `BlockCache` 查/插整份镜像；`BlockCache` 不再接收 `sst-{n}`。
- **测试**
  - `decoded_block_cache_shared_bounded_and_invalidated`：0 容量关闭、跨 reader
    共享命中、miss 不重计、按文件失效保留统计、字节预算封顶。
  - `decoded_block_cache_concurrent_readers_are_consistent`：4 线程共享 cached
    reader 并发点查/版本链/缺失 key。
  - `db_decoded_block_cache_hits_across_file_cache_eviction`：`file_cache_capacity=1`
    交替点查两张表，验证 reader 重开后解码缓存仍命中且 miss 计数正确。

## 5 在本仓库的演进

- **原始 `68f5aed` / `e4c6e03` / `870ba01`**：Zig 首版带 `FileCache` 与
  `BlockCache`，后续接入 `sst-{n}`/`blob-{n}` 整镜像缓存、blob 镜像与统计缓存。
- **`c64527f`**：按需读块落地并声明解码块不缓存；`c8c1320` 修复借用缓存条目
  use-after-free。
- **Rust `fbaf754` / `94fed00`**：完整 Rust 移植、位置读并发（`read_at`/`seek_read`），
  但点查仍把整表镜像塞进 `BlockCache` 再建内存 reader，解码结果不缓存。
- **`5496bbf`**：新增有界 `DecodedBlockCache` 并按 `(file_num, block_index)` 共享；
  `get_cached_reader_locked` 改开文件背衬 cached reader；`BlockCache` 缩回 Blob
  镜像专用；新增共享/预算/失效、并发、DB reader 重开命中三项回归。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib decoded_block_cache_shared_bounded_and_invalidated
cargo test -p furnacedb-kv --lib decoded_block_cache_concurrent_readers_are_consistent
cargo test -p furnacedb-kv --lib db_decoded_block_cache_hits_across_file_cache_eviction
cargo test -p furnacedb-kv --lib db_block_cache_repeat_reads
cargo test -p furnacedb-kv --lib util::tests::block_cache_basic
cargo test -p furnacedb-kv --lib util::tests::block_cache_zero_capacity_stays_bounded
```

小 Rust 实验：用 `file_cache_capacity=1`、持续交替读取两张已 flush 的表，再调用
`db.get_metrics()` 观察 `block_cache_hits` 随解码缓存命中增长；调小
`block_cache_capacity` 观察命中下降。

## 7 自测 3 问

1. 解码块缓存为什么键是 `(file_num, block_index)`，不用 path/offset 或内容哈希？
   <details><summary>答案</summary>SST 不可变且表号在 manifest 中单调唯一；`file_num + 块索引`
   是稳定紧凑的定位键，删除旧表时按 `file_num` `invalidate_file` 精确清理。按 offset
   做键可能在不同表间串；按内容哈希多一次哈希且块内容本来就在索引里。</details>

2. `DecodedBlockCache` 命中时还会做 CRC 校验吗？失败块会被缓存吗？
   <details><summary>答案</summary>不会重复 CRC。只有通过了边界检查、`verify_block`（CRC+解压）、
   `decode_block` 之后才会 `insert`；任何坏块/截断/坏压缩都在插入前返回 `Corruption`，
   不会污染缓存。首次访问仍需完整校验。</details>

3. 缓存命中能保证读到最新值吗？靠什么失效？
   <details><summary>答案</summary>缓存只加速不决定可见性：SST/blob 不可变，版本可见性由
   seq/快照与 `FileMeta`/`Version` 决定。压缩/FIFO/excise 删表时 `evict_caches_locked`
   调 `FileCache::evict` 与 `DecodedBlockCache::invalidate_file(file_num)`；
   `gc_blobs_locked` 删 BLOB 时移除 `blob-{n}`；关闭时 `free_resources_locked` 清空池与
   解码缓存。</details>

## 8 误区与扩展

- **误区 1：“`BlockCache` 缓存解码块，新增 `DecodedBlockCache` 是重复造轮子”** →
  纠正：BlockCache 是 `Vec<u8>` 原始字节缓存（现给 Blob 整镜像用，保留通用 API 与
  零容量历史语义）；解码块是含 `Vec<Vec<u8>>` 的结构，按 `(file_num, block_index)`
  共享 `Arc<DecodedBlock>`，单独按字节预算和按表失效。
- **误区 2：“`FileCache` 是 LRU，`lookup` 会刷新顺序”** → 纠正：`FileCache::lookup`
  不修改 `order`，`insert` 从队头淘汰，严格 FIFO；解码块缓存同样按 FIFO 顺序淘汰。
- **误区 3：“缓存越大一定越好”** → 纠正：解码块缓存与 Blob 镜像缓存共享
  `block_cache_capacity` 数值但各自封顶，可能互相逐出；观察 metrics 再调容量。
- **误区 4：“缓存命中会绕过快照/事务可见性”** → 纠正：缓存只存不可变 SST 物理块，
  可见性仍由 `get_at_locked` 的快照/版本选择与 memtable/immutable 决定。
- **下一步**：读 [SSTable](sstable.md) 理解块格式与 `decode_data_block` →
  [块布局与按需读](../.algorithms/ondemand-read.md) → [布隆过滤器](bloom-filter.md)；
  设计手记：`../.commit/5496bbf-decoded-block-cache.md`。
