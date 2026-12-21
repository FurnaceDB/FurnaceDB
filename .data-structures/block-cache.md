# 前台小推车与常用书架：解码块缓存、文件句柄池和 Blob 镜像

> 一句话：`crates/furnacedb-kv/src/table_reader.rs` 的 `DecodedBlockCache` 按 `(file_num, block_index)` 有界缓存已验证解码块，`util.rs:BlockCache` 按字节预算缓存 Blob 原始镜像，`filecache.rs:FileCache` 按 file_num FIFO 池化 `Arc<TableReader>` 句柄；`db.rs` 把三者接进点查、懒迭代器、压缩/GC 失效与指标。默认 `block_cache_capacity = 8 MiB`、`file_cache_capacity = 32`（符号以源码为准）。

## 1 生活比喻

管理员每天都遇到反复翻同一本书、同一页、同一份大附件：

- **解码块缓存（`DecodedBlockCache`，新）**：把已经“验过防伪、翻译好”的**单页正文**夹在书架旁的透明活页夹里，键是 `(file_num, block_index)`，值是不可变 `Arc<DecodedBlock>`。同一页再次被点查/块游标访问时，不用再 `pread`、解压、校验 CRC、解前缀压缩，直接拿这份只读译文。活页夹容量按估算字节封顶，满了按 FIFO 顺序淘汰最老的页；表号被压缩/删除时整本表的页一起抽走。
- **前台小推车（`BlockCache`）**：缓存**小型 BLOB 文件的整份原始字节镜像**（键 `blob-{file_num}`，仅文件长度不超过 `block_cache_capacity` 时）；遇到 blob 句柄先看推车，命中直接从镜像解析 `BlobRecord` 并校验 key/len。大 blob 文件不再整份读入，而是 `read_blob_record_from_path` 从 offset 流式读目标记录。SST 不再走整文件镜像——解码块缓存 + 位置读更省内存也更快。
- **常用书架（`FileCache`）**：把已经拆封登记好的 `TableReader` 按文件号摆成一个 FIFO 池，默认最多 32 个句柄。点查、懒迭代器、统计/检查路径都从这里拿 `Arc<TableReader>` 克隆（`TableReader` 内部共享同一 `File` 与解码缓存），不再为每张表、每次迭代器构造重复 `open` + 解析 footer/filter/index；缓存把句柄换出时，仍被迭代器持有的 `Arc` 会自然把 fd 用到最后，不会悬垂。
- **只读镜像背衬（`TableReader::open(data)`）**：当调用方或测试显式把整张表字节交进来时仍存在，但 DB 自己的 `get_cached_reader_locked` 现在一律打开**文件背衬** reader 并接上共享解码缓存；文件句柄用位置读 `read_at`/`seek_read`，不共享 seek 光标、不需要文件互斥锁。

书架/推车/活页夹都有硬上限：`FileCache` 最多 `capacity` 个池内 reader；`DecodedBlockCache` 与 `BlockCache` 各自按字节封顶（见下文 capacity=0 的细节差异），所以热点缓存不会无限涨。删除表/blob 时必须显式失效对应缓存键，否则可能读到“僵尸字节”。

## 2 为什么需要它

没有这些缓存时，一次点查往往要做：`open` 文件 → 读 footer/filter/index → 对每个数据块 `pread` + 解压 + CRC + 前缀解码。热点 key 重复访问时，打开文件、解析 header 与重复解码同一页都是纯重复劳动：

- **`FileCache` 省“反复打开文件 + 解析 header”**：同一个 `file_num` 的 reader 被点查和懒迭代器共享；容量有界，表极多时不会无限占 fd。
- **`DecodedBlockCache` 省“重复读盘 + 解压 + CRC + 解码”**：命中的是已验证的 `DecodedBlock`；同一数据块服务多个 key 点查（块内有多个条目）、跨块版本链、`BlockIterator` 扫描与不同线程的点查。内存有界且键包含 `file_num`，不会把不同表/不同编号的旧块串在一起。
- **`BlockCache` 省“重复读 Blob 大文件”**：blob 文件可能远大于块缓存预算，命中的整镜像解析后仍逐字段校验 `len` 与 `key`，坏数据 fail-closed 为 `Corruption`。
- **可观测与可调**：`Options::block_cache_capacity` 控制解码块缓存与 Blob 镜像块缓存的字节预算，`Options::file_cache_capacity` 控制 reader 池大小；`Metrics::block_cache_hits/misses` 汇总 Blob `BlockCache` 与 `DecodedBlockCache` 的命中/未中，`file_cache_hits/misses` 记录 DB 层点查/迭代器构造的 reader 池命中情况。
- **历史教训**：旧 Zig 版曾因迭代器借用缓存里的条目切片，在 `FileCache` 驱逐后发生 use-after-free（`c8c1320`）；Rust 版用 owned `Vec<BorrowedEntry>`、`Arc<TableReader>`、`Arc<DecodedBlock>` 与独立迭代器句柄把这类悬垂从类型层面消除。

## 3 长什么样

```
一次 DB 点查 / 懒迭代器建表（db.rs:get_cached_reader_locked）：
  FileCache.lookup(file_num) ──hit──► Arc<TableReader>（metrics.file_cache_hits++）
        │ miss（metrics.file_cache_misses++）
        ▼
  TableReader::open_file_cached("<n>.sst", n, decoded_block_cache.clone())
        │  只读 footer/filter/index 元数据；共享同一个 File + 缓存句柄
        ▼
  FileCache.insert(n, reader) ──► 返回 Arc<TableReader>

  之后 TableReader::get_chain / BlockIterator::load_block：
        ▼
  DecodedBlockCache.lookup((file_num, block_index)) ──hit──► Arc<DecodedBlock>
        │ miss（记解码缓存 miss）
        ▼
  read_file_range(File, offset, ...) 位置读 → verify_block(CRC+解压) → decode_block
        ▼
  DecodedBlockCache.insert((file_num, block_index), Arc<DecodedBlock>)（按预算驱逐）

Blob 大值读取（db.rs:resolve_value_locked）：
  BlockCache.lookup("blob-{n}") ──hit──► 整份 BLOB-n.blob 原始镜像 ──► 解析并校验 key/len
        │ miss
        ▼
  fs::read("BLOB-{n}.blob") ──► BlockCache.insert("blob-{n}", bytes) ──► 解析并校验 key/len
```

| 缓存 | 键 | 值 | 淘汰策略 | 容量与默认 |
|---|---|---|---|---|
| `FileCache` | `file_num: u64` | `Arc<TableReader>` | 严格 FIFO：`order: Vec<u64>` 队头先出，`lookup` 不刷新顺序 | `file_cache_capacity = 32`（`FileCache::new(0)` 也规范化为 32） |
| `DecodedBlockCache` | `(file_num: u64, block_index: usize)` | `Arc<DecodedBlock>` | 有界字节预算：`HashMap` + `VecDeque<(key, generation)>` 队列头淘汰；同键不重复插入 | `block_cache_capacity`（默认 8 MiB）；0 表示完全关闭（不存也不计 hit/miss） |
| `BlockCache` | `Vec<u8>`（DB 用 `blob-{n}`） | `Vec<u8>` 原始字节副本 | FIFO-ish clock：`entries: Vec` + `index` + `clock_hand`，按 `used_bytes` 驱逐 | `block_cache_capacity`（默认 8 MiB）；`BlockCache::new(0)` 自身最多保底 1 条，但 DB 容量 0 时跳过调用 |
| 表级统计 | — | `EntriesState` 的 `all_entries/cached_*` | 随 reader 生命周期 | `ensure_entries` 后保留全量条目（eager 统计/legacy 迭代器） |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `FileCache::lookup/insert/evict` | 平均 O(1)；`evict`/`insert` 找位置 O(n) | `order.remove(0)` / `position` 在小容量下可接受 |
| `DecodedBlockCache::lookup/insert` | 平均 O(1)；驱逐跳过陈旧队列项均摊 O(1) | 锁内短暂持有，解码/读盘在锁外进行；缓存条目是 `Arc` 克隆，不复制键值 |
| `DecodedBlockCache::invalidate_file` | O(该文件的缓存块数) | 压缩/FIFO/excise 删除输入表时调用，统计计数保留 |
| `BlockCache::lookup/insert` | 平均 O(1)；驱逐时每个被删项 O(n) 修正索引 | 命中返回借用切片，DB 先 `.to_vec()` 再继续修改缓存 |
| 空间 | 有界 | `FileCache` 最多 `capacity` 个池内 reader；解码块与 Blob 镜像各自按 `block_cache_capacity` 封顶（两者都启用时总内存预算上限约为两份预算之和） |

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
impl DecodedBlockCache {
    pub(crate) fn new(capacity_bytes: usize) -> Self;
    pub(crate) fn lookup(&self, file_num: u64, block_idx: usize) -> Option<Arc<DecodedBlock>>;
    pub(crate) fn insert(&self, file_num: u64, block_idx: usize, block: Arc<DecodedBlock>);
    pub(crate) fn invalidate_file(&self, file_num: u64);
    pub(crate) fn clear(&self);
    pub(crate) fn hits(&self) -> u64; pub(crate) fn misses(&self) -> u64;
}
```

- **容量与计量**：`decoded_block_size` 用所有 key/value 长度加每项 24 字节头部粗估再加 32 字节容器开销，按 `used_bytes` 精确封顶；单个块大于预算时仍能正常返回（当场解码），只是不写入缓存。`capacity_bytes == 0` 时 `lookup/insert` 立即返回且不增加 hit/miss，等价于彻底关闭。
- **驱逐与失效**：插入前循环从 `order` 队头弹出 `(key, generation)`，只有 `map` 中同 generation 的条目才真正删除并扣减 `used_bytes`；`invalidate_file(file_num)` 收集并移除该文件所有块，`clear()` 在关闭 DB 时清空条目但保留累计 hit/miss 便于关闭后读指标。队列中的陈旧项由 generation 检查安全跳过，不会误删后来重新插入的新块。
- **共享与并发**：`TableReaderInner` 新增 `decoded_cache: Option<(DecodedBlockCache, u64)>`；`decode_data_block` 先查缓存，未中才读块、`verify_block`/`decode_block`，再以 `Arc` 插入。命中路径不碰文件、不解压、不校验（只有已验证的块才可能进缓存）；缓存锁只包住哈希表操作，不在锁内做 I/O 或解码，多个线程可并发点查同一或不同 `TableReader`。`TableReader::reopen` 会把原 reader 的 `(cache, file_num)` 继续传给新 reader（路径或 Linux `/proc/self/fd` 回退都保留）。
- **`BlockIterator`**：当前块字段改为 `Option<Arc<DecodedBlock>>`；`load_block` 调 `decode_data_block`，命中时几乎零成本，未中才解码并写缓存。`ensure_entries` 同样逐块走缓存路径再克隆进 `all_entries`。
- **`FileCache`**（`crates/furnacedb-kv/src/filecache.rs`）：公开字段 `capacity`、`order`、`readers`、`hits`、`misses`；`new(0)` 规范化为 32；`lookup` 只读 map 不修改 `order`（严格 FIFO）；`insert` 已存在则替换，否则 `while readers.len() >= capacity && !order.is_empty()` 弹出队头并删除；`evict` 同步移除 map 与 `order`。`FileCache` 自身 hit/miss 字段与 DB `Metrics` 是两套计数：`DbInner::get_cached_reader_locked` 在调用前后另记 `metrics.file_cache_hits/misses`。
- **DB 接线（`db.rs`）**：`DbInner::get_cached_reader_locked` 先查 `FileCache`；未中则 `TableReader::open_file_cached(&sst_path, file_num, decoded_block_cache.clone())` 打开文件背衬 reader 并插入池，返回 `Arc<TableReader>`。点查 `sst_get_chain_locked`、懒迭代器 `open_file_table_for_iter_locked`/`build_lazy_iter_locked`、`gc_blobs_locked`、`checkpoint_locked`、`check_levels_locked`、`sstables_locked` 都复用这条池化路径；迭代器持有 reader 克隆，因此池后续驱逐不影响已打开的迭代器。`evict_caches_locked(file_num)` 同时 `file_cache.evict(file_num)` 与 `decoded_block_cache.invalidate_file(file_num)`。
- **Blob 镜像与失效**：`resolve_value_locked` 用 `blob_cache_key(h.file_num)`（`blob-{n}`）查 `BlockCache`；命中时复制整份 blob 文件字节到 `resolve_from_blob_image_locked` 解析。未中则 `fs::metadata` 取文件长度：`file_len <= block_cache_capacity` 时 `fs::read` 整份并插入 `BlockCache`；更大的 blob 走 `read_blob_record(&dirname, file_num, offset)` 仅流式解析目标记录，不占整文件内存。`materialize_range_del` resolver 同样走流式读取。`read_blob_record_from_data` 后校验记录长度等于 `h.len`、记录 key 等于请求 key，否则返回 `Corruption`（fail-closed）。`gc_blobs_locked` 删除 BLOB 文件时移除对应 `blob-{n}` 键；`free_resources_locked` 清空 `FileCache`、把 `block_cache = None` 并 `decoded_block_cache.clear()`。
- **指标映射**：`get_metrics_locked` 把 `metrics.block_cache_hits/misses`（Blob 原始镜像命中）加上 `decoded_block_cache.hits()/misses()`，因此同一字段反映两类块缓存的总命中/未中；`table_stats_locked` 只看当前仍在 `FileCache` 内的 reader 的条目数（未缓存的表不强行打开）。
- **所有权与并发**：`DbInner` 自身仍由 `DB { inner: Arc<Mutex<DbInner>> }` 保护；`FileCache`/`BlockCache` 是普通 `Clone + Default`，`DecodedBlockCache` 用内部 `Arc<Mutex<...>>` 以便 `TableReader` 在 DB 锁外（懒迭代器扫描、并发 `TableReader` 克隆）也能查缓存。`TableReader` 用 `Arc<TableReaderInner>` 共享，文件句柄是标准库 `File`（RAII 关闭）；`TableReader::reopen` 的 Linux `/proc/self/fd` 回退保证压缩删掉旧 SST 后，被快照钉住的独立迭代器仍能继续读旧 inode。
- **与旧实现差异**：移植初期 `get_cached_reader_locked` 把整张 SST 原始镜像塞进 `BlockCache` 再用 `TableReader::open(data)` 建内存 reader；迭代器则直接 `TableReader::open_file` 不经池、也不缓存解码块。现在改为：SST 不再存整表镜像，DB 一律文件背衬 + 位置读 + 共享有界解码块缓存；懒迭代器也走 `FileCache` 句柄池。`BlockCache` 只保留给 Blob 原始镜像，`BlockCache::new(0)` 的历史保底语义未变。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交同时带 `src/kv/filecache.zig`（约 100 行 FIFO reader 缓存）与 `util.BlockCache`，缓存表原始字节。
- **`47354dd`**：Blob 记录改为按 offset 流式解析（`read_blob_record_from_path`）；DB 只对不超过块缓存预算的小 blob 读取/缓存整份镜像，超大 blob 文件不再整文件 slurp，避免大值读取内存峰值与缓存预算冲突。
- **`e4c6e03`**：把 BlockCache 与 blob cache 真正接入 DB 读路径（`sst-{n}` 键、`remove` 供删表失效），并补 `disable_wal`/`wal_dir`/`read_only` 选项与 `DeleteSized`。
- **`870ba01`**：blob 整镜像进 BlockCache、`cached_data_bytes/smallest/largest` 表统计缓存、WAL 尾追加、`dirty` 脏关跟踪；迭代器按 span 剪枝文件。
- **`c8c1320`**：修复迭代器借用缓存条目导致的 use-after-free（即时代替借用为拷贝），并把 `materialize_range_del` 改为有界扫描；Rust 版对应测试是 `db_iterator_survives_cache_eviction`（`file_cache_capacity=2` 下逐条断言 10 张表）。
- **`c64527f`**：按需读块落地并声明“解码块不缓存”，`BlockCache` 只存原始 SST/blob 镜像；同期的 `9130462`/`ab92fea` 不改变缓存语义。
- **Rust 移植 `fbaf754`**：`util.rs:BlockCache` 与 `filecache.rs:FileCache` 重写为 owned `Vec<u8>`/`Arc<TableReader>`，`DB` 用 `Arc<Mutex<DbInner>>` 统一保护；当时仍保留“整表镜像进 BlockCache + 内存 reader”的移植等价实现。
- **`94fed00`**：文件背衬 reader 改用位置读 `read_at`/`seek_read`，去掉共享 seek 光标与文件互斥锁。
- **`c2eccf0`**：新增有界 `DecodedBlockCache` 并按 `(file_num, block_index)` 共享；`get_cached_reader_locked` 改开文件背衬 reader，懒迭代器复用 `FileCache` 池；`evict_caches_locked` 失效对应解码块；新增 `decoded_block_cache_shared_bounded_and_invalidated`、`decoded_block_cache_concurrent_readers_are_consistent`、`iter_reuses_reader_pool_and_shared_block_cache` 回归；`BlockCache` 缩回 Blob 镜像专用。

## 6 动手玩

实验 1——三层缓存各自的单测：

```sh
cargo test -p furnacedb-kv --lib util::tests::block_cache_basic
cargo test -p furnacedb-kv --lib util::tests::block_cache_zero_capacity_stays_bounded
cargo test -p furnacedb-kv --lib filecache::tests::file_cache_fifo
cargo test -p furnacedb-kv --lib table_reader::tests::decoded_block_cache_shared_bounded_and_invalidated
cargo test -p furnacedb-kv --lib table_reader::tests::decoded_block_cache_concurrent_readers_are_consistent
```

前三条验证旧接口的命中/超大值拒收/同键替换/`remove`、`BlockCache::new(0)` 最多一条、`FileCache` 严格 FIFO；后两条验证解码块的跨 reader 共享命中、`invalidate_file`、字节预算封顶、零容量关闭以及 4 线程并发读取一致性。

实验 2——DB 指标与迭代器抗驱逐：

```sh
cargo test -p furnacedb-kv --lib db::tests::db_block_cache_repeat_reads
cargo test -p furnacedb-kv --lib db::tests::iter_reuses_reader_pool_and_shared_block_cache
cargo test -p furnacedb-kv --lib db::tests::db_iterator_survives_cache_eviction
```

第一条在 `file_cache_capacity=1` 交替点查两张表并断言解码缓存命中与未中都出现；第二条断言第二次建懒迭代器会命中 reader 池且重复点查命中解码块；第三条把 `file_cache_capacity` 设为 2、刷出 10 张小表后全表迭代，验证池驱逐不会造成串味或崩溃。

实验 3——CLI 基准与缓存开关对比：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-cache
./target/release/furnacedb bench /tmp/ds-cache 2000
./target/release/furnacedb check /tmp/ds-cache   # keys / sst_files / flushes / compactions / format
```

小 Rust 对比实验：

```rust
use furnacedb_kv::{DB, Options};
let opts = Options { block_cache_capacity: 0, ..Options::for_tests() };
let db = DB::open("/tmp/ds-cache-nocache", opts).unwrap();
db.set(b"k", b"v").unwrap();
let _ = db.get(b"k").unwrap();
let _ = db.get(b"k").unwrap();
let m = db.get_metrics();
assert_eq!(m.block_cache_hits, 0); // 容量 0 时解码块缓存与 Blob 缓存都不工作
db.close().unwrap();
```

把 `block_cache_capacity` 换成默认或较小值重跑，观察 `Metrics` 命中/未中次数变化；再调小 `file_cache_capacity` 对比 `file_cache_hits` 与 `block_cache_hits` 谁先涨。

## 7 自测 3 问

1. 解码块缓存为什么键是 `(file_num, block_index)`，而不是 `(path, offset)` 或只按内容哈希？
   <details><summary>答案</summary>SST 不可变且表号在 manifest 中单调递增；`file_num + 块索引` 是稳定、紧凑的定位键，不需要每次访问做内容哈希。删除/压缩旧表时 `evict_caches_locked(file_num)` 一次性 `invalidate_file(file_num)`，避免旧表号被复用或删表后残留“僵尸块”；`invalidate_file` 只移除该表条目并保留统计计数。如果按 offset 做键，同一个物理块可能被不同表复用而串数据；按内容哈希则多一次哈希且块内容本来就在索引里。</details>

2. `DecodedBlockCache` 命中时还会做 CRC 校验吗？失败块会被缓存吗？
   <details><summary>答案</summary>不会重复 CRC。只有 `decode_data_block` 成功通过边界检查、`verify_block`（CRC + 解压）和 `decode_block` 前缀解码之后才会 `insert`，所以命中返回的 `Arc<DecodedBlock>` 等价于“已验证解析结果”；任何坏块/截断/坏压缩都在插入前返回 `Corruption`，不会污染缓存。首次访问仍需完整校验，这正是缓存只省重复工作的边界。</details>

3. 缓存命中能保证读到“最新”吗？靠什么失效？
   <details><summary>答案</summary>缓存只负责加速，不决定可见性：SST 与 blob 文件一旦写出就不可变，版本新旧由 `seq`/快照与 `FileMeta`/`Version` 决定。失效靠显式清理——压缩/FIFO 淘汰、excise、GC 删除表时 `evict_caches_locked` 调 `FileCache::evict` 与 `DecodedBlockCache::invalidate_file(file_num)`；`gc_blobs_locked` 删 BLOB 时移除 `blob-{n}`；关闭数据库时 `free_resources_locked` 清空池、解码缓存并从 DB 移除 `block_cache`。若忘记显式失效，才可能出现删后仍命中的僵尸字节。</details>

## 8 误区与扩展

- **误区 1：“`BlockCache` 缓存解码块，`DecodedBlockCache` 是多余的”** → 纠正：两者键值形态不同。`BlockCache` 是 `Vec<u8>` 原始字节缓存，现在只给小型 Blob 镜像用（保留通用 API 与零容量历史语义）；解码块是含 `Vec<Vec<u8>>` 的结构，按 `(file_num, block_index)` 共享 `Arc<DecodedBlock>`，单独维护字节预算和按表失效。大 blob 文件超过块缓存预算时直接流式读记录，不写 `BlockCache`。
- **误区 2：“`FileCache` 是 LRU，`lookup` 会把书移到最新”** → 纠正：`FileCache::lookup` 只读 map，不修改 `order`；`insert` 只从队头淘汰，是严格 FIFO。解码块缓存同样按 FIFO 顺序淘汰，不做最近使用排序。
- **误区 3：“缓存越大一定越好”** → 纠正：解码块缓存与 Blob 镜像缓存共享同一个 `block_cache_capacity` 数值但各自独立封顶，大 blob 与大量数据块仍可能互相逐出、或让总内存接近两份预算；观察 `Metrics` 的命中/未中比与 workload 再调容量和 `blob_threshold_bytes`。
- **误区 4：“缓存命中即跨过快照/事务语义”** → 纠正：解码块缓存只存不可变 SST 的物理块，可见性仍由 `get_at_locked` 的 snapshot/事务 overlay、memtable/immutable 与每层版本选择决定；事务自己的读写仍走 `Txn` 镜像与 `s_get_many`，缓存不参与隔离判断。
- **误区 5：“懒迭代器不经过 FileCache，直接开文件”** → 纠正：这条只适用于旧移植实现；当前 `open_file_table_for_iter_locked` 调 `get_cached_reader_locked` 拿池化的文件背衬 reader，缓存换出的旧 reader 只要被迭代器 `Arc` 持有就继续存活。
- **下一步**：读 [SSTable](sstable.md) 理解块格式与 `decode_data_block` → [布隆过滤器](bloom-filter.md) 看打开表后的第一道剪枝 → [合并迭代器](merging-iterator.md) 看 `BlockIterator` 如何用这些 reader 做 k 路归并；扩展阅读 `../docs/11-边角关键-印章耳朵与缓存.md`、`../.algorithms/ondemand-read.md`、`../.commit/870ba01-perf-caches-pruning.md`、`../.commit/c8c1320-iterator-use-after-free.md`、`../.commit/c2eccf0-decoded-cache-reader-pool-orphans.md`。
