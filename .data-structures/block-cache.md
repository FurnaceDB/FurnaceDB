# 前台小推车与常用书架：块缓存、文件缓存和 Blob 镜像

> 一句话：`crates/furnacedb-kv/src/util.rs` 的 `BlockCache` 是按字节预算淘汰的 key/value 缓存，`crates/furnacedb-kv/src/filecache.rs` 的 `FileCache` 是按 file_num FIFO 缓存 `Arc<TableReader>` 句柄；`crates/furnacedb-kv/src/db.rs` 用它们缓存原始 SST/Blob 文件镜像与表 reader，并暴露 `block_cache_hits/misses`、`file_cache_hits/misses` 指标。（符号以源码为准）

## 1 生活比喻

读者天天借《三体》，管理员学精了，设了两层“手边架”：

- **前台小推车（`BlockCache`）**：把最常被点名的整份原始资料复印件放在推车上——在当前实现里，放的是**整张 SST 文件的原始字节镜像**（键 `sst-{file_num}`）和**不超过缓存预算的 BLOB 文件原始字节镜像**（键 `blob-{file_num}`；更大的 blob 不再整份读入），不是解压后的某个数据块。有人要，先摸推车：命中就直接拿复印件解析/定位，省掉一次 `fs::read`；没有才回仓库取整份文件，再复印一份放车上。
- **常用书架（`FileCache`）**：把已经“拆封登记好”的 32 本书（`Arc<TableReader>`）按文件号摆在一个 FIFO 书架上。查表先看书架：在架上就直接拿到解析好 footer/filter/index 的 reader；不在才去推车/仓库找字节、重新 `TableReader::open(data)` 建 reader。

推车有容量上限（默认 8MB，按 key+value 字节计），满了就从 `clock_hand` 指向的位置开始扔；书架容量默认 32 本，满了按进入顺序扔最旧的一本（FIFO，不是 LRU）。还有一条诚实规矩：**解码后的数据块不缓存**——每次点查需要时现场解压，草稿用完即扔；推车只收干净、完整的原始镜像，并且压缩删除表或 GC 删 blob 时必须显式失效对应键，否则会读到“僵尸字节”。

## 2 为什么需要它

没有缓存，每次点查都要走：`fs::read` 整个文件 → 解析 footer/filter/index → 解压/CRC → 解码目标块。热点 key 反复读时，磁盘读取与 header 解析纯属重复劳动。两层缓存各管一段：

- **`FileCache` 省“打开 + 解析头”**：同一个 file_num 的 `TableReader` 被复用，避免每次点查重新读 footer、解 filter/index；
- **`BlockCache` 省“重新读盘”**：在 DB 的 `get_cached_reader_locked` 里缓存整张 SST 镜像，在 `resolve_value_locked` 里缓存整份 blob 镜像，避免重复读大文件；
- **可观测与可调**：`Options::block_cache_capacity`（默认 8 MiB）、`Options::file_cache_capacity`（默认 32），`Metrics` 里的 `block_cache_hits/misses`、`file_cache_hits/misses` 反映效果；`gc_blobs_locked`/`evict_caches_locked` 在删除文件时清理对应缓存；
- **历史教训**：旧 Zig 版曾因迭代器借用缓存里的条目切片，在 `FileCache` 驱逐后发生 use-after-free（`c8c1320`）；Rust 版用 owned `Vec<BorrowedEntry>`/`Arc<TableReader>` 与独立迭代器句柄把这类悬垂从类型层面消除。

## 3 长什么样

```
一次 DB 点查（db.rs:sst_get_chain_locked → get_cached_reader_locked）：
  MemTable / immutables 未命中
        ▼
  FileCache.lookup(file_num) ──hit──► Arc<TableReader>（记 file_cache_hits）
        │ miss（记 file_cache_misses + 自己维护 Metrics）
        ▼
  BlockCache.lookup("sst-{file_num}") ──hit──► 原始整表字节副本（记 block_cache_hits）
        │ miss（记 block_cache_misses）
        ▼
  fs::read("<file_num>.sst") ──► BlockCache.insert("sst-{n}", bytes)
        ▼
  TableReader::open(bytes) ──► FileCache.insert(n, Arc<TableReader>)
        ▼
  TableReader::get_chain(...)（需要时解压/解码数据块，不缓存解码块）

Blob 大值读取（db.rs:resolve_value_locked）：
  BlockCache.lookup("blob-{n}") ──hit──► 整份 BLOB-n.blob 镜像 ──► 解析 BlobHandle 记录
        │ miss
        ▼
  fs::metadata("BLOB-{n}.blob")
    ├─ file_len <= block_cache_capacity：fs::read 整份 → BlockCache.insert("blob-{n}", bytes)
    └─ 超过预算：read_blob_record_from_path 从 offset 流式读单条记录（CRC/解压）并校验 key/len
```

| 缓存 | 键 | 值 | 淘汰策略 | 默认容量 |
|---|---|---|---|---|
| `FileCache` | `file_num: u64` | `Arc<TableReader>` | FIFO：`order: Vec<u64>` 队头先出；`lookup` 不调整顺序 | `file_cache_capacity = 32`（`FileCache::new(0)` 也变 32） |
| `BlockCache` | 调用方 `Vec<u8>`，DB 用 `sst-{n}` 或 `blob-{n}` | `Vec<u8>` 原始字节副本 | FIFO-ish clock：`entries: Vec` + `index: HashMap<Vec<u8>, usize>` + `clock_hand`，按 `used_bytes` 与 `capacity_bytes` 驱逐 | `block_cache_capacity = 8 * 1024 * 1024`；0 表示 DB 层关闭缓存使用 |
| 解码块 | — | 不缓存 | 每次 `decode_data_block` 现场解压 | — |
| 表级统计 | — | `EntriesState.cached_*` | 随 reader 生命周期 | — |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `FileCache::lookup/insert/evict` | 平均 O(1)；`evict` 找位置 O(n) | `order.remove(0)` 小容量下可接受 |
| `BlockCache::lookup` | 平均 O(1) | `HashMap<Vec<u8>, usize>` 定位后返回借用切片，命中/未中计数 |
| `BlockCache::insert` | 平均 O(1) + 驱逐时每项 O(n) 重排索引 | 替换同键只改 value 与 `used_bytes`；超大单值（容量>0 时）拒绝入缓存 |
| 空间 | 有界 | `FileCache` 最多 `capacity` 个 reader；`BlockCache` 按字节封顶（见下文 capacity=0 特例） |

## 4 源码实现

`BlockCache`（`crates/furnacedb-kv/src/util.rs`）：

```rust
pub struct BlockCache {
    capacity_bytes: usize, used_bytes: usize,
    index: HashMap<Vec<u8>, usize>, entries: Vec<BlockCacheEntry>,
    clock_hand: usize, hits: u64, misses: u64,
}
impl BlockCache {
    pub fn new(capacity_bytes: usize) -> Self;
    pub fn lookup(&mut self, key: &[u8]) -> Option<&[u8]>;
    pub fn insert(&mut self, key: &[u8], value: &[u8]);
    pub fn remove(&mut self, key: &[u8]);
    pub fn hits(&self) -> u64; pub fn misses(&self) -> u64;
    pub fn used_bytes(&self) -> usize; pub fn len(&self) -> usize; pub fn is_empty(&self) -> bool;
}
```

- **字段与替换语义**：每个 `BlockCacheEntry` 拥有 `key: Vec<u8>` 与 `value: Vec<u8>`；`insert` 遇到已存在的键时先 `used_bytes -= 旧值长度`、替换 value、再加新长度（key 长度不重复计），不移动 entry 也不更新任何“最近使用”标记。新键插入前循环驱逐：只要 `used_bytes + key.len() + value.len() > capacity_bytes` 且表非空，就删除 `clock_hand` 位置的 entry、从 `index` 移除该键、`used_bytes` 减去 `key.len()+value.len()`，然后遍历 `index.values_mut()` 把所有大于被删下标的索引减 1；`clock_hand` 在每次删除后若越界归零（不递增，因此表现为循环式 FIFO/clock 混合）。插入完成后把新 entry 放到 `entries` 末尾并登记索引。
- **容量边界与 0 容量特例**：若 `capacity_bytes > 0` 且单条 `value.len() > capacity_bytes`，`insert` 直接返回不缓存（防止一个大值清空整个缓存）；若 `capacity_bytes == 0`，这个“超大拒绝”判断被跳过，但驱逐循环条件 `used_bytes + key + value > 0` 恒真，于是每次插入都会把旧条目全赶走，最终任何时刻最多保留 **1** 条最新记录——这正是测试 `block_cache_zero_capacity_stays_bounded` 锁定的语义（Go 修复项 `TestBlockCacheZeroCapacityStaysBounded` 的移植）。`lookup` 返回借用切片 `Option<&[u8]>`，DB 调用方先 `.to_vec()` 复制出来再使用，避免与后续 `insert` 的可变借用冲突；`remove` 不存在时 no-op，存在时删除并调整 `clock_hand`（大于 0 则减 1）与索引。
- **`FileCache`**（`crates/furnacedb-kv/src/filecache.rs`）：公开字段 `capacity`、`order: Vec<u64>`、`readers: HashMap<u64, Arc<TableReader>>`、`hits`、`misses`。`new(0)` 将容量规范化为 32；`lookup(&mut self, file_num) -> Option<&Arc<TableReader>>` 命中递增 `hits` 返回引用，否则递增 `misses` 返回 `None`，**不改变 `order`**（严格 FIFO）；`insert` 若 file_num 已存在只替换 value（`Entry::Occupied`），否则 `while self.readers.len() >= self.capacity && !self.order.is_empty()` 从 `order.remove(0)` 弹出最旧文件号并从 map 删除，再插入新 reader 并 `order.push(file_num)`；`evict(file_num)` 同时删除 map 项与 order 中位置；`clear/len/is_empty` 为辅助操作。注意 `FileCache` 自身维护的 `hits/misses` 字段在 DB 路径里并不直接读取——`get_cached_reader_locked` 在调用 `file_cache.lookup` 前后另记自己的 `Metrics`，两套计数不要混淆。
- **DB 接线（`db.rs`）**：`get_cached_reader_locked` 先查 `FileCache`；未中则当 `block_cache_capacity > 0` 时用键 `format!("sst-{file_num}")` 查 `BlockCache`，命中记 `block_cache_hits` 并把字节 `.to_vec()` 出来，未中记 `block_cache_misses` 后 `fs::read(sst_path)` 并把**整个文件镜像**插入 `BlockCache`；然后 `Arc::new(TableReader::open(data)?)` 放进 `FileCache` 返回。也就是说 DB 点查路径用的是**内存背衬** `TableReader`（整表字节已经读进内存），而迭代器路径 `build_lazy_iter_locked` 用 `open_file_table_for_iter_locked` 直接 `TableReader::open_file(path)`，不经过这两个缓存。`block_cache_capacity == 0` 时 DB 完全跳过 BlockCache 的 lookup/insert/remove 分支（`self.block_cache` 虽构造为 `Some(BlockCache::new(0))` 但不再使用），读路径也就没有 block cache 命中记录。
- **Blob 镜像与失效**：`resolve_value_locked` 遇到 `decode_blob_handle(value)` 命中的值，使用 `blob_cache_key(h.file_num)`（`blob-{n}`）查 `BlockCache`；命中时复制整份 blob 文件字节到 `resolve_from_blob_image_locked` 解析。未中时先 `fs::metadata`：`file_len <= block_cache_capacity` 才 `fs::read` 整份并插入 `BlockCache`；超预算大文件调用 `read_blob_record` → `blob.rs:read_blob_record_from_path` 从 `offset` 流式解析目标记录（只分配记录字段与 BufReader 缓冲），不再把整个 `BLOB-*.blob` 读入内存。两条路径最终都校验记录长度等于 `h.len`、记录 key 等于请求 key，否则返回 `Corruption`（fail-closed）。`materialize_range_del` resolver 同样走流式 `read_blob_record`。`evict_caches_locked(file_num)` 在 leveled 压缩删除输入表时同时 `file_cache.evict` 与 `block_cache.remove("sst-{n}")`；FIFO/Universal 淘汰、`gc_blobs_locked` 删除 BLOB 文件时也会移除对应键。`free_resources_locked`（close 时）重置 `FileCache` 并把 `block_cache = None`。
- **所有权与并发**：`BlockCache` 与 `FileCache` 都是普通 `Clone + Default` 结构，自身不含锁，由 `DB { inner: Arc<Mutex<DbInner>> }` 串行保护；缓存值全是 owned `Vec<u8>` 或 `Arc<TableReader>`，驱逐/替换不会让借出的引用悬垂（`lookup` 的借用受 `&mut self` 约束，DB 复制后才继续改缓存）。`TableReader` 内部 `Arc<TableReaderInner>` 与 `TableReader::reopen` 的 Linux `/proc/self/fd` 回退保证旧 SST 被压缩删除后，独立的懒迭代器/克隆仍能按原 inode 读取——这发生在迭代器自己持有的 file-backed reader 上，不依赖 FileCache。
- **与旧实现差异**：Zig/Go 版的 `BlockCache` 同样缓存“原始表字节 `sst-{n}` 与 blob 整镜像”而非解码块（`c64527f` 明确声明解码块不缓存）；Rust 版把 key/value 都改成 `Vec<u8>` owned，`lookup` 增加 `remove` 联动索引修正，capacity=0 保留“最多一条”的防无界语义；`FileCache` 从存放裸指针/自管 `TableReader` 改为 `Arc<TableReader>`，不再需要手动 `deinit` 旧 reader。历史文档若写“BlockCache 按 `(file, offset)` 缓存解码块”，那只是曾经暂缓的设想，不是当前实现。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交同时带 `src/kv/filecache.zig`（约 100 行 FIFO reader 缓存）与 `util.BlockCache`，缓存表原始字节。
- **`e4c6e03`**：把 BlockCache 与 blob cache 真正接入 DB 读路径（`sst-{n}` 键、`remove` 供删表失效），并补 `disable_wal`/`wal_dir`/`read_only` 选项与 `DeleteSized`。
- **`870ba01`**：blob 整镜像进 BlockCache、`cached_data_bytes/smallest/largest` 表统计缓存、WAL 尾追加、`dirty` 脏关跟踪；迭代器按 span 剪枝文件。
- **`c8c1320`**：修复迭代器借用缓存条目导致的 use-after-free（即时代替借用为拷贝），并把 `materialize_range_del` 改为有界扫描；Rust 版对应测试是 `db_iterator_survives_cache_eviction`（`file_cache_capacity=2` 下逐条断言 10 张表）。
- **`c64527f`**：按需读块落地并重申“解码块（scratch）不缓存”，`BlockCache` 继续只存原始 SST/blob 镜像；同期的 `9130462`（事务 `recent_writes` 两阶段剪枝）与 `ab92fea`（paranoid 接线、文件名收口）不改变缓存语义。
- **`b825e85`**：Blob 记录支持按 offset 流式读取（`read_blob_record_from_path`）；DB 只对不超过块缓存预算的小 blob 读取/缓存整份镜像，超大 blob 文件不再整文件 slurp；`materialize_range_del` resolver 同步流式；新增 `blob_record_stream_reads_selected_record_and_rejects_truncation` 与 `db_large_blob_reads_stream_when_larger_than_block_cache` 回归。
- **Rust 移植 `fbaf754`**：`util.rs:BlockCache` 与 `filecache.rs:FileCache` 重写为 owned `Vec<u8>`/`Arc<TableReader>`，`BlockCache::insert` 保留零容量最多一条的行为，`DB` 用 `Arc<Mutex<DbInner>>` 统一保护，`get_cached_reader_locked`/`evict_caches_locked`/`resolve_value_locked`/`gc_blobs_locked` 构成完整接线；`Options` 默认值 8 MiB / 32。
- **`c2c5a15`（PR #1 Rust 补齐）**：懒迭代器改用独立 file-backed `TableReader` 并能安全 `reopen`（Linux `/proc/self/fd`），避免快照克隆依赖被压缩删除的目录项或共享 FileCache 句柄；`80484c8` 合并 PR #1。

## 6 动手玩

实验 1——两层缓存各自的单测：

```sh
cargo test -p furnacedb-kv --lib util::tests::block_cache_basic
cargo test -p furnacedb-kv --lib util::tests::block_cache_zero_capacity_stays_bounded
cargo test -p furnacedb-kv --lib filecache::tests::file_cache_fifo
```

第一条验证 lookup 命中/未中、超大值拒收、同键替换、`remove` 失效；第二条断言 `BlockCache::new(0)` 插入 k1、k2 后 `len()==1` 且 k2 可读；第三条验证容量 2 时插 1/2/3 会淘汰 1（FIFO），`lookup` 不改变淘汰顺序，`evict`/`clear` 生效。

实验 2——DB 指标与迭代器抗驱逐：

```sh
cargo test -p furnacedb-kv --lib db::tests::db_block_cache_repeat_reads
cargo test -p furnacedb-kv --lib db::tests::db_iterator_survives_cache_eviction
```

第一条同一 key 读两次并断言 `block_cache_hits >= 1 && block_cache_misses >= 1`；第二条把 `file_cache_capacity` 设为 2、刷出 10 张小表后全表迭代，验证驱逐不会造成串味或崩溃。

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
assert_eq!(m.block_cache_hits, 0); // 容量 0 时 DB 完全跳过 BlockCache 分支
db.close().unwrap();
```

把 `block_cache_capacity` 换成默认或较小值重跑，观察 `Metrics` 命中/未中次数变化；再用 `Options { memtable_size_bytes: 4096, .. }` 配合多次写入强制 flush，比较 `file_cache_hits` 与 `block_cache_hits` 哪个先涨。

## 7 自测 3 问

1. `BlockCache` 的键 `sst-{n}` / `blob-{n}` 有什么优缺点？为什么不按 `(file, offset)` 缓存解码块？
   <details><summary>答案</summary>当前实现选择整文件原始镜像：实现简单、一次读盘可服务多个块与多次点查，代价是大文件占用整个缓存预算，且一个块变化（虽然 SST 不可变）也无需拆键。用 `(file, offset)` 缓存解码块能更省内存、避免重复解压，但要处理解码块失效、键长与内存核算，且在压缩/GC 删文件时同样要显式 `remove`；本仓库诚实保留“解码块不缓存”，每访问一块现场解码。</details>

2. 为什么 `BlockCache::new(0)` 与 DB 的 `block_cache_capacity = 0` 行为不同？
   <details><summary>答案</summary>独立的 `BlockCache::new(0)` 在 `insert` 时跳过“超大值拒绝”的条件，但驱逐循环仍在每次插入时把旧条目清空，结果最多保留最新一条（有限的“保底一条”语义，测试锁定 `len()==1`）。DB 层的 `block_cache_capacity == 0` 则是总开关：`get_cached_reader_locked`/`resolve_value_locked` 根本不查也不写 `BlockCache`，所以不会产生 block cache 命中，也没有缓存占用。读代码时别把两者混为一谈。</details>

3. 缓存命中能保证读到“最新”吗？靠什么失效？
   <details><summary>答案</summary>缓存只负责加速，不决定可见性：SST 与 blob 文件一旦写出就不可变，版本新旧由 `seq`/快照与 `FileMeta`/`Version` 决定；`DB` 用 `Mutex` 串行化读写路径。失效靠显式清理——压缩/FIFO 淘汰旧表时 `evict_caches_locked` 调 `FileCache::evict` 与 `BlockCache::remove("sst-{n}")`，`gc_blobs_locked` 删 BLOB 文件时移除 `blob-{n}`；关闭数据库时 `free_resources_locked` 清空两层缓存。若忘记 remove，才可能出现删后仍命中的僵尸字节。</details>

## 8 误区与扩展

- **误区 1：“`BlockCache` 缓存的是解码后的块，按 `(file, offset)` 索引”** → 纠正：当前 Rust 实现缓存的是整张 SST 原始字节与不超过缓存预算的整份 BLOB 原始字节（键 `sst-{file_num}` / `blob-{file_num}`）；超预算大 Blob 文件由 `read_blob_record_from_path` 按 offset 流式读取单条记录，不整份占用 `BlockCache`；解码块按需现解，不进入 `BlockCache`。
- **误区 2：“`FileCache` 是 LRU，`lookup` 会把书移到最新”** → 纠正：`FileCache::lookup` 只读 map，不修改 `order`；`insert` 只从队头淘汰，是严格 FIFO。同理 `BlockCache` 也按固定 `clock_hand` 删除，不做“最近最少使用”排序。
- **误区 3：“缓存越大一定越好”** → 纠正：缓存有字节预算，超大单值在容量>0 时被拒绝；大 blob 记入同一 `BlockCache` 会挤掉 SST 镜像份额，观察 `Metrics` 的命中/未中比再调 `block_cache_capacity` 与 `blob_threshold_bytes`。
- **误区 4：“缓存命中即读到最新值”** → 纠正：可见性来自快照与版本，不来自缓存；压缩/GC 后必须显式失效对应 `sst-{n}`/`blob-{n}`。迭代器也不依赖 FileCache 句柄（直接 `TableReader::open_file`），删文件后靠自身 fd 与 Linux `/proc/self/fd` 回退继续读旧 inode。
- **下一步**：读 [SSTable](sstable.md) 理解被缓存的文件格式 → [布隆过滤器](bloom-filter.md) 看打开表后先查什么 → [合并迭代器](merging-iterator.md) 看不走 FileCache 的懒迭代器；扩展阅读 `../docs/11-边角关键-印章耳朵与缓存.md`、`../.algorithms/ondemand-read.md`、`../.commit/870ba01-perf-caches-pruning.md`、`../.commit/c8c1320-iterator-use-after-free.md`。
