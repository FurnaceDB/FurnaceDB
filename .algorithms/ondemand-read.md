# 按需读块与块游标：只翻要查的那一页（on-demand read）

> 一句话：解决“打开 SSTable 就全量解码太贵”——像查大百科只读目录/索引和需要的那一页，块游标一次只把一页摊在桌上；源码锚点 `crates/furnacedb-kv/src/table_reader.rs:TableReader/BlockIterator/TableIterator`、`lazy_iter.rs:LazyIterator`、`merge_iter.rs:MergeIter`、`db.rs:DB::get_at_locked/build_lazy_iter_locked`。行号会漂移，以符号名为准。

## 1 生活比喻

旧规矩很笨：借一本书先把整本复印下来（eager：`open` 时把全部条目解成 `all_entries`）。新规矩聪明（on-demand）：进馆只在登记卡上抄三样东西——目录（footer 指向的 index）、检索标签（Bloom filter）、文件校验口径；正文要查哪一页才解码哪一块。

读者点查 `get("user-042")`：先问 Bloom“这书里可能有吗”，有就按 index 的块末键二分定位块号，读出该块（带 5 字节 trailer 校验 CRC 再解压），块内再二分键，命中即返回。若版本链跨块，才继续读下一块。做全表扫描时，`BlockIterator` 像一只书立，永远只摊开当前一页，翻页时丢掉上一页再装新页；真正的全量统计（`stats`、`check_levels`、外部导入）才走 `ensure_entries` 一次性解码。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 打开即全量解码 | `open` 一本大书就 O(n) CPU/内存，Bloom 拦掉的点查也白解整表 | `c64527f` 原 Zig 版做懒打开 + `ensureEntries`；Rust `TableReader::open` 只解 footer/filter/index 元数据 |
| 扫描时反复打开/分配整表 | 大范围扫描重复解码，内存峰值高 | Rust `BlockIterator` 按需逐块解码，`MergeIter::TableCursor` 使用它 |
| 迭代器构造时打开所有表 | 小范围前缀扫描却付费读全库 | `870ba01` 迭代器剪枝；Rust `build_lazy_iter_locked` 先按 bounds/prefix/table_filter 过滤 `FileMeta` |
| 旧表被压缩删除后克隆迭代器打不开 | 快照迭代器失效（`NotFound`） | `c2c5a15` 在 Linux 上用 `/proc/self/fd/<fd>` 重新打开独立句柄 |
| 解析边界不设防 | 脏块/坏 footer 导致越界或 panic | `f74f507` 溢出安全解析；Rust 全链 `checked_slice`/`range_in` 返回 `Corruption` |

说明：Rust 实现没有移植原 Zig 的两槽 scratch 环；现在由**有界 `DecodedBlockCache`** 按 `(file_num, block_index)` 缓存已验证的 `Arc<DecodedBlock>`（容量 `block_cache_capacity`，0 关闭），并由 `FileCache` 池化 reader（点查与懒迭代器共享）。`BlockCache` 只保留 Blob 原始镜像缓存，不再缓存整张 SST 镜像。见第 4、5 节。

## 3 怎么做

打开（`open_table_reader` / `open_table_reader_file`）：

```
文件字节 / File
  → parse_header:
       检查总长 ≥ 40B，读末尾 40B footer
       [index_off u64][index_len u64][filter_off u64][filter_len u64][SST_MAGIC u64]
       校验 magic 与各 handle 范围（每个块含 5B trailer）
       verify_block(filter块) → 解压 → [bits_len u32][bits...][probes u8]
       verify_block(index块)  → 解压 → decode_block → IndexEntry{last_key, handle}
  → 只保存 data/file、file_size、path、index、filter_bits、filter_probes
  → decoded_cache: Option<(DecodedBlockCache, file_num)>（DB 路径共享；单测 open_file 可为空）
  → entries: Mutex<EntriesState{all_entries, entries_loaded:false, ...}>
```

点查（`TableReader::get_chain`；`DB::get_at_locked` 经 `get_cached_reader_locked` 调用）：

```
get_chain(user_key, snapshot)
  → may_contain? 否 → Ok(None)（Bloom 无假阴性）
  → find_start_block: 对 index[].last_key 的 user 部分二分 → 起始块
  → for 块 in start..:
       decode_data_block: 先查 DecodedBlockCache(file_num, block) 命中直接用
         未中才读 [offset, offset+size+5)
         → verify_block（校验 CRC、按 ctype 解压）→ decode_block → 插入有界缓存
       ／块内对解码后的 keys 二分，扫描同 user_key 的版本链
      ／遇到 SET/墓碑终止；MERGE 记入 Chain 并降 seq 继续；跨块才读下一块
  → 返回 Chain（或 None）
```

扫描与迭代器（`DB::new_iter`）：

```
build_lazy_iter_locked(IterOptions)
  → 固定 snapshot（None 用 last_seq）
  → MemTable/immutable 变成 OwnedCursor；每个相关 SST 经 FileCache reader 池取共享表 reader
  → LazyIterator 用 MergeIter 多路归并
       TableCursor 内含 BlockIterator：只保留 Option<Arc<DecodedBlock>> 当前块
       seek_ge/seek_lt 通过 index 定位块 → 解当前块 → 定位
       next/prev 若跨块才 load_block 相邻块
  → 每次只结算一个 user-key 组并应用 bounds/prefix/table_filter/snapshot/merger
```

| 路径 | 复杂度 | 内存/说明 |
|---|---|---|
| `open`（元数据） | O(index + filter 块大小) | 不随数据条目总数线性膨胀；data blocks 未解码 |
| 点查命中 | O(log 块数 + log 块内条目) + 命中块解码；解码块缓存命中时省去读盘/CRC/解压/解码 | Bloom 未命中时只付一次 filter 检查；跨块链最多多看下一块；缓存按 `block_cache_capacity` 字节预算有界 |
| `BlockIterator` 前向/后向扫描 | O(访问到的条目) + O(访问块数) | 游标只保留当前块 `Option<Arc<DecodedBlock>>`；共享解码缓存仍按预算保留历史热块 |
| `ensure_entries` / `TableIterator` | O(全部条目) 一次性解码 | 供 `stats`、`check_levels`、`ingest`、外部迭代；内存 O(n) |
| 克隆懒迭代器 | 每表一次 `reopen` + 重新定位 | 文件被删时 Linux 走 `/proc/self/fd/<fd>`；非 Linux 返回 `NotFound` |

## 4 源码实现

- `crates/furnacedb-kv/src/table_reader.rs`：
  - `TableReaderInner { data: Option<Vec<u8>>, file: Option<File>, file_size, path: Option<PathBuf>, entries: Mutex<EntriesState>, filter_bits, filter_probes, index, decoded_cache: Option<(DecodedBlockCache, u64)> }`；`TableReader { inner: Arc<TableReaderInner> }` 低成本 `Clone`，只读共享。`EntriesState` 缓存 `all_entries`、`entries_loaded`、`num_entries`、`cached_data_bytes`、`cached_smallest/largest`；锁中毒用 `unwrap_or_else(|e| e.into_inner())` 恢复。`DecodedBlockCache` 内部 `Arc<Mutex<...>>` 共享 `map: HashMap<(u64,usize), CachedDecodedBlock>`、`order: VecDeque<(key, generation)>` 与字节预算；`Arc<DecodedBlock>` 让命中只克隆指针。
  - `range_in(total, off, size, trailer)` 用减法检查边界，防止 `off+size` 溢出；`read_range_copy` 对内存表直接切片，对文件表调用 `read_file_range`：Unix 用 `std::os::unix::fs::FileExt::read_at`、Windows 用 `seek_read`，分段读满（`Interrupted` 重试，`Ok(0)`/提前 EOF 映射 `UnexpectedEof` → `Corruption`），其他平台回退独立 `try_clone` + `seek` + `read_exact`。位置读不改共享文件偏移、不持文件锁，多个线程可并发点查同一 `TableReader`；仅 `entries`（`ensure_entries`/stats）仍由互斥锁保护。
  - `parse_header` 只解 footer、filter、index；`open_table_reader` 复制/接管内存字节，`open_table_reader_handle(file, path)` 让文件表与内存表共用同一解析路径；`reopen(&self)` 对内存表复制字节重开；对文件表先按路径重开，失败时在 `#[cfg(target_os = "linux")]` 下取锁内 raw fd（释放锁后）`File::open("/proc/self/fd/{fd}")`，再走 `open_table_reader_handle(handle, None)`，不把临时 procfd 存成 path；其余平台返回 `Err(Error::NotFound)`。
  - `decode_data_block(block_idx)` 先验证块号，再查 `DecodedBlockCache`；未中才做范围检查、trailer CRC 校验、解压 `decode_block`，成功后将 `Arc<DecodedBlock>` 插入缓存再返回。Rust 没有两槽 scratch 环；缓存命中不重复 I/O/校验，坏块/错误永不入缓存。
  - `get_chain` 先在 Bloom 预检，再二分 index；块内对解码后的 `blk.keys` 二分找 `user_key`，处理 `SET/MERGE/DEL/SINGLE_DEL/DELETE_SIZED` 与未知 kind（降 seq 继续）；支持空 SET 值（`base=[]` 且 `has_base=true` 与“无 base”区分）；`get` 用默认 merger 结算，`is_shadowed` 是墓碑语义的对偶检查。
  - `ensure_entries` 在 `Mutex<EntriesState>` 内逐块解码，失败时 `rollback` 截断到进入前长度并清 `num_entries`；成功后缓存首尾用户键。`entries/stats/new_iterator` 都先 `ensure_entries`；`TableIterator` 是 eager 全量游标，`block_iterator()` 返回惰性 `BlockIterator`。
  - `BlockIterator` 字段 `reader: TableReader, block_idx, block: Option<Arc<DecodedBlock>>, pos, valid_flag`：`load_block` 一次只加载一块（可命中共享解码缓存）；`seek_ge`/`seek_lt` 用 index 二分后读块，再在块内用 `compare_encoded_strict` 做下界二分；`next`/`prev` 到块边界才加载相邻块；所有移动返回 `Result`，坏块通过 `Result` 上抛而不是 panic。
- `crates/furnacedb-kv/src/db.rs`：点查走 `get_cached_reader_locked`，它先查 `FileCache`（按 `file_num` FIFO，容量 0 规范化为 32）；未中则 `TableReader::open_file_cached(path, file_num, decoded_block_cache.clone())` 打开文件背衬 reader 放进池并返回 `Arc`（不再 `fs::read` 整表镜像）。迭代器路径 `open_file_table_for_iter_locked` 也调 `get_cached_reader_locked` 复用句柄池，`build_lazy_iter_locked` 构造 `LazyIterator` 并只加入与 bounds/prefix 相交且通过属性过滤的表。`evict_caches_locked(file_num)` 同时移除池项并 `decoded_block_cache.invalidate_file(file_num)`；`gc_blobs_locked`/`checkpoint_locked`/`check_levels_locked`/`sstables_locked` 复用池，`DB::check_levels` 调 `read_all_entries`（内部 `ensure_entries`）。`DB::open` 非只读时还会清理编号 `>= manifest next_file` 的孤儿暂存 SST 与 `MANIFEST.tmp`。
- `crates/furnacedb-kv/src/lazy_iter.rs` 与 `merge_iter.rs`：`MergeSource::{Owned,Table}`；`OwnedCursor` 与 `TableCursor` 都提供 `seek_to_first/last/ge/lt/next/prev/try_clone`；`TableCursor::try_clone` 调 `reader.reopen()` 并重新 `seek_ge` 到当前位置；`MergeIter` 选最小内部键并推进该源；`LazyIterator` 字段含 `snapshot/merger/resolver/lower/upper/prefix/prefix_hi/cur_key/cur_value/err: Option<Error>`，内部 I/O 或坏块错误写入 `err` 并经 `DbIterator::err()` 暴露（不 panic），`clone_iter()` 做独立游标克隆。`DB::new_external_iter` 则把外部 SST 读成 eager `BorrowedEntry` 并解析 blob。
- 错误/所有权：`open`/`get`/`get_chain`/`ensure_entries`/`BlockIterator` 移动与迭代器移动都返回 `Result<T>`；`TableReader` 用 `Arc` 共享，文件句柄是标准库 `File`（RAII 关闭；位置读无锁并发），解码缓存条目是 `Arc<DecodedBlock>`（`DecodedBlockCache` 用内部锁只保护哈希表/队列，I/O 与解码在锁外），内存表拥有 `Vec<u8>`，没有手工 `free` 与裸指针。

## 5 在本仓库的演进

- 历史 Zig 阶段：`68f5aed` SSTable 首版是 eager 全量解码；`870ba01` 加表内统计缓存、`fileRelevantForIter` 剪枝与 blob 镜像缓存；`f74f507` 做溢出安全解析、`rangeIn` 与 1 GiB 上限；`104d6f2` 修失败路径泄漏；`c64527f` 大改读路径：只解 footer/filter/index、点查按块解码（配两槽 `scratch` 环与 `ensureEntries` 快速路径）、用 9 快照×12 探针的 eager oracle 做对等测试；`c5cc59a` 补设计手记；`9130462` 收紧剪枝边界；原 Zig PR #1 引入懒合并迭代器与流式压缩方向，Rust 版在 `fbaf754` 落地并由 `c2c5a15` 补齐安全 reopen 与端到端 parity。
- Rust 完整移植 `fbaf754`：实现元数据懒开、`BlockIterator` 单块游标、`MergeIter`/`LazyIterator` 与 eager `TableIterator` 双后端；`TableReader` 改为 `Arc` 共享，文件背衬初版用 `File + Mutex` 锁内 `seek + read_exact`；没有移植两槽 scratch 环（最初块解码结果即用即弃，`BlockCache` 缓存原始 SST/blob 镜像），并把打开/读取所有边界错误统一成 typed `Result`。
- 后续读优化 `94fed00`：文件字段改为 `file: Option<File>`，去掉文件互斥锁与共享 `seek` 光标，Unix/Windows 用 `read_at`/`seek_read`、其他平台回退克隆 seek；新增并发回归 `file_reader_concurrent_positional_reads_are_independent`（4 线程并发点查 + `BlockIterator` 扫描）保证并发正确性。`testdata/zigdb` 与 `testdata/zigvec/sst_*` 用于互操作/字节兼容测试。
- 缓存与池化优化 `c2eccf0`：新增按 `(file_num, block_index)` 共享的有界 `DecodedBlockCache`，`TableReaderInner` 携带 `Option<(DecodedBlockCache, u64)>`，`BlockIterator` 改持 `Arc<DecodedBlock>`；`get_cached_reader_locked` 改开文件背衬 reader，懒迭代器复用 `FileCache`；`BlockCache` 缩回 Blob 镜像专用；新增共享/预算/失效与 4 线程并发解码缓存回归。打开时清理崩溃孤儿的暂存 SST 与 `MANIFEST.tmp`。
- 后续修复 `c2c5a15`：新增 `table_reader_reopen_survives_unlink_on_linux` 与 `lazy_iterator_forward_backward_seek_clone_parity` 端到端测试；修复 `/proc/self/fd` 回退与二次 `reopen` 不记录临时 procfd 路径的细节，确保压缩删掉旧表后克隆快照迭代器仍能读。`6a0ad94`/`807fb27` 是分支上的 Raft 与 crash-loop 测试硬化，不改变 `TableReader` 语义。

## 6 动手玩

1. 构建器/读取器/块游标单测：

```sh
cargo test -p furnacedb-kv --lib sstable_builder_reader_all_codecs
cargo test -p furnacedb-kv --lib sstable_block_iterator_memory_and_file
cargo test -p furnacedb-kv --lib table_reader_reopen_survives_unlink_on_linux
cargo test -p furnacedb-kv --lib decoded_block_cache_shared_bounded_and_invalidated
cargo test -p furnacedb-kv --lib decoded_block_cache_concurrent_readers_are_consistent
cargo test -p furnacedb-kv --lib iter_reuses_reader_pool_and_shared_block_cache
```

2. 懒迭代器与损坏块：

```sh
cargo test -p furnacedb-kv --lib lazy_iterator_forward_backward_seek_clone_parity
cargo test -p furnacedb-kv --lib lazy_iter_surfaces_data_block_corruption_via_err
cargo test -p furnacedb-kv --lib sstable_hostile_inputs_never_panic
```

3. CLI 粗看读路径（bench 会大量点查，verify 强制全量解码校验）：

```sh
cargo build --release --workspace
./target/release/furnacedb bench /tmp/b1 1000
./target/release/furnacedb verify /tmp/b1
```

4. 小 Rust 实验（观察 `entries_loaded` 之前不会全量解码）：

```rust
use furnacedb_kv::{encode_key, open_table_reader, Kind, TableBuilder};

fn main() -> furnacedb_kv::Result<()> {
    let mut tb = TableBuilder::new(64);
    for i in 0..8u64 {
        let k = format!("user-{i:04}");
        tb.add(&encode_key(k.as_bytes(), i + 1, Kind::SET), b"payload")?;
    }
    let image = tb.finish()?;
    let reader = open_table_reader(&image)?;
    assert!(!reader.entries_loaded());          // open 只解了 footer/index/filter
    assert_eq!(reader.get(b"user-0003", u64::MAX)?, b"payload");
    assert!(!reader.entries_loaded());          // 点查仍不需要全量解码
    let mut bi = reader.block_iterator();
    bi.seek_ge(&encode_key(b"user-0004", u64::MAX, Kind::SET))?;
    assert!(bi.valid());
    let _ = reader.entries()?;                  // 只有这里才强制全量解码
    assert!(reader.entries_loaded());
    Ok(())
}
```

## 7 自测 3 问

1. **问：Rust 版为什么不是“两槽 scratch 环”？现在怎么避免重复解码？**
   <details><summary>答案</summary>没有写死两个 scratch 槽，而是用共享有界 `DecodedBlockCache` 按 `(file_num, block_index)` 缓存任意数量（受字节预算限制）的已验证 `Arc<DecodedBlock>`；游标 `BlockIterator` 仍只持当前块引用，不阻止其他热块留在共享缓存。命中时省去位置读、CRC 校验、解压与前缀解码；未中才现场解码并尝试插入。正确性仍由 index 定位、块内二分、`Chain` 累积与 `Result` 错误处理保证，缓存条目只可能来自成功解码的不可变块。</details>

2. **问：`ensure_entries` 什么时候用？它失败会怎样？**
   <details><summary>答案</summary>全表扫描/统计/`check_levels`/`ingest`/外部 eager 迭代等需要所有条目的路径才调用；单点查和 `BlockIterator` 不调用。它逐块解码，任一块失败就把 `all_entries` 截断回进入前长度、清 `num_entries` 并返回错误，不会留下“半张全量表”被误当成完整表。</details>

3. **问：懒打开是否会绕过 CRC 校验或读到旧数据？**
   <details><summary>答案</summary>不会绕过校验。footer/index/filter 在 `open`/`parse_header` 就已用 `verify_block` 校验并解压；数据块在访问时同样先 `verify_block`（CRC 覆盖压缩载荷+ctype）再 `decode_block`，坏块返回 `Error::Corruption`。迭代器的读取错误延迟记录到 `err()` 并在移动/读取时暴露；快照在构造时固定 `snapshot`，所以不会看到之后写入。</details>

## 8 误区与扩展

- **误解“懒打开 = 不校验”。** 纠正：校验前置且按需发生，只是推迟数据块解码；`parse_header` 校验 magic、handle 范围、filter/index 块 CRC，`decode_data_block` 每次访问都校验块 trailer。
- **误解“Rust 版仍有原 Zig 的两槽 scratch 环”。** 纠正：源码里没有 `scratch` 字段；复用发生在 `DecodedBlockCache` 按 `(file_num, block_index)` 缓存已验证解码块、`FileCache` 池化 reader，以及 `BlockCache` 缓存 Blob 原始镜像的层面。不要把历史文档的优化描述当成当前实现。
- **误解“`BlockCache` 缓存的是解码后的数据块”。** 纠正：`BlockCache` 现在只给小型 Blob 整镜像用（文件不超过 `block_cache_capacity`）；SST 解码块由 `DecodedBlockCache` 缓存，`BlockCache` 整表镜像方案已经移除（`c2eccf0`）；大 blob 文件由 `read_blob_record_from_path` 按 offset 流式解析（`47354dd`）。`EntriesState` 仍只保存 eager 全量解码结果。
- **误解“扫描也应该逐块懒解码到永远”。** 纠正：顺序大扫描用 `BlockIterator` 一次只解一块可控制内存；但需要全量条目或反复统计时 `ensure_entries` 一次解完更摊薄开销。选哪条路取决于访问模式。

延伸阅读：[SSTable 压缩饼干](../docs/04-SSTable-压缩饼干.md)、[SSTable 结构](../.data-structures/sstable.md)、[块缓存](../.data-structures/block-cache.md)、[归并迭代器](../.data-structures/merging-iterator.md)、[按需读设计手记](../.commit/c64527f-ondemand-block-reads.md)、[PR #1 Rust 补齐](../.commit/c2c5a15-pr1-rust-parity.md)、[前缀编码](prefix-coding.md)、[块压缩](compression.md)。
