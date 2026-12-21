# 给 SST 的“已验证解码页”一个有界共享活页夹：DecodedBlockCache

> 提交：`5496bbf` —— `crates/furnacedb-kv/src/table_reader.rs` 新增
> `DecodedBlockCache`、`TableReaderInner.decoded_cache: Option<(DecodedBlockCache, u64)>`、
> `TableReader::open_file_cached`、`decode_data_block` 缓存查询与
> `BlockIterator.block: Option<Arc<DecodedBlock>>`；`crates/furnacedb-kv/src/db.rs`
> 新增 `DbInner.decoded_block_cache`，`get_cached_reader_locked` 改开文件背衬 cached
> reader，`evict_caches_locked`/`free_resources_locked`/`get_metrics_locked` 接线；
> 新增 2 个 `table_reader` 测试 + 1 个 DB 测试。

## 为什么做

`TableReader` 是 immutable SST 的只读视图，但 Rust 移植版（到 `94fed00` 为止）：

1. **DB 点查先读整张 SST 进内存**：`get_cached_reader_locked` 用 `fs::read` 读完整
   文件 → 塞进 `BlockCache`（键 `sst-{n}`）→ `TableReader::open(data)` 建内存 reader。
   查一个块也要整表内存；`block_cache_capacity` 预算被整表镜像吃掉。
2. **每次解码结果用完即弃**：`get_chain` / `BlockIterator` 每次 `decode_data_block`
   都重新位置读、CRC、解压、解前缀压缩；热点 key/重复扫描同块重复劳动。
3. `BlockCache` 是通用 `Vec<u8>` cache，缺少按 `(file_num, block_index)` 共享结构化
   `DecodedBlock` 的有界缓存与按表号失效能力。

## 方案选择

- **继续整表镜像缓存（弃）**：大表点查内存/读放大明显，且仍不缓存解码块。
- **每个 TableReader 自带小块缓存（弃）**：reader 重开或池中多个 reader 不共享；
  `FileCache` 驱逐重开即失效，命中率低。
- **共享有界 `DecodedBlockCache`（采用）**：`Arc<DecodedBlock>` 让命中只克隆指针；
  键 `(file_num, block_index)` 与不可变 SST 一一对应；容量按估算字节封顶；
  `invalidate_file(file_num)` 整表失效；`TableReader` 克隆/`reopen` 共享同一句柄。
- **缓存锁内 I/O/解码（弃）**：会把不同块读串行化，重演旧 `Mutex<File>` 问题；
  锁只保护哈希表/队列，锁外做位置读+校验+解码，未中后短暂加锁插入。
- **0 容量沿用 BlockCache“保底一条”（弃）**：`DecodedBlockCache::new(0)` 直接
  关闭 lookup/insert 且不记 hit/miss，语义清晰。
- **DB 点查保持内存背衬（弃）**：改为 `open_file_cached` 直接文件背衬 + 位置读 +
  共享解码缓存，避免整表镜像副本。

## 关键机制

- **`DecodedBlockCache`**：`Arc<Mutex<Inner>>`；`Inner` 持有 `capacity_bytes/used_bytes`、
  `map: HashMap<(u64, usize), CachedDecodedBlock>`、`order: VecDeque<(key, generation)>`、
  `hits/misses`。`decoded_block_size` 按 keys/values 字节 + 每项 24B + 32B 容器
  粗估；单块超过预算仍解码返回但不入缓存；插入时从队头弹出、generation 匹配才
  真正扣减 `used_bytes`；同键不覆盖；`invalidate_file` 移除该文件所有块；`clear`
  清空条目并保留累计计数。
- **`TableReader`**：`TableReaderInner.decoded_cache` 可选保存 `(cache, file_num)`；
  `open_file_cached` 供 DB 构造；`reopen` 路径或 Linux `/proc/self/fd` 回退都保留缓存；
  `decode_data_block` 先验证块号再查缓存，未中才调用 `decode_data_block_uncached`
  并插入 `Arc`；`BlockIterator.block` 改 `Option<Arc<DecodedBlock>>`；
  `ensure_entries` 逐块走同一路径再克隆进 `EntriesState`。
- **DB 接线**：`get_cached_reader_locked` 命中 `FileCache` 返回共享 `Arc`；未中则
  `TableReader::open_file_cached(&sst_path, file_num, cache.clone())` 入池；
  `evict_caches_locked` 同步 `decoded_block_cache.invalidate_file`；
  `free_resources_locked` 调 `clear`；`get_metrics_locked` 把解码缓存 hit/miss 加到
  `Metrics::block_cache_hits/misses`。`BlockCache` 不再存 `sst-{n}`，只服务 Blob。
- **测试**：`decoded_block_cache_shared_bounded_and_invalidated`（0 容量、跨 reader
  共享命中、失效保留统计、预算封顶）、`decoded_block_cache_concurrent_readers_are_consistent`
  （4 线程共享 cached reader 并发点查/版本链/缺失 key）、
  `db_decoded_block_cache_hits_across_file_cache_eviction`（`file_cache_capacity=1`
  交替点查两表，解码缓存仍有 hit/miss）。

## 诚实声明

- `block_cache_capacity` 同时分别作为解码块缓存与 Blob `BlockCache` 的上限；两者
  同时活跃时总内存上限约两份预算之和（各自有界），未合并为统一预算。
- 缓存按 FIFO 队列淘汰而非 LRU/热点权重；同块并发未中可能被解码两次再首次插入。
- 本提交只做解码块缓存与点查 reader 文件背衬化；懒迭代器仍直接
  `TableReader::open_file`（reader 池化另拆 PR），Blob 读取策略与孤儿清理未动。
- 无文件/键值格式变化、无 `unsafe`、无新依赖。

## 验证

- 目标测试：`cargo test -p furnacedb-kv --lib decoded_block_cache`（3/3）与
  `db_decoded_block_cache`（1/1）通过；全工作区 debug：442 passed、0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features`
  通过。
