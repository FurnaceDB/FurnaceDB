# 让懒迭代器借书也刷卡：复用 FileCache reader 池

> 提交：`cc54682` —— `crates/furnacedb-kv/src/db.rs`：
> `open_file_table_for_iter_locked` 从 `&self` 直接 `TableReader::open_file`
> 改为 `&mut self` 调 `get_cached_reader_locked(...).as_ref().clone()`；新增
> `iter_reuses_reader_pool` 测试。

## 为什么做

`DB::new_iter` / `build_lazy_iter_locked` 每构造一次懒迭代器，都要对每张相关的
SST 调 `open_file_table_for_iter_locked`。原实现无视已有的 `FileCache`，直接
`TableReader::open_file(&sst_path)`：

- 每次新开一个文件描述符（迭代器销毁前一直持有）；
- 每次重新解析 footer/filter/index 并分配新的 `TableReader`；
- 反复 `new_iter`（如 SQL 多次 `s_scan`）时，同一张表的打开/解析成本重复支付。

## 方案

- **在 `open_file_table_for_iter_locked` 复用池（采用）**：改为 `&mut self`，
  调 `get_cached_reader_locked(file_num)` 并克隆 `TableReader`。`TableReader` 内部
  是 `Arc<TableReaderInner>`，克隆廉价且共享同一打开句柄；迭代器持有克隆，即使
  `FileCache` 之后 FIFO 驱逐了池条目，已打开的迭代器仍有效（`Arc` 保活句柄）。
- **为迭代器单独造新缓存（弃）**：两套缓存容量/失效难协调；点查与迭代器共享同一
  file_num → reader 映射更简单，也让 SQL 索引/向量扫描复用热表。
- **让迭代器直接持 `Arc<TableReader>` 存入 LazyIterator（弃）**：`MergeIter` 的
  `add_table_reader` 接受 `Into<TableReader>`，现有 `From<Arc<TableReader>>` 已能把
  `Arc` 解引用成廉价 `TableReader` 克隆；不改下层类型即可复用。

## 关键机制

- `get_cached_reader_locked` 命中时记 `file_cache_hits += 1` 并返回 `Arc<TableReader>`；
  未中记 `file_cache_misses += 1`，按当前主线方式加载/打开 reader 后插入池。
- `build_lazy_iter_locked` 的 `file_relevant_for_iter` / 属性过滤 / `prop_filter`
  顺序保持不变，只把 reader 来源从 direct open 改为池。
- `iter_reuses_reader_pool`：`file_cache_capacity = 2`、`l0_compaction_threshold=100`，
  写入 `a/b` 并 flush；连续构造两次 `new_iter` 全量扫描，比较 `get_metrics().file_cache_hits`，
  断言第二次迭代器复用 reader 且扫描结果仍为 `a=va, b=vb`。

## 诚实声明

- 本 PR 仅处理懒迭代器 reader 池化；解码块缓存、Blob 流式读取、孤儿清理、SQL/向量
  优化和 Raft 测试修复均未包含，分别在独立 PR 中提交。
- 若池里已有其他 reader 但容量小，插入新表会按原 `FileCache` FIFO 逐出旧项；
  已交给迭代器的 `TableReader` 克隆由 `Arc` 保活，不会被关闭或悬垂。
- 文档说明按本功能点拆分：只更新 `FileCache` 与懒迭代器/合并迭代器相关段落，未
  改解码块/Blob 描述；全局测试计数保持主线基线以避免多个 PR 冲突。

## 验证

- `cargo test -p furnacedb-kv --lib iter_reuses_reader_pool`：1/1 通过。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
