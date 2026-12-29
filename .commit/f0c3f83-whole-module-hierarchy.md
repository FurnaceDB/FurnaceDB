# 全仓模块与测试层级补齐：门面稳定、实现分题、测试外置

> 提交：`f0c3f83` —— 在 #40 完成锁/事务层级后，继续把 KV、SQL、Vec、CLI 中剩余的大模块按“公开门面 + 单一职责子模块 + 独立测试文件”收口。行为不变，工作区测试保持 **530 passed**。

## 做了什么

### 测试外置（KV + CLI，共 30 个文件）
- 将 KV 中仍内联的 `#[cfg(test)] mod tests { ... }` 拆到 `<module>/tests.rs`（batch、blob、blockprop、compaction、comparer、compression、db/read、events、filecache、filenames、keys、keyspan、kvstore、lz4、manifest、memtable、merge_iter、merger、options、rbtree、skiplist、snappy、sstable、vfs、wal、zstd），生产文件只留模块声明。
- CLI 的 `command`、`format`、`commands/sql`、`commands/bench/go_rand` 同样外置测试到同名目录 `tests.rs`。
- `compaction.rs` 原有 `tests` 与 `chunk_bounds_tests` 两个测试模块合并进同一 `tests.rs`，清理重复 import。

### KV 实现层拆分（门面路径不变）
- `manifest.rs`：`types.rs` 承载 `FormatMajorVersion`/`FileMeta`/`overlaps_user`；门面保留 `Version` 与编解码/持久化并重导出。
- `merge_iter.rs`：`sources.rs` 承载 `OwnedCursor`/`TableCursor`/`MergeSource`，新增 `MergeSource::owned/table` 构造封装，门面只保留 `MergeIter` 堆调度。
- `batch.rs`：`codec.rs` 承载 `encoded_len/encode/decode`、`decode_batch` 与旧格式容忍逻辑，门面保留操作类型和缓冲 API。
- `sstable.rs`：`block.rs` 承载 `BlockHandle`/`decode_block_handle`/`verify_block`/`DecodedBlock`/`decode_block` 与压缩 trailer 写入，门面保留常量和 `TableBuilder`。
- `table_reader.rs`：`reader.rs` 承载 `impl TableReader` 的重开/解码/点查/统计/游标入口，门面保留类型、打开函数和子模块重导出；`decode_data_block` 仅对子模块开放。
- `lazy_iter.rs`：`sources.rs` 放构造/源/访问/克隆，`scan.rs` 放边界、分组解析、前后向扫描；门面只留结构体与模块装配。
- `options.rs`：`snapshot.rs` 放 RAII `Snapshot`，`stats.rs` 放只读管理统计 DTO，门面保留 `Options` 与校验。

### SQL 实现层拆分（公开 re-export 不变）
- `parse.rs` 拆出 `parse/ast.rs`；`parse/parser.rs` 拆出 `parse/parser/{ddl,dml,expr,select}.rs`（加原有 `lock.rs`），`parser.rs` 只保留游标/深度控制/语句分发。
- `value.rs` 拆为 `value/{model,schema,codec,keys}.rs`；`eval.rs` 拆为 `eval/{expr,values,funcs}.rs`；`select/project.rs` 的 star 展开/别名替换/排序/Top-K 纯函数迁入 `select/project/helpers.rs`。
- 公共函数继续经各自门面 `pub use`，`read_uvarint`/`render_literal` 等 crate 内部入口保持原路径。

### Vec 实现层拆分（公开 re-export 不变）
- `codec.rs` → `codec/{vector,metric,quant,sq8}.rs`（字节校验/距离内核、Metric、Quant、SQ8）。
- `index.rs` → `index/{keys,centroids,train}.rs`（键转义/前缀键、质心镜像编解码、距离/分配/k-means++ 训练与 SplitMix64）。

## 验证

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**530 passed / 0 failed**（debug）
- `cargo test --workspace --release --quiet`：**530 passed / 0 failed**
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`

## 诚实声明

- 纯层级/可读性重构，未改编码格式、锁语义、事务语义或公开 API；测试数量不变（仅移动/重命名模块位置）。
- 仍保留体积较大的领域实现模块（如 `raft/persist.rs`、`raft/cluster.rs`、`kv/db/compact.rs`、`kv/db/maintenance.rs`、`sql/select/aggregate.rs`）及大型域测试文件（`kv/db/tests.rs`、`raft/node/tests.rs`、`sql/tests/exec.rs`）；它们职责已明确且测试独立，后续可在不改变行为的前提下继续按算法阶段细分。
