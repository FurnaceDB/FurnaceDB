# SQL 跳过索引规划接入与版本验证（49C）

> 对应 issue：#49（PR-49C，`Closes #49`）· 依赖 49A KV block filter、49B SQL colstats。

## 内容

- `select/plan/prune.rs`：
  - `BlockPruneStats`：每查询独立 `AtomicU64` 计数（不依赖全局 metrics），
    记录 `blocks_checked` 与 `blocks_pruned`；
  - `SQL::plan_block_filter`：仅当 `skip_index_enabled` 为真且访问路径为顺序表扫描
    （`plan == None`）或 `ScanAccess::PkRanges` 时构建 `BlockFilterFn`；二级索引范围/等值、
    向量、主键点查与锁查询（`FOR UPDATE`/`FOR SHARE`）不挂块过滤；包装 raw filter 记录计数。
  - `RowVerifier`/`VerifyOutcome` 为裁剪后的候选行提供同快照主键回查上下文。
- 扫描执行接线：
  - `exec.rs::open_scan_iter` 增加 `block_filter` 参数：autocommit 首次带过滤扫描时用
    `DB::new_snapshot()` 固定 SELECT 级读快照并把 `snapshot: Some(seq)` 传给 KV 迭代器；
    事务路径调用 `Txn::scan_bounds_iter_with_filter`（`furnacedb-txn/src/read/scan.rs` 新增公开
    方法，仍固定 `begin_seq` 绝不把 mirror/overlay 交给块过滤）。
  - legacy 物化路径（`exec/table.rs::scan_table_with_plan`）、流式早停
    （`exec/scan.rs::TableRowStream` + `select/stream.rs`）、pull 流水线源
    （`select/pipeline/source.rs`/`filter.rs`）均透传可选 `BlockFilterFn`；无跳过索引/无适用
    谓词时 filter 为 `None`，不 pin 快照、不加载 sidecar 块属性。
  - `DROP INDEX`/`CREATE INDEX` 扫描、DML 扫描、DDL fence 等不挂过滤。
- 版本正确性（关键不变量）：
  - 块级列统计覆盖块内所有物理版本，但只保证“被跳过的块内没有匹配版本”；若较新块被跳过，
    其遮蔽的较旧版本/删除墓碑可能在 merge 后浮现（例如旧值匹配谓词、新值不匹配或已被删除）。
  - 修复：仅当本查询 `blocks_pruned > 0` 时，对通过 `WHERE` 的候选行按主键在同一查询快照
    回查当前可见行（autocommit: `db.get_at(key, query_snapshot_seq)`；事务:
    `Txn::get` 含 overlay）；删除/移键 -> 丢弃；有新值 -> 替换并重新求值 `WHERE`。未裁剪时
    直接走原快路径（零额外点查）。该逻辑位于 SQL 层，KV block filter 仍保持通用纯物理跳过。
  - 因为 `build_block_filter` 受 `expr_may_error` 守卫，回查/重算不会改变错误语义。
  - stale 跨会话定义在 `build_block_filter` 中按当前 schema 校验 `(column, ordinal, ctype)`，
    不匹配即忽略（重建表换列序不会误用统计）。
- 可观测性/诊断：
  - `QueryProfile` 新增 `blocks_checked`/`blocks_pruned`；pipeline 与 fallback profile 均填充。
  - `EXPLAIN` 在可挂跳过索引的计划后输出 `SkipIndex ON <alias>`；`EXPLAIN ANALYZE` 额外输出
    `SkipIndex: blocks_checked=... blocks_pruned=...`（无过滤时保持原输出不变）。
  - `SQL::set_skip_index_enabled(bool)` / `skip_index_enabled()` 支持测试/诊断强制关闭块过滤。
- 测试（`tests/skip_prune.rs` + 既有 colstats/prune 单测）：
  - 顺序/PK 范围扫描真实 `blocks_pruned > 0`，结果与关闭裁剪完全一致；LIMIT/流式、
    IN/BETWEEN/IS NULL/IS NOT NULL、Bloom 等值/IN；
  - 更新/删除/插入多版本跨 SST flush、`BEGIN` 旧快照、compaction 前后；确定性随机差分
    （含 NULL、错误谓词、类型不匹配、`1/0`、OR）结果/错误一致；
  - sidecar 缺失/损坏 fail-open（结果正确、`blocks_pruned == 0`、`blocks_checked > 0`）；
  - `FOR UPDATE` 不挂过滤；二级索引与主键点查 `blocks_checked == 0`；陈旧定义在重建表换列序后
    被忽略；EXPLAIN/ANALYZE/profile 计数断言。

## 验证

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
