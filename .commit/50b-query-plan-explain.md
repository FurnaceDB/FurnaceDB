# 共享查询计划与 EXPLAIN/ANALYZE 增强（50B）

> 对应 issue：#50（PR-50B，`Closes #50`）· 栈在 #50A 之上。

## 内容

- 共享规划与计划树：
  - `select/plan/query.rs`：`QueryPlan`/`PlanNode`/`ScanNode` 共享逻辑树；`render_expr` 稳定表达式渲染；
    `scan_access_line` 统一访问路径文本（PkRange/IndexRange 带谓词边界，Seq/PkPoint/Index Seek/Vector
    保持原格式）；简单单表 `Scan(+FilterProject)` 保留单行 compact 访问文本（减少既有计划破坏），
    含 Join/Aggregate/Sort/Distinct/Limit 的计划输出根在上的两空格缩进树。
  - `pipeline.rs`：把原内联规划抽为 `SQL::build_pipeline_plan(sel) -> Option<QueryExecutionPlan>`，
    同时产出执行所需 refs/join plans/projection/aggregate/order/limit/early_stop 与共享 `QueryPlan`；
    `try_exec_select_pipeline` 只消费该计划执行，并捕获到 `SQL.last_query_plan`。
    `BoundTableRef` 携带 `skip_line`（由 `select/plan/prune.rs::skip_index_plan_line` 生成，
    形如 `SkipIndex ix_v [v = 500]`，多索引逗号分隔）。
  - `QueryProfile` 沿用已有 `blocks_checked/blocks_pruned`；EXPLAIN 渲染消费该 profile。
- `select/explain.rs` 拆分门面 + `explain/{plan,profile}.rs`：
  - 非 ANALYZE：调用同一 `build_pipeline_plan` 生成计划但不执行任何数据读取；pipeline 不适用
    （锁查询、错误敏感索引回退、非法 limit 排序等）时走 legacy 兜底（复用同一 `scan_access_line`）。
  - ANALYZE：临时强制走 pipeline（避免简单 LIMIT 走无 profile 的 stream 快路径），只执行一次，
    捕获执行时同一计划后渲染；出错原样传播（不输出半截计划），无二次 plan/执行。
  - ANALYZE 附加输出：保留 `Execution: N rows in Xus` / `Vector: ...`；新增
    `Operator <name>: rows_out=... batches=... elapsed_us=... peak_memory_bytes=...`（确定性反向
    构造序 = 根到叶方向）与 `Scan: rows_read=... blocks_checked=... blocks_pruned=...`。
  - `EXPLAIN ANALYZE` 输出行仍受 `max_result_rows` 限制，执行受取消/超时/行数/内存限额保护。
- 既有测试更新（`tests/exec.rs` / `tests/scan.rs` / `tests/skip_prune.rs`）：
  - 向量 ORDER BY LIMIT 计划改为完整树（Limit/Sort/Project/Vector IVF 或 Seq Scan）；
  - PkRangeScan/IndexRangeScan 断言增加谓词边界；EXPLAIN ANALYZE 断言检查 Plan 前缀、
    Operator 行、Scan 摘要与 `last_profile()` 一致；
  - 旧简单计划的单行断言保留不变。
- 新增 `tests/explain.rs`：
  - Seq/PK Range/Index Seek/Index Range/Filter/Project/Sort/Limit/Aggregate/Distinct/
    Hash Join/Nested Loop Join/Cross Join 计划树快照；
  - 普通 EXPLAIN 不触发向量扫描（metrics 计数不变、fallback profile 无算子）；
  - EXPLAIN ANALYZE 只执行一次（`vec_index_scans` 增量恰为 1），计划前缀与 EXPLAIN 一致；
  - Operator 行数量/字段与 `last_profile()` 一致；错误传播且 profile 清空；`max_result_rows`
    限制与取消 token 生效。
- 文档：`docs/26` 更新 `select/plan/query.rs`、pipeline `build_pipeline_plan`、
  `select/explain/{plan,profile}.rs` 与计划输出契约。

## 验证

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
