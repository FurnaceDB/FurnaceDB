# Hash Equi-Join 算子：粗筛桶 + 原始 ON 复评

> 对应 issue：#47（PR-47B）· 依赖 PR-47A 的 JoinPlan/桶键。

## 关键设计

- `HashJoinOperator`（`select/pipeline/hash_join.rs`）：
  - 首次 `next_batch` 阻塞构建右侧：`eval_join_key` 计算桶键，NULL 行跳过；行与桶内索引按
    右侧输入顺序保存；估算内存通过 `ctx.report_memory` 上报（`max_memory_bytes` 可中断）。
  - Probe 左侧流式拉取；命中桶后按桶内右侧输入顺序生成 `merge_scopes` 候选，用完整
    `plan.residual_on` 调 `eval_where` 复评（过滤 f64 桶键假阳性并保留全部 SQL 语义）。
  - 输出保持旧嵌套循环的左外右内顺序；`current_left/current_key/match_pos` 与 `left_pending`
    状态在输出批填满时完整保留，不会丢行。
  - 每次 `next_batch`/构建循环调用 `ExecCtx::checkpoint()`，取消/超时/内存限额生效；
    `ProfiledOperator` 包装为 `Hash Join <alias>` 节点。
- Pipeline 接线：每张表按序维护左侧 `(alias, schema)` 列表（支持多级 JOIN），对每个 join 调用
  `plan_join`；`HashEqui` 用 `HashJoinOperator`，其他场景（非等值、表达式 key、未限定列、
  可能报错的 ON）回退 `NestedLoopJoinOperator`。
- EXPLAIN 标签增强留给 #50；当前通过 `last_profile` 的 Join 节点名区分 Hash/Nested Loop。

## 验证

- 新增 `tests/hash_join.rs`：Hash 与表达式强行回退的 NestedLoop 结果/行序对拍；多键/NULL/
  重复键/三表 JOIN；`INTEGER = REAL`、±0.0、近 2^53 相邻整数同桶假阳性经 residual 排除；
  含 `1/0` 的 ON 回退并报错；内存限额触发 `ResourceExhausted(MemoryBytes)`；batch=1/2/3/7/1024
  下结果完全一致；profile 节点名确认使用 Hash/Nested Loop。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、`cargo test --workspace`
  通过；不触碰存储格式。
