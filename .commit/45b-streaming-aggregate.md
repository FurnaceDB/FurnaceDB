# 流式聚合：分组状态不再背着整表行索引

> 对应 issue：#45（PR-45B）· 依赖 PR-45A；完成后关闭 #45。

## 为什么做

PR-45A 的非聚合查询已走 pull 管线，但聚合仍回退 legacy：`select/aggregate.rs` 的 `Group` 保存
`members: Vec<usize>`，先持有整张输入的 `Scope` 数组再按组二次遍历，内存 O(rows + groups)，
也无法在 #46 中按算子状态计内存。PR-45B 用增量状态算子替换这条路径。

## 关键设计

1. **共享校验/输出，不复制语义**：从 `aggregate.rs` 抽出 `build_aggregate_plan`（收集 SELECT
   与 HAVING 中的聚合、校验 GROUP BY 序号/嵌套/未分组列、保持原校验顺序）与 `emit_group_rows`
   （按组插入顺序生成 WorkRow、求值 HAVING）；legacy `aggregate` 与流水线算子共用它们，避免
   两套 GROUP BY 规则漂移。
2. **逐行累加状态**：`AggregateOperator` 消费输入批次的每条 `WorkRow`：求值分组键（保持
   `Value::hash_into` 编码与 `Vec<Group>` 插入顺序），新建组时仅创建 `AggState` 向量；随后
   逐聚合调用 `accumulate_row_agg`（COUNT(*) 计行、COUNT(col) 跳 NULL、SUM/AVG 保持 f64 累加
   顺序、MIN/MAX 用 `compare_values`）。不保存成员行下标，不持有输入 `Scope`。
3. **空输入语义**：无 GROUP BY 且有聚合时补一个空组（COUNT=0、SUM/AVG/MIN/MAX=NULL）；
   有 GROUP BY 时无行即无组；与 legacy 及 SQL 语义一致。
4. **算子顺序**：Source → Join → Filter → [Aggregate | Project] → Distinct → Order → Limit →
   Sink；聚合输出后再做 DISTINCT/ORDER/LIMIT，与旧 `project`/`finish` 顺序一致。聚合为阻塞
   算子（首次 `next_batch` 消费完输入，再按批吐出结果），`early_stop` 对聚合保持关闭。
5. **错误语义**：聚合规划校验失败回退 legacy（保留“先读行还是先报校验错误”的旧时序）；运行期
   类型错误/除零在流式累加中立即返回，且 `LIMIT 1` 不会掩盖（测试覆盖）。

## 验证

- 新增 `tests/pipeline.rs` 聚合用例：各聚合函数/空表无分组/分组空输入/HAVING/别名/序号
  GROUP BY/ORDER BY 聚合/LIMIT+OFFSET/DISTINCT，并在 batch=1/2/3/7/1024 下逐字对拍；
  错误用例（SUM(TEXT)、未分组列、BadGroupBy、NestedAggregate）不被 LIMIT 隐藏。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、`cargo test --workspace`
  通过；非锁 SELECT 全部走流水线，锁查询保留 legacy 加锁路径。
