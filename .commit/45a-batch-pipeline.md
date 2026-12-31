# 有界批处理管线：从全量 Vec<Scope> 到 pull 算子链

> 对应 issue：#45（PR-45A）· 依赖 #44；聚合流式化在 PR-45B。

## 为什么做

`exec_select` 之前把每个 FROM/JOIN 的所有行都 push 进 `Vec<Scope>`，`build_rows` 再多表笛卡尔积，
`project`/`finish` 再整体物化排序；任何 JOIN/过滤/限量前都要先把整张表读进内存。PR-44 的
`TableRowStream` 已经能按范围惰性读单表，这一步把它接到统一的批处理算子链。

## 关键设计

1. **`WorkRow` 作为统一流元素**：`exec/batch.rs:RowBatch` 持有有界 `Vec<WorkRow>` 与逻辑字节估算；
   `BatchBuilder` 按 `BatchConfig`（默认 1024 行 / 1 MiB 估算，可注入测试值）切批。`WorkRow`
   复用原有投影中间结构（scope/vals/order），让源、过滤、投影、去重、排序、限量共享同一数据表示。
2. **pull 算子链**：`Operator::next_batch(&mut ExecCtx)`，`ExecCtx` 只持 `&mut SQL` 与批配置，
   避免算子持有自引用借用；所有错误立即上抛，非空批次用 `Some`，EOF 用 `None`。
   - `TableStreamSource` 包装 `TableRowStream`（PK 点/范围、索引范围、顺序；等值索引 `IndexUse`
     在流水线内转成 bounded `IndexRanges`，向量/视图走有界 `VecSource`）。
   - `Filter`/`Project`/`Distinct` 流式逐批；`Order` 阻塞消费后稳定排序（与 `finish` 的
     `order_compare` 相同）；`Limit` 处理 OFFSET/LIMIT，可选安全早停，否则排空上游保留错误可见性。
   - `NestedLoopJoin` 物化右侧、左流式，保持旧 `bind_table`/`build_rows` 的左外右内行序与重复度；
     多 FROM 以左深交叉积组合。
3. **元数据与收口共享旧逻辑**：`select/project.rs` 抽出 `ProjectionPlan`、逐行 `eval_project_vals`
   与最终 `build_result_rows`，流水线和 legacy 共用别名替换/星号展开/ORDER 键解析/列类型推断；
   非聚合查询走流水线，锁查询保持 legacy（避免改变加锁集合与 LIMIT 语义），聚合查询在 45A 暂
   回退 legacy。
4. **安全回退**：锁子句、负 LIMIT/OFFSET、潜在报错的等值索引空 seek（旧 `scan_table` 的回退
   语义）、投影/排序元数据错误等情况返回 `Ok(None)` 交给 legacy，保证错误时序与 residual
   error 测试不回归。流水线内 `LimitOperator` 的 `early_stop` 只在单表无 join、无 ORDER BY、
   投影与 WHERE 都通过 `expr_may_error/scalar_may_error` 时开启。

## 抓到的 bug

- **批边界丢行**：Filter/Project/Distinct/Limit 最初在输出批填满时 `return` 出 `for row in
  batch.into_rows()`，直接丢掉当前输入批的剩余行；batch=3 的矩阵测试立刻暴露（LIMIT 查询
  丢失 delta 行）。修复为每个流式算子持有 `pending: VecDeque<WorkRow>`，输出批填满时保留未
  消费输入行，下一次 `next_batch` 继续处理。批量不变性测试（1/2/3/7/32 行）成为回归护栏。
- **内存回收与顺序**：`WorkRow` 从源到 sink 只 move 不 clone；ORDER BY 稳定排序保留旧 tie
  顺序；多 FROM/join 用左深嵌套循环保持与旧实现一致的输出顺序。

## 验证

- 新增 `tests/pipeline.rs`：批大小矩阵对拍（WHERE/DISTINCT/多列 ORDER BY/LIMIT+OFFSET/别名
  表达式/JOIN/多 FROM/视图/星号展开/空 FROM）；DISTINCT+LIMIT 下危险表达式仍报错的语义测试。
- `cargo fmt/check/clippy/test -p furnacedb-sql` 通过；流水线对非聚合非锁查询生效，聚合/锁
  回退 legacy。PR-45B 将接入聚合算子并做全量矩阵。
