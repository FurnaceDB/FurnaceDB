# 同一个聚合别算两遍：`collect_aggs` 表达式去重

> 提交：`886955b` —— `crates/furnacedb-sql/src/select.rs` 的 `collect_aggs`
> 在收集 `Expr::Agg` 时用 `expr_eql` 去重；新增
> `sql_duplicate_aggregate_expressions_share_state` 测试。

## 为什么做

`aggregate` 的流程是：

1. 遍历 SELECT 表达式与 HAVING 收集 `agg_items: Vec<Expr>`；
2. 对每个组 `groups[gi]`，按 `agg_items` 的每个位置创建 `AggState`；
3. 对每个 agg 表达式执行 `accum_agg`，遍历该组所有 `members` 重新 eval 参数并累加。

原 `collect_aggs` 对每个出现的 `Expr::Agg` 都 `out.push(e.clone())`。如果查询里
重复写相同聚合（例如 `SELECT SUM(v), SUM(v)`，或在 SELECT 与 HAVING/ORDER 别名中
重复出现 `COUNT(*)`），同一组内成员会被重复扫描多遍，状态也重复保存。

## 方案

- **收集时用已有 `expr_eql` 去重（采用）**：`Expr::Agg(_) => if !out.iter().any(|seen| expr_eql(seen, e)) { out.push(e.clone()) }`。
  完全相同的聚合 AST（函数、是否 `*`、参数表达式相同）只保留一份 `AggState`；
  `eval_group_expr` 通过 `agg_items.iter().position(|it| expr_eql(it, e))` 找到同一
  状态，输出/HAVING 结果不变。
- **在 `eval_group_expr` 缓存结果（弃）**：每次求值仍需遍历/计算，`agg_items` 仍
  会多份状态；去重收集更简单且无额外运行时缓存状态。
- **把 `accum_agg` 改为流式分组累加（不在本提交）**：会改变错误求值顺序（当前先
  收组、再按组 eval 聚合参数），影响 `NotGrouped`/类型错误等语义；本次只做等价去重。

## 测试与边界

- `sql_duplicate_aggregate_expressions_share_state`：
  `SELECT SUM(v), SUM(v), COUNT(*), COUNT(*), SUM(v) + 1 FROM t` 返回 `6|6|3|3|7`；
  `SELECT v, SUM(v), SUM(v) FROM t GROUP BY v ORDER BY v` 输出与单聚合一致。
- 去重只针对完全相同 `Expr::Agg`；形如 `SUM(v)` 与 `SUM(v + 0)` 仍各自独立状态
  （语义不同表达式）；`COUNT(*)` 与 `COUNT(v)` 不合并。
- 不改变 `GROUP BY`/`HAVING` 校验、空表单行、`OutType` 推断或错误顺序。

## 诚实声明

- 这是纯 CPU 去重优化，不改变聚合算法复杂度上界（仍按组×成员求值一次，仅去掉
  重复 agg 的重复扫描）。不包含哈希连接、批量回表、行复制优化、向量/KV/Blob 等
  改动；文档只更新 `sql.md` 聚合段与演进行，全局测试计数保持主线基线。

## 验证

- `cargo test -p furnacedb-sql --offline`：77 passed / 0 failed。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
