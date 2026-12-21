# 行在管线里“搬”而不是“复印”：减少 SQL 整行深拷贝

> 提交：`2732bfb` —— `crates/furnacedb-sql/src/select.rs`：`exec_select` 把
> `build_rows` 的 `tables` 改为可变借用；`build_rows` 用
> `std::mem::take(&mut tables[0].rows)` 接管首表行、WHERE 过滤按值移动命中行；
> `project` 无聚合分支消耗 `rows` 把 `scope` 移入 `WorkRow`；别名等于表名时
> 跳过逐行重标 `binding.table`。无行为变更，复用既有测试回归。

## 为什么做

原 `exec_select` → `build_rows` → `project` 对每行存在多次无谓深拷贝：

1. `build_rows` 从 `vec![Scope::new()]` 开始，对**单表查询也**调用
   `merge_scopes(空Scope, 每行)` 逐 binding 克隆一遍；
2. WHERE 过滤时遍历 `&out`，命中又 `row.clone()` 一次；
3. `project` 无聚合分支遍历 `&rows` 再 `scope.clone()` 进 `WorkRow`，即使之后
   根本不再需要原始 `rows`；
4. `bind_table` 对每行每列无条件 `b.table = alias.clone()`，即使别名就是表名
   （最常见形状）也做大量 String 分配。

## 方案

- **`build_rows(&mut [BoundTable])` 接管首表行（采用）**：首表直接
  `std::mem::take(&mut tables[0].rows)`，避免 `merge_scopes` 深拷贝；多表时再对
  后续表做笛卡尔积；某表空时提前清空短路（等价空结果）。WHERE 过滤改成
  `for row in out` 把命中 `row` 直接 `kept.push(row)`，错误顺序不变（按原行序求值，
  遇错立即 `?`）。
- **`project` 消费 `rows`（采用）**：非聚合分支 `for scope in rows` 直接把 `scope`
  移入 `WorkRow`（读取阶段用 `&scope`），去掉最后一次整行 clone；聚合分支仍借用
  `&rows` 计算分组（未改变聚合路径语义）。
- **别名等于原表名时跳过重标（采用）**：`new_alias == schema.name` 时不遍历
  bindings 重写 `table`；join 右表同理 `jalias != jschema.name` 才重标。显式别名
  路径保持原行为。
- **改为流式投影/WHERE 下推（弃）**：会改变错误求值与扫描/解码错误的先后顺序
  （例如残余 WHERE 类型错误 vs 后续坏块），当前先做零语义变化的移动优化。

## 验证与诚实声明

- 无行为变更；`cargo test --workspace --offline`：439 passed / 0 failed 全部通过
  （包括 WHERE/别名/JOIN/聚合/ORDER BY/FOR UPDATE/损坏数据错误回归）。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
- 本 PR 只做行/绑定移动减少 clone，不含哈希连接、聚合去重、批量回表、向量优化、
  KV/Blob/清理或 Raft 测试修复；文档仅更新 `sql.md` 管线说明与演进行，全局测试
  计数保持主线基线。
