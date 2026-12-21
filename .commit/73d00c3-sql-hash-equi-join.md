# 给等值 JOIN 一张哈希索引：安全的 `try_hash_join` 快路径

> 提交：`73d00c3` —— `crates/furnacedb-sql/src/select.rs` 新增
> `join_key`/`binding_index`/`try_hash_join`，`bind_table` 的每个 Join 先尝试哈希
> 连接，失败回退原嵌套循环；新增 `sql_hash_join_handles_nulls_duplicates_and_falls_back_cleanly`。

## 为什么做

`bind_table` 对 `JOIN ... ON` 原本永远是嵌套循环：

```text
for lrow in rows:
  for rrow in jrows:
    m = merge_scopes(lrow, rrow)
    if eval_where(on, m) { combined.push(m) }
```

最常见的 `o.uid = u.id` 也要做 O(n×m) 次整行深拷贝与表达式求值。JOIN 结果
本来就全部物化在内存，等值连接完全可以先用哈希表按右表键分桶再按左表探测。

## 方案选择

- **只在少数列类型上做哈希，其他全部回退（采用）**：`try_hash_join` 只有在：
  - ON 恰是 `Binary { op: Eq, left: Column, right: Column }`；
  - 两列都带显式表别名，一侧是当前 join 的右表别名、另一侧属于已存在的左表
    别名（支持 `o.uid = u.id` 与交换方向）；
  - 两列在 schema 中存在、声明类型相同且属于 INTEGER/REAL/TEXT/BLOB；
  - 首行确定绑定位置后，所有待连接行在该位置确有 `(alias,col)` 且值类型匹配；
  - Real 必须有限，`-0.0` 归一为 `+0.0`（与 `cmp_values` 数值相等语义一致）；
  - NULL 不进入哈希表（SQL `NULL = ...` 非真）
  时，才走哈希连接；任何不满足（混合 Integer/Real、向量列、复合 ON、非列表达式、
  缺绑定、类型异常）直接返回 `None`，回退原嵌套循环以保留准确错误/求值顺序。
- **哈希桶保存右侧行下标（按原顺序 push）**：左侧按原顺序探测，输出顺序与嵌套
  循环完全一致（外层左行、内层右行）；因此可安全替代嵌套循环做测试对拍。
- **不扩展成索引/外键 JOIN**：SQL 层没有外键元数据且表已扫描进内存，通用等值
  哈希已覆盖主要成本。
- 空左表/空右表直接返回空结果（没有行对，不触发 ON 求值，与嵌套循环一致）。

## 关键机制 / 测试

- `join_key(v, ctype)` 生成规范化键：Null → 跳过；Integer → 大端 i64；
  Real → `-0.0` 归零后 bits；Text/Blob → 原字节；类型/有限值异常返回 `None` 回退。
- `binding_index` 在首行定位 `(table,col)`；右表建 `HashMap<Vec<u8>, Vec<usize>>`，
  左表预计算键后逐行探测并 `merge_scopes`。
- `sql_hash_join_handles_nulls_duplicates_and_falls_back_cleanly`：整数/文本键、
  ON 两侧方向、重复键、NULL、复合 ON `AND r.id <> 12` 与表达式 `l.k + 0 = r.k`
  回退均返回与嵌套循环一致的结果。

## 诚实声明

- 只优化简单单列等值 `INNER JOIN`；多条件 ON、非等值、混合数型列、向量列等仍
  O(n×m) 嵌套循环。JOIN 结果仍在内存，没有流式/外排 join。
- 本 PR 只含哈希连接，不含批量回表、聚合去重、行移动、向量距离/IVF 前缀扫描、
  INSERT HashSet、KV 缓存/Blob/孤儿清理或 Raft 测试修复；文档只更新连接相关段落
  （`sql.md`/`README`/`docs25`/算法地图），全局测试计数保持主线基线。

## 验证

- `cargo test -p furnacedb-sql --offline`：77 passed / 0 failed。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
