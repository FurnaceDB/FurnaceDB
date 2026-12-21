# 多行 INSERT 的主键去重：从 O(n²) 线性扫到 `HashSet`

> 提交：`c36f781` —— `crates/furnacedb-sql/src/exec.rs:exec_insert` 的语句内
> 主键去重从 `pks.iter().any(|p| p == &kk)` 改为 `pk_seen: HashSet<Vec<u8>>`；
> 新增 `sql_insert_duplicate_pk_in_statement_is_rejected` 测试。

## 为什么做

`exec_insert` 对多行 INSERT 的每个主键：

1. `row_key` 编码；
2. `self.s_get(&kk)` 查 DB 快照/事务 overlay 是否已存在；
3. 检查是否与本语句前面行重复：`if pks.iter().any(|p| p == &kk) { DuplicateKey }`；
4. `pks.push(kk)` 供后面写 Sink。

第 3 步是线性扫描：批量插入 n 行同表时 O(n²) 次 key 比较。几千行级别时纯 CPU
开销就能感觉出来，而主键集合天然适合哈希。

## 方案

- **`HashSet<Vec<u8>>` 记录已见主键（采用）**：与 `pks` 同步维护；每行在原有
  `s_get` 检查之后执行 `if !pk_seen.insert(kk.clone()) { return DuplicateKey; }`。
  错误出现顺序与原实现一致：仍按行先查 DB/overlay（命中即 DuplicateKey），再查
  语句内重复；`pks` 顺序不变供后续 `Sink::set(&pks[i], ...)` 使用。
- **直接依赖 `pks` 排序/自定义 hash（弃）**：`Vec` 线性扫是问题根源，额外排序会改变
  顺序且 O(n log n) 仍不如 HashSet；自定义哈希表增加维护复杂度，标准库足够。
- **把 `s_get` 也批量成 `get_many`（不在本提交）**：那是独立的“SQL 批量回表”
  功能点，且需保持遇到 DB 错误/语句内重复时的逐行优先级；这里只替换语句内集合。

## 测试与边界

- `sql_insert_duplicate_pk_in_statement_is_rejected`：先插入 `(1,10),(2,20)`；
  `INSERT INTO t VALUES (3,30),(3,40)` 在语句内重复报 `DuplicateKey`（Sink 未 apply，
  3 不会落库）；与库中已有 `1` 重复报 `DuplicateKey`；最终查询仍只有 `1|10,2|20`。
- 空 rows、单行 INSERT 行为不变；事务内仍缓冲进 `Txn`，所有校验在 `Sink::apply`
  前完成，失败零副作用。

## 诚实声明

- 极小批量（1~2 行）多一次 `kk.clone()` 供 HashSet 保存，但大规模多行插入从 O(n²)
  降到均摊 O(n)。不包含批量 `s_get`、哈希连接、聚合去重/行移动、向量/KV/Blob 等
  其他功能；文档仅更新 `sql.md` 执行器段与演进行，全局测试计数保持主线基线。

## 验证

- `cargo test -p furnacedb-sql --offline`：77 passed / 0 failed。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
