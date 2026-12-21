# 少抢几次锁、少复制几份行：SQL 索引/IVF 批量回表

> 提交：`580b291` —— `crates/furnacedb-kv/src/db.rs` 新增
> `DB::get_many/get_many_at`；`crates/furnacedb-txn/src/lib.rs` 新增 `Txn::get_many`；
> `crates/furnacedb-sql/src/exec.rs` 新增 `s_scan_values/s_get_many`，`scan_table`
> 的二级索引、IVF、全表扫描改为“只取 value + 一次批量回表”；新增
> `db_get_many_preserves_order_errors_and_snapshot`、`txn_get_many_matches_point_get_with_overlay`、
> `sql_batched_fetches_see_transaction_overlay` 回归。

## 为什么做

`scan_table` 的索引/IVF 分支原本：

```text
前缀扫描 → 每个 rowkey 调 self.s_get(key) → decode_scope
```

非事务模式下每个 `s_get` 都重新抢一次 DB 锁；索引命中 1000 行就是 1000 次加锁 +
1000 次独立点查。`s_scan` 还会对每条索引/posting 条目复制 key+value，但调用方
只需要 value（rowkey）。且逐行 `s_get` 在并发写之间可能读到不同的最新快照。

## 方案选择

- **只优化 SQL 层调用方式（弃）**：SQL 拿不到 `DbInner` 锁，无法把多次 `db.get`
  合成一个锁；必须在 KV 层提供批量接口。
- **DB 多点读按 key 排序/去重（弃）**：会改变错误/输出顺序且索引/向量候选顺序
  有意义；保留与输入等长、逐项 `Result` 的 `get_many`，由调用方按序检查。
- **`DB::get_many/get_many_at`（采用）**：一次 `run_plain` 锁内固定快照（最新或
  指定 snapshot），逐 key 调 `get_at_locked`，返回 `Vec<Result<Vec<u8>>>`；
  `NotFound`/错误只影响对应槽位，空输入返回空。
- **`Txn::get_many`（采用）**：先遍历 mirror 判断哪些 key 需要基表值（不在镜像，
  或只有无 base 的 MERGE 且非 deleted）；对这些 key 一次 `DB::get_many_at(begin_seq)`
  取基值，再按原顺序用原有 `materialize` 折叠镜像，严格保持 read-your-writes 与
  逐项错误语义；关闭事务每个 key 返回 `TxnClosed`。
- **`s_scan_values`（采用）**：事务内用 `Txn::scan_prefix` 只取 value；非事务用
  `DB::new_iter` 前缀迭代器只克隆 `it.value()`，仍检查 `it.err()`。
- **`s_get_many`（采用）**：空输入短路；事务内 `Txn::get_many` 把 `Kv(NotFound)`
  映射 `None`，非事务 `DB::get_many` 同样映射；其他错误按原路径转换。
- **SQL 接线**：
  - 二级索引：`s_scan_values(index_prefix)` → `s_get_many` → 逐行 `None` 报
    `Corruption`/`decode_scope`；若 0 命中仍回退全表扫描（保留残余 WHERE 错误）。
  - IVF：先扫 `NULL_LIST` 再逐个 selected list，收集全部 posting 的 rowkey 到一个
    `Vec`，再 `s_get_many` 一次取全部行并每行 `decode_scope` 一次，保持原候选
    顺序，最后 `note_vector_scan(out.len())`。
  - 全表扫描：`s_scan_values(row_prefix)` 后逐个 `decode_scope`。
- 没有改哈希连接、聚合、行移动、向量距离求值、IVF 单迭代器多前缀或 INSERT
  去重；这些各自独立 PR。

## 回归测试

- `db_get_many_preserves_order_errors_and_snapshot`：重复 key/缺失/顺序/空输入、
  pinned snapshot `get_many_at`、关闭后 `Error::Closed`。
- `txn_get_many_matches_point_get_with_overlay`：snapshot base + set/delete/merge/
  missing 与逐次 `Txn::get` 逐项对比，提交后可见。
- `sql_batched_fetches_see_transaction_overlay`：索引查询在事务 UPDATE/INSERT
  overlay 下正确、提交后仍正确；IVF 查询在事务内看到新插入行、ROLLBACK 后恢复。

## 诚实声明

- `DB::get_many` 是“同一把锁内循环 `get_at_locked`”，没有跨 key 排序或联合剪枝；
  主要省锁获取/统一快照，配合 reader 池时减少重复打开。重复 key 会重复查询。
- 批量快照固定一次 `last_seq`：相比旧逐行 `s_get` 在大并发写下更一致；显式事务
  仍使用 `begin_seq`，不改变 SI 语义。若数据损坏且多条 posting 指向缺失行，仍
  按顺序看到第一个缺失报 `Corruption`，但会先完成所有 posting 前缀扫描（与旧
  逐条交替的错误来源顺序可能有差异）。
- 本 PR 仅含批量回表；未改 SQL 键编码、向量键编码、事务冲突协议；无 `unsafe`。
- 文档只更新批量回表相关段落（sql/txn-si/vector-search/secondary-index/
  vector-index/README/docs25）；全局测试计数保持主线基线以免拆分 PR 冲突。
