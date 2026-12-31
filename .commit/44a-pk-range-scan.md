# 主键点查/范围扫描：把有序 row key 接进规划器

> 对应 issue：#44（PR-44A）· 范围：SQL 规划/读取路径 + Txn 惰性范围扫描；不修改 SST/WAL/MANIFEST/键编码。

## 为什么做

`row_key` 已经按主键保序编码、KV 迭代器/ SST block index 已支持 `[lower, upper)` 与二分定位，但
SQL 规划器只认二级索引等值前缀；`WHERE pk = ?` 仍走 `row_prefix(table)` 全表扫描。Txn 的
`scan_prefix` 也把所有匹配行放进 `HashMap` 再排序，无法支撑后续范围扫描/流式读取。

## 关键选择

1. **主键优先、保守回退**：单表 `WHERE` 先尝试主键规划；`expr_may_error` 只对可证明不报错的
   表达式（类型匹配的列-常量比较、AND/OR/NOT 布尔组合、IS NULL、同类 LIKE 等）放行。其余
   查询继续走旧路径，因此 `sql_index_seek_zero_rows_still_raises_residual_errors` 的语义不变。
2. **整数/实数边界保守换算**：`Integer` 列与 `Real` 字面量混比时按 `cmp_values` 的 f64 语义换算；
   `|r| >= 2^53` 时无法证明边界精确，直接忽略该谓词的裁剪（残差 WHERE 仍过滤），宁可不剪也不漏行。
   `Text/Blob` 的 key 是长度前缀序，仅用于等值/IN 点查，绝不用于 SQL 字典序范围。
3. **区间裁剪到表族边界**：所有主键范围都 clamp 到 `row_prefix(table)` 与其 `prefix_successor`，
   不会越界到其他表/keyspace；`IN` 点按编码后 key 排序去重，保持无 ORDER BY 时的确定性行序。
4. **Txn 惰性归并 + 独立快照 pin**：新增 `DB::pin_snapshot_at(begin_seq)` 让 `TxnScanIter` 自己持有
   快照保护（不依赖借用 `&Txn`）；mirror 先物化为排序 Vec，再与有序快照流按键归并，删除/覆盖按
   key 精确生效，延迟错误原样上抛。`scan_prefix` 改为委托 `scan_bounds`，旧行为/顺序不变但不再
   全量 HashMap + sort。
5. **读依赖不缩小**：主键点/范围扫描仍登记 `row_prefix(table)` 的读前缀（保持严格可串行化反幻读
   强度）；`FOR UPDATE` 等锁路径沿用现有逐行加锁与旧物化流程，不在本 PR 引入早停。

## 抓到的/防住的 bug

- 实数边界换算最初把 `< 2.0` 算成 `<= 1` 的排他上界，少读了 1；改为按“第一个不满足的整数”
  构造半开上界并补了 `0/±0.5/2.0/2.5` 边界测试。
- `IN` 本来按字面量顺序取行会改变无 ORDER BY 的旧行序；改为先编码排序去重，测试用乱序
  `IN (3,1,2)` 断言结果按主键升序。
- 主键点查缺失行不能当 `Corruption`（旧索引 seek 才要求索引指向行存在）；点查缺失直接跳过。
- 表族边界若只设单边下界会扫到别的表；所有边界都 clamp 到表族 `[row_prefix, successor)`。
- Txn iterator 必须在 Drop 前保持快照 pin，且 mirror 删除键要吞掉快照同 key 行；用 pin 计数与
  删除/合并/越界扫描测试覆盖。

## 验证

- 新增 SQL 测试：整数/实数/文本主键点查与 IN 顺序、范围/开闭边界/反向字面量、TEXT 字典序范围
  回退、错误语义（除零/类型错误）、事务内插入/更新/删除 overlay 与 rollback。
- 新增 Txn 测试：`ScanBounds` 边界/前缀、mirror 覆盖与删除、迭代器独立 pin 计数归零。
- `cargo fmt --check`、`cargo clippy --workspace --all-targets`、`cargo test -p furnacedb-kv -p furnacedb-txn -p furnacedb-sql`
  通过；未改任何磁盘格式/夹具。

## 留给后续（PR-44B / #45）

二级索引范围（等值前缀 + 下一数值列）、流式 cursor 与 `LIMIT/OFFSET` 早停、EXPLAIN 边界细节；
Spill/并行不在范围。
