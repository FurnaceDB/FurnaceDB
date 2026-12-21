# 一次翻完所有要查的抽屉：IVF posting 单迭代器多前缀扫描

> 提交：`b6d2464` —— `crates/furnacedb-sql/src/exec.rs` 新增
> `s_scan_values_many(family, prefixes)`，IVF 向量分支改用该接口一次扫描全部所选
> posting 前缀；新增 `sql_scan_values_many_preserves_prefix_order_and_overlay` 回归。

## 为什么做

`scan_table` 的 IVF 分支原本对 `NULL_LIST` 与每个 `nearest_lists` 结果分别调
`s_scan(pfx)`：

- 每个前缀都 `DB::new_iter`：抢一次 DB 锁、重新装配 memtable/各层表 reader 与快照、
  再在每张表上重新 seek；
- `nprobe` 调大（例如 `nprobe == lists` 做精确对拍）时，固定迭代器装配/销毁成本显著；
- `s_scan` 还逐条复制扫描 key，但向量查询只需要 posting 的 value（rowkey）。

## 方案选择

- **把所有前缀拼成一个连续范围扫（弃）**：`NULL_LIST=0xFFFFFFFF` 与所选 list 之间
  会跨过未选列表，产生大量无关候选；必须逐前缀 seek。
- **并行线程扫各前缀（弃）**：增加迭代器/快照并发与结果合并复杂度，且锁竞争/错误
  顺序更难保持；单迭代器顺序 seek 已省掉固定构建开销。
- **`s_scan_values_many(family, prefixes)` 单迭代器多前缀（采用）**：
  - **事务内**：逐前缀 `Txn::scan_prefix` 取 value（叠加本事务 overlay，语义零变化）；
  - **Autocommit**：
    1. 把 `(prefix, original_idx)` 排序并合并相同前缀为 group，记录 `group_of`；
    2. 只建一个 `DB::new_iter(IterOptions { prefix: Some(family) })`；
    3. 对每个唯一前缀（升序）`seek_ge(pfx)`，在 `key.starts_with(pfx)` 期间推入
       `it.value().to_vec()` 并 `next()`；检查 `it.err()`；
    4. 统计每组被请求次数：只出现一次就 `append` 移动结果，重复前缀按出现次数克隆；
       按原始 `orig_idx` 顺序写回，严格保留请求前缀顺序与 `NULL_LIST` 在前的候选顺序。
  - IVF 分支构造 `prefixes = [NULL_LIST 前缀, 各 nearest list 前缀]` 调该方法，
    后续仍逐条 `s_get(rowkey)` 回表+`decode_scope`（本 PR 不改回表批量化）。

## 测试与边界

- `sql_scan_values_many_preserves_prefix_order_and_overlay`：裸 KV 键模拟 posting 族，
  请求 `[2,1,2]` 非事务返回 `[2a,1a,1b,2a]`（重复与顺序保留，未选 list 3 不出现）；
  空前缀列表返回空；事务内 set 两个新键后按请求顺序叠 overlay，ROLLBACK 后回滚。
- 边界：`family` 限制迭代器只返回该 posting 族；前缀相同合并避免重复扫描；`prefix`
  是另一个前缀的前缀不会发生（list 前缀固定以 `/` 结尾且长度固定）。

## 诚实声明

- 只减少“为每个列表重建迭代器/快照/reader 装配”的固定成本；每个前缀仍执行一次
  `seek_ge`，没有块级预取或并行扫描。
- Autocommit 按排序后的前缀顺序实际扫描、再按请求顺序拼回；正常数据结果完全一致，
  若 DB 在某些前缀区间损坏，报错先碰到哪个前缀可能与旧“按请求顺序逐前缀扫描”
  不同（最终仍是 `Corruption`）。事务路径保持按请求顺序逐前缀扫描。
- 本 PR 不含向量距离求值借用优化、批量回表、哈希连接、聚合/行移动、KV/Blob/
  清理/Raft 测试修复；文档只更新 `vector-search.md`/`vector-index.md`/`README`/
  `docs25` 的 IVF posting 扫描段落；全局测试计数保持主线基线。

## 验证

- `cargo test -p furnacedb-sql --offline`：77 passed / 0 failed。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
