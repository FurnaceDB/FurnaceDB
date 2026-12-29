# 锁管理器的缺口：raw 与表锁不互通、升级漏检死锁、陈旧 waiter 与 U+IX 丢位

> 提交：`7012935` —— 修复锁审计发现的四类问题：raw `Row` 锁与 `TableRow`/`TableRange` 锁互相隔离；`LockMode::combine` 对 `Update+IX`/`SIX+Update` 丢掉 IX 导致 `covers` 误判；`begin_wait` 对已排队事务升级模式不重算 blockers/环；`try_acquire` 成功授予后遗留同事务旧 waiter。工作区测试 511 → **515**。

## 为什么做（审计发现）

1. **命名空间割裂**：`LockManager::conflicting_holders` 的 `Row` 分支只查精确 `Row`，`TableRow` 只查 `TableRow`+`TableRange`，`TableRange` 不查 `Row`。`Txn::set/delete/merge` 的 `locked_by_other(key)` 走 `Row`，因此其他事务持有 `TableRow`/`TableRange` 排他锁时 raw 写仍能通过；反过来 `lock_table_row` 也看不到 raw 锁。`Txn::set_in_table` 只升级自身 `TableRow` S/U 锁，不升级同事务已持有 raw `Row` 锁。混合 raw KV 写与 SQL 表锁会绕过冲突协议。
2. **`combine` 丢位**：模式位并集 `(IS,IX,S,U,X)` 映射时先判断 `if x ... else if u { Update } ... else if s && ix ...`，所以 `Update(IS+S+U) + IX` 或 `SIX(IS+IX+S) + Update` 返回 `Update`，丢掉了 IX。`Update.combine(IX) == Update` 又让 `covers` 返回 true，尽管 `Update` 与其他持有者的 `IntentionExclusive` 并不相容，锁管理器会误以为请求已满足。
3. **排队升级绕过死锁环检测**：`begin_wait` 只在 `existing_pos == None`（新 waiter）时计算 blockers 并 `would_cycle`；已入队事务再次调用（如请求升级）只改 `w.mode`，不检查升强后的新 blockers，可能闭合成环却返回 `Waiting`。
4. **`try_acquire` 遗留旧 waiter**：事务已有该资源 waiter（例如先排队 X，再尝试兼容的 Update）时，`queue_busy` 排除自己，holders 相容便 `grant`，但没有移除自己的旧 waiter；旧 waiter 留在队列中以后可能再次被 `wake_ready` 意外升级/占用队首阻塞他人。

## 方案是怎么选出来的

- **跨命名空间冲突（保守但安全）**：由于 raw `Row(key)` 没有表上下文，规定它与**所有表**中相同 key 的 `TableRow{table,key}` 以及包含该 key 的 `TableRange` 处于同一冲突平面（反之亦然）。SQL 的 `TableRow` 使用完整 `row_key(table, pk)`，与 raw key 字节相同；即使调用者用任意字节测试，语义也保持“raw 写不绕过表锁”。
  - `conflicting_holders` 的 `Row` 分支扫描 `TableRow` 同 key / `TableRange` 包含 key；`TableRow` 查对应 `Row(key)` + 同表覆盖范围；`TableRange` 查范围内 `Row` + 同表 `TableRow`/重叠范围。末尾排序去重，避免同一 blocker 重复。
- **跨锁升级收口**：`LockManager::held_resources(txn)` 返回按资源排序的持锁表；`DB::held_locks(txn)` 暴露给事务层。`Txn::upgrade_lock_for_write`（raw 写）与 `upgrade_table_write_locks`（`set_in_table/delete_in_table`）扫描本事务持锁：对匹配的 `Row`/`TableRow`/同表覆盖 `TableRange` 中不覆盖 Exclusive 的弱锁，分别调用 `lock_mode`/`lock_table_row`/`lock_table_range(..., X, NoWait)` 升级。选 NoWait 是为了与现有写路径的 fail-fast 一致；如果同事务同时持多种弱锁会逐个升级，任一冲突返回 `LockConflict`（事务仍可回滚/重试）。
- **`combine` 保守提升**：`U+IX`、`SIX+U` 在六模式枚举中没有无损表示。选择返回 `Exclusive`（覆盖全部能力、冲突面最大）而不是新增公开枚举变体或丢 IX：保证 `covers` 与 `compatible` 一致（`Update.covers(IX)` false），升级后不会漏锁；代价是混合请求可能多挡一些并发，安全优先。
- **排队升级重检**：`begin_wait` 的 `Some(pos)` 分支先用新 mode 调 `blockers_for(..., Some(pos))` 和 `would_cycle`；若成环则从队列移除该 waiter、清 `wait_for`、`deadlocks += 1`、`wake_ready`/`refresh_wait_for`（让后续队首有机会前进），返回 `LockPoll::Deadlock`；否则更新 `w.mode` 并刷新 wait_for。新 waiter 路径行为不变。
- **`try_acquire` 清理旧 waiter**：在真正 `grant` 前从该资源 waiter 队列移除 `w.txn == txn` 的项；若移除了则 `wait_for.remove(&txn)` 并刷新该资源。仍保留“队列中有其他事务 waiter 时拒绝插队”的 FIFO 语义（`queue_busy` 只看 `w.txn != txn`）。
- **备选：把 raw Row 改为写完整表前缀/映射到 TableRow**。raw KV 没有表概念，无法知道表名；扫描同 key 的 TableRow/TableRange 代价与锁数量线性，但锁数量小（活跃事务同阶），且只在冲突检查/升级时扫描，正确性优先。另一种是禁止 raw 与 SQL 混用同一 DB，但库 API 没这个限制且审计明确要求互通。

## 关键机制与改动点

- `locks.rs`：`LockMode::combine` 增加 `(u && ix) -> Exclusive`；`LockManager::held_resources`；`conflicting_holders` 跨 `Row`/`TableRow`/`TableRange`；`try_acquire` 清自身 waiter；`begin_wait` 已排队升级重检 blockers/环并在 deadlock 时移除 waiter、递增指标。
- `db/txn.rs`：新增 `DB::held_locks(txn_id)`。
- `txn/locks.rs`：新增 `key_in_range`、`upgrade_table_write_locks`；`upgrade_lock_for_write` 从只查 `Row` 改为扫描 `held_locks` 并升级匹配的 Row/TableRow/TableRange。
- `txn/write.rs`：`set_in_table`/`delete_in_table` 改调 `upgrade_table_write_locks`，覆盖同事务 raw 弱锁与范围弱锁；移除不再直接用的 `furnacedb_kv as kv` 导入。
- 测试新增 4 个：`lock_manager_cross_namespace_row_table_conflicts`、`lock_manager_upgrade_wait_deadlock_and_try_acquire_clears_waiter`（扩展到 queue-induced deadlock + try_acquire 清 waiter）、`txn_raw_and_table_scoped_locks_conflict_both_directions`、`txn_writes_upgrade_cross_namespace_locks_before_buffering`；`lock_mode_compatibility_and_combination` 增加 `Update+IX`/`SIX+Update`/`covers` 断言。

## 过程中抓到的 bug / 测试修正

- 初版测试构造“已排队升级闭合死锁”时，前置队列链在 `begin_wait(t1, S)` 就已被 `would_cycle` 判死锁（因为严格 FIFO 的 predecessor 边把 t1→t3→t2→t1 连起来了），因此断言 `Waiting` 失败；调整测试为验证该队列环会直接返回 `Deadlock`，并保留对 `try_acquire` 清自身 waiter 的独立验证。实现中的已排队升级重检保留（防御未来 holder/跨资源变化，且保证不变量）。
- `push_state` 闭包不必要 `mut`，clippy 清理；`txn/write.rs` 移除未使用导入。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**515 passed / 0 failed**（debug；原 511 + 4 新增）。
- 文档同步：`docs/26` 锁冲突面说明、`.algorithms/lock-manager.md`、`.data-structures/lock-manager.md`、`.data-structures/mvcc-txn.md`、各 README/地图计数。

## 诚实声明

- **raw 跨表扫描是保守策略**：raw `Row(key)` 与任意表同 key 的 `TableRow` 或包含该 key 的 `TableRange` 冲突；如果不同表恰好使用相同 key 字节，会产生额外冲突（宁可多挡）。锁数量增长时该检查为 O(resources)，与现有 `TableRange` 扫描同阶；未做索引优化。
- **`U+IX` 提升为 Exclusive**：比“精确表示 SIX+U”更保守，可能降低该罕见组合的并发；没有新增 LockMode 枚举变体以保持公开 API/兼容匹配稳定。
- **写升级仍是 NoWait + 可能部分升级**：若同事务持多个弱锁，升级第一个成功、第二个冲突时返回 `LockConflict`，已升级的锁保留到事务结束（事务通常会回滚）；未引入事务级锁升级原子回滚。
- **`begin_wait` 已排队升级死锁测试覆盖**：测试验证了队列环会返回 `Deadlock` 与 waiter 清理；未构造出仅由“已排队升级新增 holder blocker”单独触发的 API 级场景（严格 FIFO 下往往在入队时已形成可达环），但代码路径已按重算 blockers + `would_cycle` 修复。
- **未改锁等待超时/取消协议与 SQL 层锁子句语义**；`LockManager` 仍是纯内存表，不做跨进程锁或锁升级原子性持久化。
