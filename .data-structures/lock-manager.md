# 锁管理器数据结构：锁模式表、等待队列与 wait-for 图

> 一句话：`LockManager` 用一张以 `LockResource` 为键的哈希表保存每个资源的 holder 与 FIFO waiter 队列，另用 `grants` 反向索引支持按事务释放、用 `wait_for` 图保存阻塞关系，整体由 `DbInner` 的 `Mutex` 保护、`DB.lock_cv` 负责阻塞唤醒；事务簿记由 `TxnTracker` 统一收口。
>
> 源码锚点：`crates/furnacedb-kv/src/locks.rs` 门面与 `locks/{mode,resource,policy,state,conflict,manager,tests}.rs`、`crates/furnacedb-kv/src/db/txn.rs` 与 `db/txn/{tracker,commit,lifecycle,locks,wait,tests}.rs`、`crates/furnacedb-txn/src/locks.rs` 与 `locks/{row,table,write_checks,tests}.rs`、`crates/furnacedb-sql/src/{parse/lock.rs,exec/lock.rs,select/lock.rs}`。符号名为准。

## 1 生活比喻

每个资源是一张登记卡：卡正面写“现在谁拿着、拿的是什么牌（读者 S / 改书 X / 准备改 U / 意向牌 IS/IX）”，背面贴一列排号小票（FIFO 等待队列）。旁边还有两本索引：

- `grants` 按“事务”查“它拿了哪些资源的卡”，事务交卷/弃考时能一次全收回；
- `wait_for` 画“谁在等谁”的箭头，新排队者入队前沿箭头找一圈，绕回自己就是死锁，拒绝入队。

## 2 为什么需要这些结构

| 结构 | 不做/缺失的后果 |
|---|---|
| `LockMode` 兼容矩阵 | 无法区分共享读、写、更新锁及多粒度意向锁，读者会被不必要地互相阻塞 |
| `ResourceState.holders` 按事务记模式 | 无法支持同事务重入/升级（S→X）与逐事务释放 |
| `ResourceState.waiters` FIFO 队列 | 等待事务无序抢锁会饥饿；NOWAIT 可以不断插队饿死大事务 |
| `grants` 反向索引 | 事务提交/回滚时要扫描所有资源找它的锁，锁多时成为 O(资源总数) 开销 |
| `wait_for` wait-for 图 | 等锁成环无法发现，事务永久挂起 |
| `Condvar` 与 `Mutex` 配对 | 自旋轮询占 CPU，或持有全局 DB 锁睡眠导致全库阻塞 |

## 3 长什么样

```text
DB {
  inner: Arc<Mutex<DbInner>>,
  lock_cv: Arc<Condvar>,              // 等待/唤醒锁请求
}
DbInner {
  txns: TxnTracker,                   // 事务簿记统一入口（db/txn.rs）
  ...
}
TxnTracker {
  locks: LockManager,                 // 行/表/范围/元数据锁
  active: Vec<ActiveTxn>,             // 活跃事务与 begin_seq 水位
  recent_writes / pending_unique / last_range_seq ...
}
LockManager {                              // locks/manager.rs
  resources: HashMap<LockResource, ResourceState>,
  grants: HashMap<u64, HashMap<LockResource, LockMode>>,
  wait_for: HashMap<u64, Vec<u64>>,
  waits/timeouts/deadlocks/upgrades/conflict_rejects: u64,
}
ResourceState {                            // locks/state.rs
  holders: HashMap<u64, LockMode>,
  waiters: VecDeque<Waiter { txn, mode }>,
}
LockResource = Row(Vec<u8>) | Table(Vec<u8>) | TableRow { table, key } | TableRange { table, start, end } | Metadata(Vec<u8>)
LockMode = Shared | Update | Exclusive | IntentionShared | IntentionExclusive | SharedIntentionExclusive
LockWait = NoWait | Timeout(Duration) | Forever
```

状态转换（同一把 `Mutex<DbInner>` 下）：

```text
NoWait:
  try_acquire -> Ok / Conflict
Timeout/Forever:
  begin_wait -> Acquired -> Ok
             -> Deadlock -> Err(Deadlock)
             -> Waiting  -> Condvar wait/wait_timeout（释放 Mutex）
                            -> 被唤醒再 begin_wait / 或超时 cancel_wait + Err(LockTimeout)
commit/rollback/abort:
  unregister_txn -> release_all + wake_ready + notify_all -> 释放所有 holder/waiter
  （等待醒来若发现锁已被并发授予，优先返回 Acquired；超时/无效请求才 cancel_wait）
```

## 4 源码实现

- **`LockMode`**（`locks/mode.rs`）：六种模式；`compatible` 显式相容表；`combine` 把两个模式拆成 `(IS,IX,S,U,X)` 布尔并集再映射回模式，S+IX→SIX、S+X→X、IS+IX→IX；`U+IX`/`SIX+U` 无对应既有模式时保守返回 `Exclusive`（不再落到 `Update` 丢掉 IX），`covers` 复用 `combine` 判断重入/已满足。
- **`ResourceState` / `LockManager`**（`locks/state.rs`、`locks/conflict.rs`、`locks/manager.rs`）：`holders: HashMap<u64, LockMode>` 记录每个活跃事务在此资源上的合并后模式；`waiters: VecDeque<Waiter { txn, mode }>` 保存 FIFO 队列；`grants` 在每次 `grant` 时写入、释放时移除；`wait_for` 由 `refresh_wait_for` 根据当前 holders/前驱 waiter 重新生成。`conflicting_holders` 在精确资源外检查同表 `TableRow` 落在 `TableRange` 内、同表 `TableRange` 重叠且模式不兼容，以及表↔子资源的意向层级（即使调用者直接申请子资源未显式取意向锁也会与冲突的表锁互斥）；空/反向 `TableRange` 不冲突任何范围。`Row(key)` 额外与所有表的 `TableRow`（同 key）及包含该 key 的 `TableRange` 冲突，且反方向同样生效。`try_acquire` 授予时清掉本事务同资源旧 waiter；`begin_wait` 对已排队事务改模式时重新计算 blockers 并做环检测，死锁则移除 waiter 返回 `Deadlock`；`cancel_wait` 未移除 waiter 时不动 `wait_for` 边；`release_all` 先剥掉本事务在持有资源上的残留 waiter 再唤醒后继。
- **等待与唤醒**（`db/txn/wait.rs` 的 `acquire_resource_lock`）：先检查 `closed` 及阻塞等待时的事务注册状态；`NoWait` 调 `try_acquire`；阻塞路径循环调用 `begin_wait`，`Waiting` 时用 `Condvar::wait`/`wait_timeout` 释放 DB 锁。截止时间由 `Instant::checked_add(min(d, 1 年))` 计算（避免恶意 `WAIT u64::MAX` 溢出 panic）；超时醒来先查 `held_mode` 是否已被并发授予覆盖请求模式，是则返回成功；否则 `cancel_wait → note_timeout` 后返回 `LockTimeout`。成功或失败后 `notify_all`，让可能的后续队首重新尝试。
- **释放与清理**（`DB::unregister_txn` → `LockManager::release_all`）：通过 `grants` 找到事务持有锁并移除 holder，`wake_ready` 从队首依次把可授予以 holder 身份授予 waiter；同时扫描并清理该事务残留在任意队列的 waiter，`wait_for.remove`，最后裁剪空资源；`DB::close` 清空管理器并唤醒等待者。
- **指标与观测**：`LockManager::stats()` 汇总 `active_locks`（grants 总数）、`waiting_transactions`（各队列 waiter 总数）与累计 `waits/timeouts/deadlocks/upgrades/conflict_rejects`；`DB::get_metrics` 投影到 `Metrics.lock_* / active_locks / lock_waiters`，`DB::lock_stats()` 直接返回 `LockStats`。测试用的 `held_mode` / `wait_for_edges` 也都是只读查询。
- **不变量**：
  - 同一资源上任意两个不同事务的 holder 模式两两相容；表级 holder 与同表子资源 holder 的意向模式也相容；
  - 同一事务在同一资源只有一个合并后的 holder 模式；
  - 非空 waiter 队列只由队首获得新授予，后继 waiter 必须排在队首之后；
  - `wait_for` 中任意时刻不应报告可由新等待形成的环；`release_all` 后该事务不出现在任何队列、`grants` 或 `wait_for` 中；
  - 事务在 `commit`/`rollback`/`Drop` 后所有锁释放，快照 pin 与锁一起清理；
  - SQL 的 DDL/DML（含 autocommit 隐式事务）都经由事务锁层，不存在无锁裸 `Batch` 写入路径。

## 5 在本仓库的演进

- **原实现**：`DbInner.row_locks: HashMap<Vec<u8>, u64>` 仅支持一个独占 holder、NOWAIT 获取；`DB::try_lock`/`locked_by_other` 供 `Txn::lock` 和 SQL `FOR UPDATE` 使用。
- **`e0e82de` 锁管理器核心**：迁移到 `LockManager`（六模式、资源层级、FIFO 队列、`Condvar` 等待/超时、wait-for 死锁检测、`Metrics.lock_*`）；保留旧接口语义并补齐 Txn 新 API。
- **`84e7d5c` SQL 锁子句**：`FOR SHARE/UPDATE` 接入 S/X 与等待策略，行锁升级 X。
- **`8f91474` 表/元数据锁**：新增 `TableRow{table,key}` 与 `Table`/`Metadata` 层级、`LOCK TABLE`、DML 自动表 IX、DDL 表 X+Metadata X。
- **`4bc87dc` 范围/间隙锁**：新增 `TableRange`、`Txn::lock_table_range/lock_table_prefix`、`conflicting_holders` 点↔范围/范围重叠冲突与索引前缀幻影阻止。
- **`85366eb` KV 分层**：`DbInner.locks` 与活跃事务/近期写/唯一占位一起收拢到 `db/txn.rs:TxnTracker`；`DB::acquire_resource_lock` 的 `Condvar` 等待循环留在 `db/txn.rs`，`lock_manager` 仍是不懂数据库锁的纯状态机。
- **`947bb76` 锁层级重构与安全修复**：`locks.rs`/`db/txn.rs`/`txn/locks.rs` 拆成单一职责子目录，SQL 锁策略拆为 `parse/lock.rs`、`parse/parser/lock.rs`、`exec/lock.rs`、`select/lock.rs`；补上跨层冲突直检、表 IX 事务层保障、取消等待边保持、超时/授权竞态处理、原子 `begin_transaction`、唯一前缀提交依赖与 autocommit 隐式事务。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib locks::tests::
cargo test -p furnacedb-txn --lib txn_shared_exclusive_locks_and_upgrade
cargo test -p furnacedb-txn --lib txn_lock_wait_wakes_on_release_and_timeout_is_clean
cargo test -p furnacedb-txn --lib txn_lock_deadlock_detected_via_wait_for_graph
cargo test -p furnacedb-txn --lib txn_row_locks
cargo test -p furnacedb-kv --lib locks::tests::lock_manager_table_range_and_point_conflicts
cargo test -p furnacedb-txn --lib txn_table_range_prefix_locks_conflict_with_rows
cargo test -p furnacedb-sql --lib sql_index_prefix_range_lock_blocks_phantom_inserts
```

也可以直接在测试中查看 `DB::lock_stats()` 的 `active_locks/waiting_transactions/deadlocks/timeouts/upgrades/conflict_rejects`，并用 `DB::held_lock_mode(key, txn_id)` 观察某事务当前持锁模式。

## 7 自测 3 问

1. **为什么 `holders` 是 `HashMap<txn, LockMode>` 而不是 `Vec<(txn, mode)>`？**
   <details><summary>答案</summary>同一事务可对同一资源重复请求（例如先 S 后 X 升级、或 X 后再请求 S），用 map 可按事务找到已有模式并用 `combine` 合并；`U+IX` 等无既有模式组合保守提升为 X。`DB::held_locks(txn)` 导出持锁表，写前升级会同时处理同事务的 raw Row、TableRow、TableRange 弱锁。锁数量通常与活跃事务数同阶，哈希表足够。</details>

2. **`grants` 与 `resources.holders` 冗余吗？会不会不一致？**
   <details><summary>答案</summary>略有冗余但方向相反：`resources` 便于按资源查冲突/排队，`grants` 便于事务结束时按 owner 反查所有持锁。二者只在 `LockManager::grant` 中同步写入、`release_all` 中同步移除，所有锁状态变更都在同一个 `LockManager`/DB 互斥锁临界区内；空的 `resources` 条目在释放后清理。</details>

3. **为什么等待超时后必须 `cancel_wait` 并且从队列中移除？**
   <details><summary>答案</summary>若只返回 `LockTimeout` 而不清理 waiter，FIFO 队首会一直挂着一个已经离开的事务，导致后面所有相容请求都无法被唤醒（饥饿）。`cancel_wait` 删除该 waiter、更新 `wait_for`、调用 `wake_ready` 重新授予后续可兼容 waiter，随后 `note_timeout` 记录指标。</details>

## 8 误区与边界

- **误区“锁表是磁盘数据结构”**：不是；`LockManager` 在 `DbInner` 内存中，崩溃即失，也没有 WAL/多进程一致性；它只保护当前 Rust 进程中的 DB 句柄。
- **误区“阻塞等待会占住整个数据库”**：`Condvar::wait` 会释放 `Mutex<DbInner>`；等待线程睡眠时其他 DB 操作可继续执行，只在被唤醒时重新抢 DB 互斥锁。
- **误区“有了锁就不需要 MVCC/OCC”**：锁只约束显式/自动申请的资源；提交仍保留 first-committer-wins、范围与 schema 校验。共享锁/更新锁由调用方选择，不会自动取消 MVCC 快照。
- **边界**：范围锁只在二级索引等值前缀扫描时自动获取；非等值范围/全表扫描仍按行锁与 MVCC 处理；自动提交变更语句现在走隐式事务参与锁，纯 `SELECT` 仍是无锁快照读；同一事务不要并行发起多个阻塞等待；没有锁超时全局默认值、锁升级阈值、死锁牺牲者自动中止。

继续读：[锁管理算法](../.algorithms/lock-manager.md) · [MVCC 事务](mvcc-txn.md) · [快照隔离算法](../.algorithms/txn-si.md) · [核心设计手记](../.commit/e0e82de-lock-manager-core.md) · [SQL 锁子句手记](../.commit/84e7d5c-sql-lock-clauses.md) · [表/元数据锁手记](../.commit/8f91474-table-metadata-locks.md) · [范围/间隙锁手记](../.commit/4bc87dc-gap-range-locks.md)。
