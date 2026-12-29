# 给行锁装上锁模式、等待队列与死锁检测

> 提交：`e0e82de` —— 新增 `crates/furnacedb-kv/src/locks.rs`（`LockMode/LockResource/LockWait/LockManager`），`DbInner` 的 `row_locks` 升级为 `LockManager`，`DB` 增加 `lock_cv` 与 `acquire_resource_lock`，`Txn` 增加共享锁/显式等待/升级接口与错误映射；`Metrics` 增加锁指标。

## 为什么做

原有 `DB.row_locks: HashMap<Vec<u8>, u64>` 只能表示“某 key 被某事务独占”，获取方式固定 NOWAIT，没有共享锁、等待、死锁检测、粗细粒度模式和锁状态指标。要实现数据库级锁体系，第一步必须有一套可复用的锁核心：模式兼容矩阵、资源层级、公平等待队列、取消/超时/唤醒和 wait-for 图，否则后续 SQL 锁语法、表/意向锁、元数据锁与范围锁都会各自重复造轮子。

## 方案选择

- **采用：独立 `LockManager` + `DbInner` 内嵌 + `DB.lock_cv: Condvar`**。锁表与事务注册/快照在同一把 `Mutex<DbInner>` 下，状态变换原子；阻塞时 `Condvar` 释放 DB 互斥锁，释放锁后 `notify_all` 唤醒等待者重试。
  - 支持六种模式：S/U/X/IS/IX/SIX；用 `combine` 统一重入与升级，`covers` 判断已满足。
  - 资源用 `LockResource::{Row,Table,Metadata}` 命名空间枚举，为后续维度预留同一张锁表。
  - 等待队列严格 FIFO，`waiters: VecDeque<Waiter>`；`begin_wait` 先检查 holder 与队首，决定立即授予/入队；入队前用 `wait_for` 图 DFS 检测环，成环返回 `Deadlock` 且不污染队列。
  - 超时由调用方循环控制 `wait_timeout`，到点 `cancel_wait` 清理队列和 wait-for 边并累计 `timeouts`。
- **否决：在 SQL 层各自维护锁状态**。行锁、表锁、元数据锁分散在 SQL 执行器会导致 DDL/DML 互相看不见、无法统一死锁检测与释放；锁状态必须位于 KV/事务层。
- **否决：忙轮询 `try_lock` 重试**。占用 CPU 且不公平；`Condvar` 能在不占 DB 锁的情况下睡眠和精确唤醒。
- **否决：把 `row_locks` 改成事务级持有 DB 互斥锁**。会让一个事务阻塞全库读写，无法并发；锁只在临界区内短暂持有。
- **兼容性**：旧 `DB::try_lock`/`locked_by_other` 与 `Txn::lock` 语义保持为 NOWAIT 排他锁；`row_locks` 字段删除，内部调用改为 `LockManager`，现有事务/唯一占位/快照逻辑不改。

## 关键机制

- `LockMode::compatible`：S 相容 S/U/IS，U 相容 S/IS，X 与所有模式冲突，IS 除 X 外相容，IX 相容 IS/IX，SIX 仅相容 IS。
- `LockManager::try_acquire`：已持有覆盖模式直接成功；有冲突 holder 或队列里有其他 waiter 则拒绝并累加 `conflict_rejects`；否则 `grant` 合并模式并更新 `grants`。
- `begin_wait`：若可立即授予则授予；否则 blockers=冲突 holder+前驱 waiter，`would_cycle` 沿 `wait_for` 找环；不环则入队并 `refresh_wait_for`。`wake_ready` 在释放/取消后从队首循环授予相容请求。
- `DB::acquire_resource_lock`：每轮在 `Mutex<DbInner>` 下调用 `begin_wait/try_acquire`；需要等待时 `Condvar::wait`/`wait_timeout` 释放互斥锁；超时清理返回 `LockTimeout`；closed 或阻塞事务不在 `active_txns` 时返回 `Closed`/`TxnClosed`。
- `unregister_txn`：`locks.release_all(id)` 释放该事务全部持有与等待，再 `lock_cv.notify_all`；因此 commit/rollback/中毒回滚/`Drop` 都不会泄漏锁。
- 指标：`LockStats` 实时/累计字段映射到 `Metrics.lock_waits/lock_timeouts/lock_deadlocks/lock_upgrades/lock_conflict_rejects/active_locks/lock_waiters`；`DB::lock_stats()` 供测试与诊断。
- 错误：`kv::Error::{LockTimeout,Deadlock}` 与 `txn::Error::{LockTimeout,Deadlock}`；现有 `LockConflict` 语义不变。

## 过程中抓到的 bug

- 初版 `begin_wait` 判断队列为空时写成 `del self...` 的笔误，编译失败；修为 `is_none_or` 并补了 FIFO 公平性单测。
- 初版 `cancel_wait` 把所有取消都计作 `timeouts`，包括关闭/普通取消；改为 `cancel_wait` 只清队列，真正等待超时由数据库路径调用 `note_timeout`，测试断言超时计数精确。
- clippy 指出 `existing_pos.is_none()` 后仍 `unwrap()`；改为 `match existing_pos { None => ..., Some(pos) => ... }`，并保持已等待事务升级模式时原位更新。

## 验证矩阵

- `cargo test --workspace --offline`：**451 passed / 0 failed / 0 ignored**（新增 4 个锁模式/管理器单测 + 3 个 Txn 集成测试，旧测试与严格可串行化 PR 测试全过）。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
- 定向测试：`locks::tests::*`、`txn_shared_exclusive_locks_and_upgrade`、`txn_lock_wait_wakes_on_release_and_timeout_is_clean`、`txn_lock_deadlock_detected_via_wait_for_graph`、旧回归 `txn_row_locks` / `db_transaction_hooks_and_atomic_commit`。
- 文档：新增 `.algorithms/lock-manager.md`、`.data-structures/lock-manager.md`；本手记。

## 诚实声明

- 本 PR 只提供锁管理器核心与行级 API；SQL 锁语法（`FOR SHARE`/`FOR UPDATE WAIT/NOWAIT/SKIP LOCKED`）、表/意向锁自动获取、DDL 元数据锁、范围/间隙锁在后续独立维度 PR 中接入，不在本 PR 混入。
- 锁是进程内易失状态，不持久化、不跨进程；`LockWait::Forever` 等待可由 `close`、超时、死锁或显式取消唤醒；`Txn` 不应在同事务并行发起多个阻塞等待。
- 不改变 WAL/SST/MANIFEST/Blob 或 SQL/向量键编码；first-committer-wins、MVCC 快照与既有唯一占位逻辑保持不变。
