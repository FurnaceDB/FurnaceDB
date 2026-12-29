# 锁管理器：锁模式、等待队列与死锁检测

> 一句话：把“谁能锁、能并存哪些锁、拿不到时排队还是立刻失败、等成环时怎么发现”收进一个纯内存锁表：`LockMode` 管兼容矩阵，`LockWait` 管 NOWAIT/超时/永久等待，`LockManager` 管持有者、FIFO 等待队列与 wait-for 死锁检测；`DB` 用 `Mutex + Condvar` 提供阻塞原语，`Txn` 在提交/回滚/`Drop` 时统一释放。
>
> 源码锚点：`crates/furnacedb-kv/src/locks.rs`（门面）与 `locks/{mode,resource,policy,state,conflict,manager,tests}.rs`、`crates/furnacedb-kv/src/db/txn.rs` 与 `db/txn/{tracker,commit,lifecycle,locks,wait,tests}.rs`、`crates/furnacedb-txn/src/locks.rs` 与 `locks/{row,table,write_checks,tests}.rs`、`crates/furnacedb-sql/src/{parse/lock.rs,exec/lock.rs,select/lock.rs}`。符号名为准。

## 1 生活比喻

把数据库资源想成阅览室的桌子（行）、分区书架（表）和目录柜（元数据）：

- 读者可以同时坐同一张桌子**共享阅读**（S 锁）；要改桌上的书就得**独占**（X 锁），独占时别人不能读也不能改。
- 想改书但先读一遍的人可拿**更新锁**（U 锁）：它和 S 相容、和 U/X 不相容，把“先读后升级写”的竞争提前暴露。
- 想进书架下层拿行锁，先在表层领一张**意向牌**（IS/IX/SIX）：告诉管理员“我要锁下面的某行”，避免表级锁和行级锁互相看不见。
- 拿不到锁时有三种选择：**NOWAIT** 立刻离开（`LockConflict`）；**Timeout** 取号排队，到点没叫到就离开（`LockTimeout`）；**Forever** 一直等直到有人放锁、数据库关闭或死锁。
- 两个排队的人互相等对方的锁，就是**死锁**。锁管理器维护“谁等谁”的 wait-for 图，新等待若会成环就当场拒绝（`Deadlock`），不把自己卡死。
- 事务结束（提交、回滚、`Drop`）时，它持有的所有锁和排队请求一起撤销；下一个等待者可被唤醒。

## 2 为什么需要它

旧实现只有 `row_locks: HashMap<Vec<u8>, u64>`：

| 旧实现 | 问题 | 新机制 |
|---|---|---|
| 只有独占锁 | 读者之间互斥，无法表达 `FOR SHARE` 等共享读 | `LockMode::{Shared,Update,Exclusive}` 兼容矩阵 |
| 只有 NOWAIT | 冲突直接报错，应用只能轮询重试，无法排队 | `LockWait::{NoWait,Timeout,Forever}` + `Condvar` 唤醒 |
| 只有行键维度 | 无法承载表锁、意向锁、元数据锁 | `LockResource::{Row,Table,Metadata}` 命名空间 |
| 没有等待图 | 两个事务交叉等锁会永久卡住 | `LockManager::wait_for` + `would_cycle` 深度优先检测 |
| 锁状态不可观测 | 无法知道等待数、超时数和死锁数 | `LockStats` + `Metrics.lock_*` 累计/实时指标 |

SQL 锁子句、`LOCK TABLE`、DML 自动意向锁、DDL 表/元数据锁与索引前缀范围/间隙锁（`TableRange`）全部接入同一 `LockManager`。

## 3 怎么做

### 3.1 锁模式与兼容矩阵

支持六种经典多粒度锁模式：

| 模式 | 含义 | 与谁相容 |
|---|---|---|
| S (`Shared`) | 读锁 | S、U、IS |
| U (`Update`) | 读并准备升级写 | S、IS |
| X (`Exclusive`) | 写锁 | 无 |
| IS (`IntentionShared`) | 准备在子节点加 S | 除 X 外都可 |
| IX (`IntentionExclusive`) | 准备在子节点加 X | IS、IX |
| SIX (`SharedIntentionExclusive`) | S + IX | 仅 IS |

`LockMode::combine` 把同一 owner 的多次请求合并为能覆盖二者的最弱模式（S+IX→SIX、S+X→X、IS+IX→IX 等）；无法用既有模式表示 `U+IX`（或 `SIX+U`）时保守提升为 `Exclusive`，避免丢掉 IX 让 `covers` 谎称已满足请求；`covers` 用 `self.combine(wanted)==self` 判断已经持有的锁是否已满足新请求（因此 `Update.covers(IntentionExclusive)` 为 false）。这样重入和锁升级都走同一条路径，并累计 `upgrades`。

### 3.2 资源与等待状态机

```text
LockManager
├─ resources: LockResource -> ResourceState
│    ├─ holders: txn_id -> LockMode
│    └─ waiters: FIFO VecDeque<Waiter { txn, mode }>
├─ grants: txn_id -> { LockResource -> LockMode }   // 释放/查询反向索引
├─ wait_for: txn_id -> Vec<txn_id>                  // wait-for 图
└─ counters: waits / timeouts / deadlocks / upgrades / conflict_rejects

try_acquire(txn, res, mode):
  如果已持有 covers(mode) -> 成功（重入）
  如果有其他 holder 与 mode 冲突 -> conflict_rejects += 1, Conflict
  如果 FIFO 队列有别人的 waiter -> Conflict（不插队）
  grant(txn,res,mode)：holders 合并模式，更新 grants

begin_wait(txn, res, mode):
  如果队首/空队列且 holders 相容 -> 直接 grant，返回 Acquired
  若需要新建 waiter：
      blockers = 冲突 holders + 直接前驱 waiter
      若 would_cycle(txn, blockers) -> deadlocks += 1, Deadlock
      入队尾部；waits += 1
  refresh_wait_for(res)：重建队内 wait_for 边
  返回 Waiting -> DB 在 Condvar 上等待

release_all(txn) / cancel_wait:
  删除 holder 或 waiter -> wake_ready 从队首按序授予相容请求
  -> 唤醒所有 DB 等待线程重试 -> 清理过期 wait_for
```

严格 FIFO 保证不会被后来者插队饿死：一个等待 X 的事务排在队首时，即使后来 S 与当前 holder 相容也要排在它后面，直到队首获授或取消。`try_acquire` 在队列非空（不含自己的旧 waiter）时拒绝插队；成功授予时会移除同一事务在该资源上的旧 waiter 避免遗留幽灵等待。`begin_wait` 对已入队事务修改请求模式时也会重新计算 blockers 并做环检测，升级若闭合 wait-for 环则返回 `Deadlock` 并移除该 waiter。`cancel_wait` 只有在确实移除 waiter 时才清理该事务的 `wait_for` 边（避免误清它正在别处排队的边）；`release_all` 在唤醒持有资源上的后继前先剥掉本事务残留的 waiter，防止释放过程中把旧 waiter 再次授予自己。

```

资源键与层级：

- `Row(Vec<u8>)`：原始行 key；`TableRow { table, key }`：SQL 表作用域行；`TableRange { table, start, end: Option<Vec<u8>> }`：同表半开区间（前缀转上界）；`Table(Vec<u8>)`：表级 S/X 与意向 IS/IX；`Metadata(Vec<u8>)`：目录/DDL 元数据。
- 行锁自动取表意向（S/U→IS、X→IX）；显式事务 DML 自动表 IX；`LOCK TABLE` 表 S/X；DDL 表 X + Metadata X。
- `conflict.rs` 的 `conflicting_holders` 同时检查精确资源、同表 `TableRow` 落入 `TableRange`、以及同表 `TableRange` 重叠且模式冲突；原始 `Row(key)` 与所有表的 `TableRow{table,key}`、`TableRange`（包含该 key）共享冲突平面（raw 无表上下文，保守全表匹配），因此 raw 写不会绕过表锁、表作用域锁也不会绕过 raw 锁。它还直接检查表↔子资源层级：子资源按其模式需要 IS/IX，直接 `acquire_resource_lock(TableRow/TableRange)` 即使忘记显式意向锁也会与冲突的 `Table` 持有者互斥；反向申请 `Table` 也扫描同表子锁。空/反向 `TableRange` 不包含任何 key，不与任何范围冲突。`Txn::upgrade_lock_for_write` / `upgrade_table_write_locks` 在写前把同事务持有的 raw/TableRow/TableRange 弱锁升级为 X；`Txn::set_in_table`/`delete_in_table` 自己在事务层取得表 IX，不再依赖 SQL 是否调用过 `begin_table_write`。SQL 二级索引等值 `FOR SHARE/UPDATE` 自动加共享前缀范围锁，阻止幻影插入/搬迁。

### 3.3 超时、阻塞与死锁

- `LockWait::NoWait`：只调用 `try_acquire`，失败即 `LockConflict`。
- `LockWait::Timeout(d)`：先对时长做上限保护（`MAX_LOCK_WAIT = 1 年`）并用 `Instant::checked_add` 求 `deadline`，调用 `Condvar::wait_timeout`；到点后 `cancel_wait + note_timeout` 并返回 `LockTimeout`，同时从等待队列和 wait-for 图清理，避免幽灵阻塞后继者。若等待线程睡醒时发现锁已被并发释放者授予（`held_mode` 已覆盖请求模式），优先返回成功，不把已授予的锁留成悬空 holder。
- `LockWait::Forever`：在 `Condvar` 上等待，不需要自旋或占用全局 DB 互斥锁（`wait` 会释放互斥锁）。
- 死锁：新 waiter 的 blockers 是“持有不兼容锁的其他事务”加上“FIFO 队列里的前驱 waiter”；从 blockers 沿 `wait_for` 做 DFS，若能回到自己就是环，返回 `Deadlock` 并且不入队。
- 锁与事务生命周期绑定：`Txn::commit/rollback/abort_active` 最终调用 `DB::unregister_txn`，其中 `LockManager::release_all` 释放该事务所有持有/等待的锁并 `notify_all`；savepoint 回滚不释放行锁（fail-safe 保留，直到事务结束）。

### 3.4 复杂度

| 操作 | 时间复杂度 | 说明 |
|---|---|---|
| `try_acquire` | 平均 O(holders + waiters) | `HashMap` 资源定位；冲突检查需扫描当前 holder / 队列 |
| `begin_wait` 入队 | O(blockers + 环 DFS O(V+E)) | V 为等待事务数，E 为 wait-for 边数 |
| `release_all` | O(该事务持有锁数 + 被唤醒等待数) | 反向索引 `grants` 避免全表扫描持有锁 |
| `wake_ready` | 每次授予 O(holders) | 按队列顺序循环授予相容队首 |
| 指标/查询 | O(1) 或 O(等待数) | `LockStats` 汇总；`held_mode` O(1) |

## 4 源码实现与数据结构

- **`LockMode`**（`locks/mode.rs`）：`compatible` 显式匹配六种模式的相容对；`combine` 把模式拆成 `(IS, IX, S, U, X)` 五布尔位做并集再映射回模式，统一支持重入/升级；`covers` 复用 `combine`。
- **`LockResource`**（`locks/resource.rs`）：`Row`、`Table`、`TableRow`、`TableRange`、`Metadata` 五个命名空间，避免行键与表名/目录名冲突；构造函数 `LockResource::row/table/table_row/table_range/table_prefix/metadata`。
- **`LockManager`**（`locks/manager.rs`，状态与冲突在 `locks/{state,conflict}.rs`）：`resources: HashMap<LockResource, ResourceState>` 保存每个资源的 `holders` 与 `waiters`；`grants: HashMap<u64, HashMap<LockResource, LockMode>>` 让释放事务时无需扫描全部资源；`wait_for: HashMap<u64, Vec<u64>>` 保存等待图。`refresh_wait_for` 在入队/授予/取消后重算每个 waiter 的直接阻塞者，保证死锁检测所见图与当前队列/持有者一致。
- **数据库集成**（`crates/furnacedb-kv/src/db/txn/` 与 `db/txn.rs` 门面）：`DbInner` 持有 `txns: TxnTracker`，结构字段在 `db/txn.rs`；`tracker.rs` 管活跃事务/近期写/唯一占位/锁统计，`commit.rs` 管冲突校验与原子提交，`lifecycle.rs` 提供 `DB::begin_transaction`（单次锁内固定快照 + 分配 id + 注册活跃事务），`locks.rs` 提供锁门面，`wait.rs` 负责 `Condvar` 等待循环与截止时间。`DB::acquire_resource_lock(resource, txn_id, mode, wait)` 在 `Mutex` 内尝试/入队，阻塞时通过 `lock_cv.wait/wait_timeout` 释放 DB 锁等待；`DB::unregister_txn` 通过 `TxnTracker::unregister` 调用 `locks.release_all`、清 `pending_unique`、裁剪冲突索引并 `notify_all`。旧 API `try_lock`/`locked_by_other` 通过 `LockMode::Exclusive` 保持兼容；`DB::held_locks(txn)` 暴露排序后的持锁表，供事务层做跨命名空间升级。`Metrics` 增加 `lock_waits/lock_timeouts/lock_deadlocks/lock_upgrades/lock_conflict_rejects/active_locks/lock_waiters`，`DB::lock_stats()` 返回实时快照。
- **SQL 自动提交也受锁约束**（`exec.rs` + `exec/lock.rs` + `select/lock.rs`）：所有变更语句在 autocommit 时由 `exec_stmt_autocommit` 开启隐式事务，`Sink` 只向 `Txn` 缓冲写入，禁止裸 `Batch` 绕过锁；表/行/范围/元数据锁策略集中在 `parse/lock.rs`（AST/等待策略）、`exec/lock.rs`（DDL/DML/LOCK TABLE 包装）和 `select/lock.rs`（FOR UPDATE/SHARE 校验与加锁）。
- **事务集成**（`crates/furnacedb-txn/src/locks.rs` + `locks/{row,table,write_checks}.rs`）：`row.rs` 保留 `lock`/`lock_mode`/`lock_shared`/`lock_exclusive`/`lock_shared_wait`/`held_lock_mode`；`table.rs` 提供 `lock_table`/`lock_metadata`/`lock_table_row`/`lock_table_range`/`lock_table_prefix` 与自动意向锁；`write_checks.rs` 负责写前冲突检查、跨命名空间升级，以及 `set_in_table`/`delete_in_table` 隐含的表 IX 保障。错误映射增加 `LockTimeout`/`Deadlock`，等待策略在 `Txn` 层只传透。
- **错误与指标**：`kv::Error::{LockTimeout,Deadlock}`、`txn::Error::{LockTimeout,Deadlock}`、`Metrics.lock_*`；冲突拒绝、等待、超时、死锁、升级都分别累计。

## 5 在本仓库的演进

- **旧行锁**：`DB.row_locks: HashMap<key, txn_id>` + `try_lock`/`locked_by_other` 只支持排他 NOWAIT，SQL `SELECT ... FOR UPDATE` 通过 `Txn::lock` 使用它，等待只能靠应用重试。
- **锁管理器 `e0e82de`**：新增独立模块 `furnacedb-kv::locks`，引入六种锁模式、资源层级键、FIFO 等待队列、`Condvar` 超时等待、wait-for 死锁检测、锁生命周期释放与指标；`Txn` 增加共享/阻塞/超时接口，旧 `try_lock`/`Txn::lock` 语义保持不变。
- **SQL 锁子句 `84e7d5c`**：`FOR SHARE`/`FOR UPDATE` 接入 S/X 模式与 `NOWAIT`/`WAIT n`/`WAIT FOREVER`/`SKIP LOCKED`；共享锁写入时升级 X。
- **表/意向/元数据锁 `8f91474`**：新增 `TableRow{table,key}` 资源与 `LOCK TABLE name IN SHARE|EXCLUSIVE MODE`；`Txn::lock_table/lock_metadata/lock_table_row/set_in_table/delete_in_table`；SQL 显式事务 DML 自动表 IX、`FOR ...` 自动表 IS/IX + TableRow、DDL 自动表 X + Metadata X。
- **范围/间隙锁 `4bc87dc`**：新增 `TableRange` 资源与 `Txn::lock_table_range/lock_table_prefix`；`LockManager::conflicting_holders` 检查跨资源点-范围与范围重叠；索引等值 `FOR SHARE/UPDATE` 自动锁前缀阻止幻影。
- **锁层级重构与并发收口 `947bb76`**：`locks.rs` 拆为 `mode/resource/policy/state/conflict/manager/tests`，`db/txn.rs` 拆为 `tracker/commit/lifecycle/locks/wait/tests`，`txn/locks.rs` 拆为 `row/table/write_checks/tests`，SQL 锁逻辑拆到 `parse/lock.rs`、`parse/parser/lock.rs`、`exec/lock.rs`、`select/lock.rs`；修复 `cancel_wait` 误清无关 wait-for 边、`release_all` 残留自身 waiter、表↔子资源层级绕过、等待超时与并发授予竞态、`Instant` 溢出、`Txn::set_in_table` 缺表意向锁、快照与活跃事务登记非原子、唯一约束快照竞态，并让 SQL autocommit DDL/DML 走隐式事务。测试基线 **530 passed**。

## 6 动手玩

```sh
# 锁模式与锁管理器单测
cargo test -p furnacedb-kv --lib locks::tests::lock_mode_compatibility_and_combination
cargo test -p furnacedb-kv --lib locks::tests::lock_manager_shared_exclusive_and_upgrade
cargo test -p furnacedb-kv --lib locks::tests::lock_manager_fifo_fairness_and_timeout_cleanup
cargo test -p furnacedb-kv --lib locks::tests::lock_manager_wait_queue_and_deadlock_graph
# 事务级共享/升级、等待唤醒、超时清理、死锁检测
cargo test -p furnacedb-txn --lib txn_shared_exclusive_locks_and_upgrade
cargo test -p furnacedb-txn --lib txn_lock_wait_wakes_on_release_and_timeout_is_clean
cargo test -p furnacedb-txn --lib txn_lock_deadlock_detected_via_wait_for_graph
# SQL 锁子句
cargo test -p furnacedb-sql --lib sql_select_lock_clause_parser
cargo test -p furnacedb-sql --lib sql_for_share_shared_locks_and_upgrade
cargo test -p furnacedb-sql --lib sql_lock_wait_timeout_and_skip_locked
# 表/意向/元数据锁
cargo test -p furnacedb-sql --lib sql_lock_table_parser
cargo test -p furnacedb-sql --lib sql_lock_table_modes_and_hierarchy
cargo test -p furnacedb-sql --lib sql_lock_table_wait_timeout_and_ddl_locks
cargo test -p furnacedb-txn --lib txn_table_row_and_metadata_lock_hierarchy
# 范围/间隙锁
cargo test -p furnacedb-kv --lib locks::tests::lock_manager_table_range_and_point_conflicts
cargo test -p furnacedb-txn --lib txn_table_range_prefix_locks_conflict_with_rows
cargo test -p furnacedb-sql --lib sql_index_prefix_range_lock_blocks_phantom_inserts
```

小实验（两个事务等待和死锁）：

```rust
use furnacedb_kv::{DB, LockWait, Options};
use furnacedb_txn::{Error, Txn};

let db = DB::open("/tmp/lock-demo", Options::for_tests()).unwrap();
let mut t1 = Txn::begin(&db).unwrap();
let mut t2 = Txn::begin(&db).unwrap();
t1.lock(b"a").unwrap();
t2.lock(b"b").unwrap();
// 在第二个线程执行 t2.lock_exclusive(b"a", LockWait::Forever)；
// 主线程 t1.lock_exclusive(b"b", LockWait::Forever) 会立即得到 Error::Deadlock。
assert_eq!(db.lock_stats().deadlocks, 1);
```

## 7 自测 3 问

1. **问：为什么 S 和 U 相容，而 U 和 U 不相容？**
   <details><summary>答案</summary>更新锁代表“已经读过、准备升级为写锁”。读者（S）与一个更新者（U）可以共存；两个事务同时持 U 时各自都想升级 X，会形成升级死锁/竞争，因此 U 与 U、IX、SIX、X 冲突。U 只是中间态，升级结果由 `combine` 决定；U 与 IX 同时需要时无既有模式可无损表示，保守合并成 X（Exclusive），绝不会丢掉 IX 造成冲突检查漏判。</details>

2. **问：等待中的事务怎么不会阻塞整个数据库？**
   <details><summary>答案</summary>`Condvar::wait/wait_timeout` 在睡眠时原子释放底层 `Mutex<DbInner>`，其他读写/提交仍可拿锁；只有该资源释放或超时/关闭时线程被唤醒，重新获取 DB 锁检查队列并授予。等待事务本身不持有 DB 互斥锁。</details>

3. **问：死锁检测为什么要包含 FIFO 队列里的前驱 waiter，而不只看 holder？**
   <details><summary>答案</summary>严格 FIFO 下，后面的事务除了被当前 holder 挡住，还受前驱 waiter 的排队顺序约束；只看 holder 可能漏掉“持有 A 的事务排在等 B 的队列后面，而 B 又被等 A 的事务占据”的环。因此 `blockers_for` 同时加入冲突 holder 和直接前驱 waiter，`wait_for` 图才能完整反映实际等待关系。</details>

## 8 误区与边界

- **误区“锁冲突一定等于错误”**：默认 `Txn::lock`/`try_lock` 仍是 NOWAIT 保持兼容；需要排队时显式用 `LockWait::Timeout`/`Forever`，超时返回 `LockTimeout`，死锁返回 `Deadlock`。
- **误区“锁表持久化在磁盘上”**：所有锁与等待队列都是进程内易失状态，进程崩溃/重启自动丢失；锁不是跨进程文件锁，也没有 lease/fencing。
- **边界**：一个事务同时只发起一次阻塞等待（`Txn` 由单线程独占使用）；行/表/意向/元数据与范围锁均已接入；自动范围锁只在二级索引等值前缀扫描时获取；自动提交变更语句现在通过隐式事务参与锁与唯一占位，纯 `SELECT` 仍是无锁快照读；跨资源等待依赖 `notify_all` 重试。
- **延伸阅读**：[MVCC 事务数据结构](../.data-structures/lock-manager.md)、[快照隔离](txn-si.md)、[核心设计手记](../.commit/e0e82de-lock-manager-core.md)、[SQL 锁子句手记](../.commit/84e7d5c-sql-lock-clauses.md)、[表/元数据锁手记](../.commit/8f91474-table-metadata-locks.md)、[范围/间隙锁手记](../.commit/4bc87dc-gap-range-locks.md)。
