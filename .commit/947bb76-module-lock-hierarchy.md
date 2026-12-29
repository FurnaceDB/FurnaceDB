# 跨 crate 锁与事务层级重构：模块边界收口与并发语义修复

> 提交：`947bb76` —— 在合并 #21–#39（含锁管理器、SQL 锁子句、表/元数据/间隙锁、锁语义修复及后续架构 PR）之后，按“先重组层级、再修并发漏洞”的原则做一次贯穿 KV → Txn → SQL 的锁/事务架构整理。工作区测试 **521 → 530 passed**（KV 167、SQL 97、Txn 33）。

## 目标与层级设计

此前锁逻辑分散在多个大文件和跨层调用点：`kv/src/locks.rs` 900 行同时放类型、冲突扫描、等待队列、死锁图和测试；`kv/src/db/txn.rs` 同时放事务簿记、提交校验、锁门面与 `Condvar` 等待循环；`txn/src/locks.rs` 混合行/表/写前检查；SQL 的锁 AST、解析、加锁执行又散在 `parse.rs`、`parse/parser.rs`、`exec/table.rs`、`select/project.rs`。这次把每一层按“门面只做重导出/装配，内部按职责拆子模块，测试独立”统一：

| crate | 门面 | 新增子模块 |
|---|---|---|
| `furnacedb-kv` | `locks.rs` | `locks/{mode,resource,policy,state,conflict,manager,tests}.rs` |
| `furnacedb-kv` | `db/txn.rs` | `db/txn/{tracker,commit,lifecycle,locks,wait,tests}.rs` |
| `furnacedb-txn` | `locks.rs` | `locks/{row,table,write_checks,tests}.rs` |
| `furnacedb-sql` | `parse.rs` / `parse/parser.rs` | `parse/lock.rs`、`parse/parser/lock.rs` |
| `furnacedb-sql` | `exec.rs` | `exec/lock.rs`（原 `exec/table.rs` 中的锁包装迁出） |
| `furnacedb-sql` | `select.rs` | `select/lock.rs`（原 `select/project.rs` 的锁校验/加锁逻辑迁出） |

公开路径与公开符号保持兼容：`furnacedb_kv::{LockMode, LockResource, LockWait, LockManager, ...}`、`DB::acquire_resource_lock/begin_transaction/...`、`furnacedb_txn::Txn::lock*`、SQL AST 类型均经门面重导出；测试模块路径变为各自子模块的 `tests`，测试名不变或明确重命名。

## 同步修复的并发/安全问题

1. **等待取消误删 wait-for 边**：`LockManager::cancel_wait` 即使未在目标资源找到 waiter 也会 `wait_for.remove(txn)`，可能抹掉该事务在另一资源等待的死锁检测边；改为只有真正移除 waiter 时才清边并 `wake_ready/refresh`。
2. **释放时残留自身 waiter 可被重新授予**：`release_all` 在释放持有资源后先 `wake_ready`，再在第二遍清理该事务 waiter；现在先在每个持有资源上剥掉自己的 waiter 并清 `wait_for` 边，再唤醒后继，保证事务释放后不出现在任何 `grants/queue/wait_for`。
3. **直接子资源绕过表层锁**：`LockManager` 现在在 `conflict.rs` 直接检查表↔`TableRow`/`TableRange` 的意向层级：直接对子资源加锁即使没先拿 IS/IX 也会与冲突的 `Table` holder 互斥；反向申请 `Table` 也会扫描同表子锁。空/反向 `TableRange` 定义为不包含 key，不与任何范围重叠。
4. **`Txn::set_in_table`/`delete_in_table` 缺表 IX**：表意向锁从 SQL 层职责下沉到事务锁层，调用方直接使用 `Txn` API 也不会写出绕过 `LOCK TABLE` 的表行；`ensure_table_write_intent` 幂等、NoWait、fail-fast。
5. **等待超时与并发授予竞态**：`Condvar::wait_timeout` 醒来时若锁已在睡眠期间被授予，旧代码会 `cancel_wait`（返回 false）后返回 `LockTimeout`，留下已授予的 holder。`db/txn/wait.rs` 现先检查 `held_mode` 是否覆盖请求模式，已授予则返回成功；否则才取消并记超时。
6. **等待时长溢出**：`LockWait::Timeout(Duration)` 用 `Instant::checked_add(min(d, 1 年))` 计算 deadline，恶意 SQL `WAIT <u64::MAX>` 不再可能触发 `Instant` 加法 panic；不可表示时返回 `Error::InvalidOptions`。
7. **快照与活跃事务登记非原子**：`Txn::begin` 原分两步 `new_snapshot()` + `register_txn()`；并发 commit 可在两步间应用并以空活跃集裁剪 `recent_writes`，使一个持旧快照的事务漏掉冲突。新增 `DB::begin_transaction()` 在单次 DB 锁内完成固定快照、分配 id、注册活跃事务与安装释放钩子；`Txn::begin` 改走该入口。
8. **唯一索引并发双成功**：`pending_unique` 只约束同时活跃的 owner；先提交者释放占座后，后提交者可能以旧快照扫描不到新索引条目、又成功 claim 占座，最终提交重复唯一值。`Txn` 新增 `unique_prefixes`，`register_unique` 成功后记录前缀并在提交请求中并入 `read_prefixes` 检查近期写；savepoint 快照/回滚同步恢复该集合（避免回滚掉落的唯一写留下伪依赖）。新增竞态回归测试。
9. **SQL autocommit 绕过锁/唯一占位**：此前 autocommit DDL/DML 直接组装 `kv::Batch` 调 `DB::apply`，不取表 IX、唯一占位或无锁门面，导致 `LOCK TABLE`、`FOR UPDATE` 行锁与并发唯一插入对自动提交语句失效。`SQL::exec_stmt_autocommit` 为所有 DDML（`CreateTable/DropTable/Insert/Update/Delete/CreateIndex/CreateVectorIndex/Reindex/DropIndex`）在 autocommit 时开启隐式事务，显式事务内沿用外层；`Sink::apply` 移除裸 Batch 旁路，无事务状态直接 `InternalError`。因此 autocommit 现在同样遵守锁、schema 校验与唯一依赖（`LOCK TABLE` 仍要求显式事务，纯 `SELECT` 仍是无锁快照读）。

## 回归测试（新增 9 个）

- KV locks：`lock_manager_direct_table_and_child_conflicts`、`cancel_wait_on_unrelated_resource_preserves_wait_for_edges`、`empty_table_range_conflicts_with_no_other_range`。
- KV txn wait：`timeout_paths_are_overflow_safe_and_prefer_concurrent_grants`（deadline 上限与并发授予优先逻辑）。
- Txn locks：`txn_set_in_table_owns_table_intent_and_respects_shared_table_locks`。
- SQL：`sql_autocommit_dml_respects_explicit_table_and_row_locks`、`sql_autocommit_ddl_respects_explicit_table_locks`、`sql_autocommit_unique_claims_serialize_concurrent_inserts`、`sql_unique_claim_released_before_commit_still_conflicts_with_stale_snapshot`。
- 原测试调整：DDL/REINDEX 与并发写从“靠 fence/MVCC 事后冲突”改为由表 X 锁即时 `LockConflict`（`ddl_table_locks_block_concurrent_autocommit_and_explicit_writers`、`vector_index_reindex_table_lock_blocks_concurrent_writer`、`sql_transaction_schema_lock_conflict_and_clean_retry`）；锁相关测试从 `txn/tests.rs` 移到 `txn/locks/tests.rs`，共享的 `TestDb`/`open_test_db`/`must_get` helper 对 crate 内测试可见。

## 文档同步

`docs/26-架构分层与职责边界.md` 更新 KV/Txn/SQL 模块表与请求路径；`.algorithms/{lock-manager,txn-si,strict-serializability,vector-search}.md`、`.data-structures/{lock-manager,mvcc-txn,secondary-index,vector-index}.md` 更新源码锚点、并发/超时/唯一性语义与 `947bb76` 演进记录；README/地图计数统一更新为 **530**；本手记记录取舍与诚实边界。

## 诚实声明与后续边界

- 锁仍是**进程内易失表**：不提供跨进程文件锁、持久化 lease 或 fencing token；崩溃重启即清空。
- 等待策略仍由调用方指定上限；`MAX_LOCK_WAIT` 只做 1 年防溢出钳制，不是自动死锁牺牲者或全局锁超时策略；死锁仍在入队环检测时 fail-fast，不自动选择牺牲者重试。
- 自动提交 DDL/DML 的并发行为变得更严格：过去依赖 MVCC/fence 事后 `WriteConflict` 的场景现在可能在语句开始时直接 `LockConflict`；这是为了统一锁语义与唯一性保障，已同步更新测试与文档。
- `unique_prefixes` 复用 `read_prefixes` 提交通道，因此在保存点之前成功登记的唯一依赖仍按 fail-safe 保留；savepoint 回滚只恢复 `unique_prefixes` 集合本身与待处理占位，不恢复 `schema_seen`/read_keys/row_fences/行锁。
- 本次层级整理覆盖锁/事务贯穿的所有文件与相关模块；其它非锁大文件（如 SQL parser/value、KV manifest 等）不在本提交中做机械拆分，后续如需统一“单文件上限/测试外置”可沿同一门面模式单独推进。
