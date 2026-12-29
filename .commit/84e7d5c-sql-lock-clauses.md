# 把锁模式接到 SQL：共享读、等待策略与 SKIP LOCKED

> 提交：`84e7d5c` —— 新增 `SelectLock/SelectLockStrength/SelectLockWait` AST 与解析；`select.rs` 把 `FOR SHARE`/`FOR UPDATE` 映射到 `LockMode::Shared/Exclusive` 与 `LockWait`；`error.rs` 增加 SQL `LockTimeout/Deadlock`；`Txn::set/delete/merge` 在已有弱锁时升级 X；新增 3 个 SQL 回归测试。

## 为什么做

锁管理器已有 S/U/X/IS/IX/SIX 与等待/超时/死锁能力，但 SQL 层只有解析 `FOR UPDATE` 并固定调用 NOWAIT `Txn::lock`：读锁共享、阻塞等待、跳过已锁行都没有 SQL 入口。本 PR 是锁体系的“SQL 锁语言”维度，不改存储与锁核心，只把锁策略暴露给查询执行器并补齐行锁升级语义。

## 方案选择

- **采用：AST 显式 `SelectLock { strength, wait }` + 保留 `for_update` 兼容布尔值**。旧测试/调用方读 `sel.for_update` 不变；新代码读 `sel.lock`。语法为：
  - `FOR UPDATE` / `FOR SHARE`
  - 默认 `NOWAIT`（保持旧 `FOR UPDATE` 立即 `LockConflict` 的语义）
  - `NOWAIT` 显式写法
  - `WAIT <毫秒>`（`TimeoutMillis(u64)`）
  - `WAIT FOREVER`（`Forever`）
  - `SKIP LOCKED`（获取失败的整行不进入结果集）
- **否决：把默认 `FOR UPDATE` 改成阻塞等待**。旧行为是 NOWAIT，改成阻塞会挂住既有单线程测试/调用；选择显式 `WAIT` 才等待，并保留 NOWAIT 兼容。
- **否决：直接在 parser 里调用锁管理器**。AST 解析必须保持纯函数、可序列化比较与测试友好；`SelectLock` 保存在 AST，执行阶段才在 `SELECT` 投影前按行调用 `Txn::lock_mode`。
- **采用：`SKIP LOCKED` 跳过整行结果**。如果只跳过加锁仍返回该行，调用方会拿到未加锁的行用于后续 RMW，违背跳过语义；当前在 projection 阶段遇到 `LockConflict` 时 `continue` 跳过该行。注意沿用 pre-LIMIT 超集加锁，LIMIT 仍可能裁掉已锁行。
- **采用：共享锁持有者在同一事务写入时自动升级 X**。`Txn::set/delete/merge` 在 `check_write_lock` 后检查 `held_lock_mode`，若已有 S/U 等较弱锁则 `acquire_lock(Exclusive, NoWait)`；没有显式锁的写事务仍保持旧乐观写行为（避免破坏 first-committer-wins 的提交时冲突测试）。

## 关键机制

- **解析**（`crates/furnacedb-sql/src/parse.rs`）：`FOR` 后接受 `UPDATE` 或未引号标识符 `share`（大小写折叠）；之后可选 `NOWAIT`、`SKIP LOCKED`、`WAIT FOREVER`、`WAIT <无符号整数>`，默认 `NoWait`。`SelectLock` 随 `Select` 导出，`select.for_update = lock.is_some()`。
- **执行**（`select.rs`）：`exec_select` 解析出 `LockTarget { table, pk, spec }`，仍要求显式事务、单表、无 `DISTINCT`/聚合/连接；在行投影循环中对 `row_key(table,pk)` 调用 `Txn::lock_mode`：
  - Update → `LockMode::Exclusive`，Share → `LockMode::Shared`；
  - NoWait/SkipLocked → `LockWait::NoWait`；Forever → `LockWait::Forever`；TimeoutMillis → `Timeout(Duration::from_millis)`；
  - `SkipLocked` 且返回 `LockConflict` 时跳过当前行，其余错误经 `translate_txn_err` 映射。
- **错误**：`sql::Error` 增加 `LockTimeout`/`Deadlock`；`translate_txn_err` 与 `exec.rs::map_kv_lock_err` 对应映射 `txn::Error`/`kv::Error` 新变体。
- **指标**：SQL 等待/超时/死锁仍由 `DB` 的锁管理器统计到 `Metrics.lock_*`；无需 SQL 侧重复计数。

## 过程中抓到的 bug / 边界

- **升级缺口**：`FOR SHARE` 后同事务 `UPDATE` 只走 `check_write_lock` 看其他 holder，会放任自己持有 S 而缓冲写；修法是新增 `upgrade_lock_for_write`，有自有弱锁时升级 X，其他 S 持有者下立刻 `LockConflict`，随后 SQL 回归验证“s2 ROLLBACK 后 s1 UPDATE 成功升级并提交”。
- **顺序**：锁获取必须在 projection 求值之前，这样表达式除零/类型错误不会在拿到锁后才发现；目前仍在 WHERE 之后、LIMIT 之前，沿袭 pre-LIMIT 超集。
- **兼容**：保留 `Select.for_update` 字段并令其等于 `lock.is_some()`；`plan_vector_use` 同时检查两个字段，避免旧字段遗漏导致带锁查询走 IVF 路径。
- **错误解析**：`FOR DELETE`、`FOR UPDATE SKIP`、`FOR UPDATE WAIT -1` 都返回 `UnexpectedToken`，已加入 `sql_select_lock_clause_parser`。

## 验证矩阵

- `cargo test --workspace --offline`：**454 passed / 0 failed / 0 ignored**（在 451 基础上新增 3 个 SQL 测试）。
- 定向：`sql_select_lock_clause_parser`、`sql_for_share_shared_locks_and_upgrade`、`sql_lock_wait_timeout_and_skip_locked`；旧回归 `sql_select_for_update_locks_rows`、`sql_for_update_restrictions` 全过。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline`、严格 rustdoc 通过。
- 文档：更新 `.algorithms/sql.md`、`.algorithms/lock-manager.md`、README、地图与 docs25/docs README；新增本手记。

## 诚实声明

- SQL 只暴露 `FOR UPDATE`（X）与 `FOR SHARE`（S）；`LockMode::Update`（U）等更细语法（如 `FOR NO KEY UPDATE`）和表级 `LOCK TABLE` 留给后续独立维度。
- `WAIT n` 的单位是毫秒，不是 SQL 标准秒；`WAIT FOREVER` 可被数据库 `close`/取消/死锁检测中断。
- 自动升级只针对“事务已持有该行弱锁”的情形；未显式加锁的普通写仍走既有 MVCC/FCW 提交冲突模型，不自动长期持有 X 行锁。
