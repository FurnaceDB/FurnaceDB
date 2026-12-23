# 给索引前缀装上范围锁：TableRange、点↔范围冲突与防幻影插入

> 提交：`4bc87dc` —— `LockResource` 新增 `TableRange { table, start, end }` 与 `prefix_successor`；`Txn` 新增 `lock_table_range` / `lock_table_prefix`；`LockManager::conflicting_holders` 支持同表点-范围包含与范围-范围重叠冲突；SQL 二级索引等值 `FOR SHARE/UPDATE` 自动加共享前缀范围锁；新增范围冲突与防幻影子测试。

## 为什么做

表和行锁解决了粒度与意向问题，但仍有**幻影（phantom）**窗口：事务按二级索引等值（例如 `WHERE grp = 10`）执行 `SELECT ... FOR UPDATE`，只锁住当前命中的 row key；并发事务随后 `INSERT (id=3, grp=10)`，新行 row key 不在旧锁集合里，只要不违反唯一索引就能插入。即便行锁与表意向锁正确，事务重读同一范围仍会多出一行。需要在索引前缀这个**范围**上加锁，与写入该范围内索引键的 DML 冲突。

## 方案选择

- **采用：`TableRange { table, start, end: Option<Vec<u8>> }` 半开区间 + 共享范围锁**。前缀 `p` 转为 `[p, prefix_successor(p))`（末尾连续 0xFF 进位；全 0xFF 或空前缀上界无界）。二级索引等值前缀扫描在当前行锁之前加 `LockMode::Shared` 的范围锁：
  - `TableRow{table,key}` 若 key 落在同表 `TableRange` 且模式不兼容（如范围 S vs 行 X）即冲突；
  - 两个同表 `TableRange` 区间重叠且模式不兼容即冲突；
  - 两个事务都可持有范围 S（都读同一索引前缀不互斥），插入/更新写索引键需要行/键 X，故被范围 S 挡住；
  - 范围锁仍自动先取表 IS，保持与既有表锁/意向锁兼容矩阵一致。
- **否决：给查询加整表 X 锁**。会阻塞无关分组插入/更新，并发度极差；范围锁只锁索引前缀。
- **否决：只依赖 SQL 层扫描前记录读集、提交 OCC 验证**。可在提交时发现幻影并 abort，但 `FOR UPDATE` 的锁定读语义应让冲突在插入语句处显式 `LockConflict`，也与其他写锁错误一致；且 OCC 读集是另一条严格可串行化路径，不与锁定读混用。
- **否决：把范围锁编码成多个单点哨兵 key**。无界区间和前缀会膨胀、边界 key 需要构造非法字节、无法表达任意区间；显式范围资源配合重叠检查更直接。
- **兼容性取舍**：只在二级索引等值前缀扫描时自动加范围锁；全表扫描（主键 WHERE 或非索引条件）不额外加范围锁，否则像主键 `WHERE id=2` 这样精确行锁会被表级范围 S 与无关行 X 误冲突，破坏既有 `SELECT FOR UPDATE` 测试和并发。无显式事务自动提交路径不变。

## 关键机制

- **前缀上界** `prefix_successor(prefix)`：从尾部弹出字节，遇到非 `0xFF` 则加一并返回前缀；全为 `0xFF`（或空串）返回 `None` 表示无上界。
- **`LockManager::conflicting_holders(txn, resource, mode)`**：在精确资源 holder 之外，若 `resource` 是 `TableRow`，扫描同表 `TableRange` 是否包含该 key；若是 `TableRange`，扫描同表 `TableRow` 是否落入区间、以及同表其他 `TableRange` 是否重叠。返回其他事务中与 `mode` 不兼容的 holder id，供 `conflicts_with_other`/`try_acquire`/`begin_wait`/`blockers_for`/`wake_ready` 共用。
- **跨资源唤醒与死锁**：释放 `TableRow` 后，等待 `TableRange` 的事务由 DB `notify_all` 唤醒，重新 `begin_wait` 时跨资源检查通过即授予；`blockers_for` 把跨资源冲突 holder 加入 `wait_for` 边，`would_cycle` 仍能检测环路。等待队列 fairness 仍按同一资源 FIFO，跨资源队列无独立公平栅栏（已在文档声明）。
- **SQL 集成**：`bind_table` 在单表无 JOIN 且有锁子句、且 `plan_table_use` 选中等值索引前缀时记录 `BoundTable.lock_range = index_prefix(table, def, prefix)`；`project` 验证锁子句后在行循环前调用 `Txn::lock_table_prefix(table, prefix, LockMode::Shared, wait)`；若 `SKIP LOCKED` 遇到范围冲突则跳过整批行。随后仍逐行获取 `TableRow` S/X 锁；DML 的 `Sink::for_table` 通过 `set_in_table`/`locked_by_other_in_table` 检查范围冲突并返回 `LockConflict`。
- **指标/错误**：沿用 `Metrics` 锁指标与 `LockConflict`/`LockTimeout`/`Deadlock` 映射，无新增编码/持久化格式。

## 过程中抓到的 bug / 边界

- **范围扫描误伤全表**：最初考虑对全表扫描加 `row_prefix` 范围 S，会使主键条件 `WHERE id=1 FOR UPDATE` 与另一事务锁 `id=2` 冲突（范围 S 与行 X 冲突），破坏既有 `sql_select_for_update_locks_rows`。改为只在二级索引等值前缀计划时加范围锁，主键/全表仍按行锁；既有测试保持通过。
- **冲突检查需要覆盖所有入口**：只改 `try_acquire` 会让等待路径/写检查绕过范围；实现 `conflicting_holders` 后统一接入 `try_acquire`、`begin_wait`、`blockers_for`、`wake_ready`、`conflicts_with_other`，确保等待超时、死锁图和 DML 写检查都能看到点-范围/范围-范围冲突。
- **空区间校验**：`lock_table_range` 对 `start >= end` 返回 `kv::Error::EmptyRange`，避免构造永不匹配却占资源的空区间；空前缀/全 0xFF 前缀合法映射到无上界范围。
- **范围锁与行锁组合**：范围锁自动取表 IS，行 X 自动取表 IX；两者同一事务持有不冲突，另一事务范围 S 与已有行 X 在 `TableRow`/`TableRange` 跨资源检查处拒绝，测试覆盖 `point in range`、`range overlaps`、释放后重新获取与等待超时。

## 验证矩阵

- `cargo test --workspace --offline`：**461 passed / 0 failed / 0 ignored**（在 458 基础上 +3 测试：`lock_manager_table_range_and_point_conflicts`、`txn_table_range_prefix_locks_conflict_with_rows`、`sql_index_prefix_range_lock_blocks_phantom_inserts`）。
- 定向测试覆盖：点键在/不在前缀、范围重叠、范围 X 冲突、等待超时、SQL 索引等值 `FOR UPDATE` 阻止同组 INSERT 和 UPDATE 搬迁、其他组插入成功、事务结束释放后插入成功。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline`、严格 rustdoc 通过；文档相对链接检查通过。
- 文档：更新 `.algorithms/{lock-manager,sql}.md`、`.data-structures/lock-manager.md`、README/地图/docs25/docs README；新增本手记。

## 诚实声明

- 范围/间隙锁只在二级索引等值前缀计划时自动获取；非等值范围查询、全表扫描和 `OR` 分支仍按行锁/MVCC 处理，不保证无索引谓词的幻影保护。
- 范围锁是表内 `TableRange`，仍为进程内易失锁；没有锁升级阈值、谓词锁与跨进程文件锁。
- 普通 MVCC 快照读不加范围锁、不被表/范围锁阻塞；自动提交语句仍走单批路径。不改变任何存储/索引键字节编码。
