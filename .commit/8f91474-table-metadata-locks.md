# 把锁扩到表和元数据：意向锁、TableRow 与 `LOCK TABLE`

> 提交：`8f91474` —— `LockResource` 增加 `TableRow { table, key }`；`Txn` 新增 `lock_table`/`lock_table_row`/`lock_metadata`/`set_in_table`/`delete_in_table`/`held_table_row_lock_mode`；SQL 增加 `LOCK TABLE ... IN SHARE|EXCLUSIVE MODE [wait]`、DML 自动表 IX、`FOR SHARE/UPDATE` 自动表 IS/IX + `TableRow`、DDL 自动表 X + Metadata X；同步更新并发 DDL/DML 测试。

## 为什么做

前两个 PR 只有行级锁与 SQL 行锁子句：不同行锁互不感知，也没有“锁整张表/改 schema”的表达。真实数据库需要多层粒度：表级 S/X、行级 S/X、用于声明“准备锁下层”的 IS/IX/SIX 意向锁，以及区分表数据锁与目录元数据的 Metadata 资源；否则 `LOCK TABLE`/DDL 无法与并发 DML/行锁协调。

## 方案选择

- **采用：表作用域行资源 `TableRow{table,key}` + 自动表意向锁**。`Txn::lock_table_row` 先按行模式申请表意向（S/U→IS，X→IX），再申请 `TableRow`。已有兼容矩阵直接表达层级：表 S 与表 IS 相容、与 IX 冲突；表 IX 与 IX 相容，所以不同行可并发 X；同一 `TableRow` 仍按行模式互斥；表 X 阻断所有行锁。DDL 在显式事务中申请 `Table` X + `Metadata` X；Metadata 独立资源用于并发建表/DDL 协调。
- **否决：用原始 `Row(key)` 当 SQL 行锁并让表锁扫描所有行资源**。表锁查/冲突需要扫描所有行且无法区分表名边界；`TableRow{table,key}` 让锁表保持 O(1) 定位并明确归属。
- **否决：表 X 只锁表面资源、不约束行锁**。这样 `LOCK TABLE EXCLUSIVE` 拦不住已持有或随后申请的行锁，语义虚假；自动意向锁让兼容矩阵自然传播。
- **否决：普通 `SELECT` 也申请表意向锁**。本仓默认走 MVCC 快照读，表锁只保护加锁读和写路径（DML 的 IX、`FOR UPDATE` 的 IX、`FOR SHARE` 的 IS）；否则表 S 会阻塞快照读，偏离现有 MVCC 并发语义。文档明确这一边界。
- **兼容处理**：显式事务 DML 的 `Sink::for_table` 通过 `set_in_table/delete_in_table` 检查 scoped 行锁；无显式事务的自动提交 DML 仍走单批 `DB::apply`（表锁/行锁为显式事务体系），既有自动提交测试与崩溃原子性不变。

## 关键机制

- **层级锁**：`LockResource::{Table,TableRow,Metadata}`；`LockMode` 兼容表决定 S/IS/IX/SIX/X 的组合；`Txn::lock_table`、`lock_metadata` 直接封装 `DB::acquire_resource_lock`；`lock_table_row` 自动取表意向并把 row 锁放进 `TableRow{table,key}`。
- **SQL DML 自动锁**：`exec_insert/update/delete` 在显式事务中先 `begin_table_write`（表 IX NOWAIT），`Sink::for_table(table)` 写入时走 `Txn::set_in_table/delete_in_table`：先查 `TableRow`/原始行锁冲突，若自己持有 S/U 则先升级 X（升级同时需要表 IX）。自动提交路径不变。
- **SQL `LOCK TABLE`**：解析 `LOCK TABLE name [IN] {SHARE|EXCLUSIVE} MODE [NOWAIT|WAIT <ms>|WAIT FOREVER]`，要求显式事务且表存在；`SHARE→Table S`、`EXCLUSIVE→Table X`；`exec_stmt` 路由 `Stmt::LockTable`，DB 锁在提交/回滚/`Drop` 时由 `unregister_txn → release_all` 释放。
- **DDL 自动锁**：显式事务内 `CREATE TABLE` 申请 `Metadata(name) X`；`DROP TABLE`/`CREATE INDEX`/`CREATE VECTOR INDEX`/`REINDEX`/`DROP INDEX` 申请 `Metadata` X + `Table` X（均 NOAWAI），随后才执行加载/回填/写目录；DDL 持锁期间并发显式 DML/`FOR UPDATE` 申请 IX 或表 S/X 立即 `LockConflict`。
- **`FOR SHARE/UPDATE`**：`select.rs` 改用 `Txn::lock_table_row(table, row_key, mode, wait)`，因此原先的行锁测试现在同时验证表 IS/IX 意向；`SKIP LOCKED` 跳过锁定失败的行。
- **锁资源释放**：`DB::unregister_txn` 仍调用 `LockManager::release_all(id)`，同时清理表、TableRow、Metadata 与等待队列；`DB::close` 清空并唤醒。

## 过程中抓到的 bug / 行为调整

- **行锁隔离遗漏**：SQL DML 原先写原始 `Row(key)`，`FOR SHARE/UPDATE` 改用 `TableRow` 后若 DML 不感知会互不冲突；新增 `locked_by_other_in_table` 同时检查 raw/scoped 行锁，`set_in_table/delete_in_table` 升级已有 S/U 锁，SQL 共享/升级测试保持通过。
- **表意向自动获取的顺序**：`lock_table_row` 先取表意向再取行锁，避免拿到行锁后因表 X 冲突而回滚行锁；表锁超时/死锁通过同一 `Condvar` 等待路径。
- **DDL 测试语义变化**：原先 `DROP TABLE` 事务与后续显式 `INSERT` 的冲突推迟到 `COMMIT`（`WriteConflict`）；现在表 X 锁在 `DROP TABLE` 语句即获取，并发显式 `INSERT`/DDL 在语句处 `LockConflict`。更新 `txn_row_bearing_ddl_conflicts_with_concurrent_writes` 并新增 `sql_lock_table_*` / `txn_table_row_and_metadata_lock_hierarchy` 覆盖新语义；自动提交插入路径仍保留原 OCC/FCW 测试。
- **解析细节**：`LOCK` 作为上下文标识符在语句头识别（不新增保留字），`TABLE`/`IN` 分别走 `KwTable`/`KwIn` token；初版误把 `IN` 当 Ident 导致解析失败，已修复并加入解析单测。

## 验证矩阵

- `cargo test --workspace --offline`：**458 passed / 0 failed / 0 ignored**（+1 txn 层级测试、+3 SQL 表/元数据锁测试，原 DDL 并发测试同步为锁语义）。
- 定向：`txn_table_row_and_metadata_lock_hierarchy`、`sql_lock_table_parser`、`sql_lock_table_modes_and_hierarchy`、`sql_lock_table_wait_timeout_and_ddl_locks`，以及旧 `sql_select_for_update_locks_rows` / `txn_row_bearing_ddl_conflicts_with_concurrent_writes`。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过；文档链接检查通过。
- 文档：更新 `.algorithms/{lock-manager,sql}.md`、`.data-structures/lock-manager.md`、README、地图、docs25/docs README；新增本手记。

## 诚实声明

- 自动表/元数据锁覆盖显式事务内的 SQL DML、`FOR SHARE/UPDATE`、DDL 与显式 `LOCK TABLE`；自动提交单语句仍走 MVCC/单批路径，不参与事务级表锁，普通 `SELECT` 快照读不被表锁阻塞。
- `Metadata` 当前用于显式 `lock_metadata` 与 DDL 的 X 锁，尚未实现完整的读写 MDL 分层、锁升级阈值与范围/间隙锁；这些留在后续维度。
- 不改变 WAL/SST/MANIFEST/Blob/SQL/向量键编码；锁仍为进程内易失状态，不支持跨进程文件锁。
