# 把事务对象拆成“状态壳 + 行为房间”

> 提交：`115411c` —— `crates/furnacedb-txn/src/lib.rs` 从 1821 行降到 145 行；`Txn`/`Kv`/内部状态结构留在 `lib.rs`，行为按职责拆入 `lifecycle/locks/write/read/deps/savepoint/error.rs`，原有 28 个测试整体移到 `tests.rs`，公开 API 与行为不变。

## 为什么做

KV 层已经拆成 `src/db/*` 后，`furnacedb-txn` 仍是单文件 1821 行：`Txn` 的字段定义、错误映射、锁门面、读写镜像、schema/读依赖、savepoint、唯一占位、提交状态机和 900 行测试全挤在一起。读代码时很难一眼回答“哪些方法会改变事务状态”“哪些方法只登记依赖”“提交清理由谁负责”。

另一个隐性成本是：`Txn` 与 `kv::DB` 的边界本来很窄（快照、锁、唯一占位、提交请求），但单文件让锁方法、镜像方法与提交编排混在同一个 `impl` 中，后续给事务加新维度时容易把某个字段的维护逻辑复制到多处。

## 方案是怎么选出来的

- **采用：`Txn` 类型与内部状态结构留在 `lib.rs`，方法拆到兄弟模块**。Rust 的子模块可以访问父模块定义的私有字段，`impl Txn` 可以分散在多个子模块里；外部路径仍是 `furnacedb_txn::Txn`，文档锚点 `lib.rs:Txn` 继续有效。
  - `lifecycle.rs`：`Txn::begin`、`check_active`、`build_commit_request`、`release_snapshot`、`abort_active`、`commit`、`rollback`、`Drop`、`pub fn begin`。
  - `locks.rs`：`lock_mode/lock/lock_shared/.../lock_table_prefix`、`held_*` 查询，以及只为写路径服务的 `check_write_lock`、`check_table_write_lock`、`upgrade_lock_for_write`。
  - `write.rs`：`set/delete/merge`、`set_in_table/delete_in_table` 与 `mirror_for`。
  - `read.rs`：`materialize/get_active/get/get_opt/scan_prefix`。
  - `deps.rs`：`note_schema/note_row_write/fence_rows/note_read_key/note_read_prefix`。
  - `savepoint.rs`：`savepoint/rollback_to/release_savepoint/register_unique`。
  - `error.rs`：`Error`、`Result` 与 `map_kv_lock_error`。
  - `tests.rs`：原 `#[cfg(test)] mod tests` 整体迁出。
- **备选一：把 `Txn` 放到 `txn/mod.rs`，所有子模块都变成 `txn/` 目录**。否决：会改变公开类型所在路径与文档锚点，且 `lib.rs` 仍需做一层重导出；保留类型在 `lib.rs` 的收益更大。
- **备选二：只把测试移出 `lib.rs`，实现仍留一处**。否决：1000 行文件降到 900 行，职责边界没有变化；本次目标正是按行为职责拆分。
- **备选三：拆成独立 `TxnState` + `TxnOps` 两个结构并引入组合**。否决：大量 `&mut` 访问与 `Drop` 清理会迫使字段暴露成 `pub(crate)` 或增加转发样板；在当前规模下“一个类型 + 多模块 impl”既保持封装，又让文件边界清晰。

## 关键机制

- **状态转换只在 `lifecycle.rs`**：`begin` 固定快照并注册活跃事务；注册失败立即释放快照。`commit(mut self)` 先构造 `kv::TxnCommitRequest`，失败则 `abort_active`；`db.commit_txn` 成功后 `unregister_txn` + 释放快照 + `State::Committed`，冲突映射 `WriteConflict`，其他错误映射 `Error::Kv`，两种情况都回滚并关闭。`Drop` 对仍为 `Active` 的事务兜底调用 `abort_active`。
- **读写与锁的共享约束**：`read.rs` 只消费 `mirror` 与 `db.get_at(begin_seq)`；`write.rs` 在缓冲前调用 `locks.rs` 的写锁检查与升级；`locks.rs` 仍只委托 `DB::acquire_lock/acquire_resource_lock` 与 `LockManager`，不在事务层实现兼容矩阵。
- **依赖登记与提交解耦**：`deps.rs` 只维护 `schema_seen`、`rows_written`、`row_fences`、`read_keys`、`read_prefixes`；`lifecycle::build_commit_request` 将这些集合翻译成 `TxnCommitRequest`。`savepoint.rs` 负责 `ops` 长度截断、`mirror` 恢复与 `DB::truncate_unique_pending`，不撤回锁/schema/读依赖（fail-safe 超集语义保持）。
- **模块可见性**：`check_active`、`check_write_lock`、`check_table_write_lock`、`upgrade_lock_for_write`、`abort_active` 用 `pub(super)` 只暴露给 crate 根与测试；其余公开方法保持原签名与 rustdoc。

## 过程中抓到的 bug

本次是行为保持型拆分，**没有改变事务语义**；迁移过程中确认并保留的既有细节：

- `Txn::scan_prefix` 用 `snapshot: Some(begin_seq)`，即使 `begin_seq == 0` 也不能退化成 `None`（`None` 表示最新），注释与测试 `txn_empty_snapshot_sees_nothing` 继续钉住该行为。
- `map_kv_lock_error` 把 `UniqueConflict` 保留为 `Error::Kv(kv::Error::UniqueConflict)`，而 SQL 层再统一映射为 `LockConflict`；拆分到 `error.rs` 后调用关系不变。
- 测试中直接调用私有 `abort_active`，拆分后仅把该方法的可见性提升到 `pub(super)`（crate 根/测试可见），不进入公开 API。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-txn --all-targets -- -D warnings`：通过。
- `cargo test -p furnacedb-txn --lib --quiet`：**28 passed / 0 failed**（原有全部事务/锁/严格读集/savepoint/并发测试）。
- 工作区全量测试基线仍为 470（未新增/删除测试），本 PR 的 CI `test/crash/chaos-matrix` 随分支运行。
- 文档：更新 `docs/26-架构分层与职责边界.md` §3 的模块表、`README.md`、`docs/25`、`mvcc-txn.md`、`txn-si.md` 源码锚点。

## 诚实声明

- 只调整文件布局与模块可见性，不改变任何公开方法签名、错误映射、锁协议、提交校验顺序或存储格式。
- `Txn` 的字段仍是私有字段（子模块可见），没有把内部结构暴露成公共 API；`tests.rs` 通过 `use super::*` 继续测试 crate 内部不变量。
- 没有为事务层新增依赖或线程；其他 crate 的文件布局不在本 PR 范围。
