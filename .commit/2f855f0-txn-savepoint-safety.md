# 修好事务书签的两个边界：回滚后书签失效、保存点前的占座不被误撤

> 提交：`2f855f0` —— `crates/furnacedb-txn`：`rollback_to` 现在会丢弃目标之后创建的 savepoint；唯一索引占位改用独立单调 `next_unique_cursor`，`Savepoint` 记录该游标，不再用 `ops.len()` 作为截断水位。新增 2 个回归测试。

## 为什么做

对 `furnacedb-txn` 做全量代码审计时发现两个 savepoint 边界 bug：

1. **回滚到旧书签后，新书签仍可被回滚出幽灵写**
   - `SAVEPOINT sp1; SET b; SAVEPOINT sp2; SET c; ROLLBACK TO sp1; ROLLBACK TO sp2;`
   - 旧实现 `rollback_to(sp1)` 只截断 `ops`/恢复 `mirror`，保留了 `sps = [sp1, sp2]`。
   - 再 `ROLLBACK TO sp2` 时会把 `sp2` 当时保存的 `mirror`（含 b、c）恢复回来，但 `ops` 已短于 `sp2.batch_len` 不会补回操作。结果：事务内能读到 b/c，提交时 `write_keys` 来自 `mirror`，但 `batch` 不含这些操作，写集与提交内容不一致，且语义上 sp2 在回滚越过它之后已不合法。
2. **保存点之前登记的唯一索引占位会被回滚误删**
   - `SET a=1; register_unique(p1); SAVEPOINT sp; register_unique(p2); ROLLBACK TO sp;`
   - 旧 `register_unique` 把 `ops.len()` 当 cursor；这里 p1 登记时 `ops.len()==1`，`sp.batch_len==1`。`rollback_to(sp)` 调用 `truncate_unique_pending(owner, 1)`，把所有 `cursor >= 1` 的占位删除，于是 p1（保存点前就拥有的占位）也被删掉。
   - 另一个事务随后可成功占用 p1；原事务仍然以为自己独占 p1，双方提交后可能同时写入相同 UNIQUE 值（或一个提交后另一个才发现）。这是唯一性协议的安全漏洞。

## 方案是怎么选出来的

- **采用：丢弃后续 savepoint + 为唯一占位引入独立单调游标**
  - `rollback_to` 找到目标下标 `idx` 后执行 `self.sps.truncate(idx + 1)`：目标及之前的书签保留，目标之后的全失效。再回滚到被丢弃书签返回 `NoSuchSavepoint`，不会恢复过期 mirror。
  - `Txn` 增加 `next_unique_cursor: usize`（`begin` 置 0）。`register_unique` 在成功调用 `DB::claim_unique(prefix, id, cursor)` 时使用当前 cursor 并递增；`Savepoint` 保存创建时的 `unique_cursor`。`rollback_to` 改为 `db.truncate_unique_pending(self.id, sp.unique_cursor)`。
  - 为什么游标不放在 `DB` 侧计数：占位属于单个事务，游标只需在事务内单调；`DB` 的 `truncate_unique_pending(owner, cursor)` 现有语义（删除该 owner 中 `cursor >= 阈值`）保持不变，不需要改公开 KV API。同一事务重复 claim 同一前缀时 `claim_unique` 保留最早 cursor，因此保存点前已有的占位也不会被后来的重 claim 拉高 cursor。
  - 溢出：`checked_add(1).ok_or(Error::Internal)`，避免 debug panic/wrap。
- **备选一：在 `Txn` 里持有 `Vec<Vec<u8>> unique_claims` 并在回滚时逐 prefix 调用新 DB API**。否决：需要新增 KV 公开 API（release 单前缀要处理 owner 校验、重复 claim 计数等）；游标方案改动面更小、与现有 pending_unique 模型一致。
- **备选二：把 `Savepoint` 里的 `read_keys/read_prefixes/rows_written/schema_seen` 等也做快照回滚**。本次不做：现有文档与测试把“锁与依赖集合保留”定义为 fail-safe 超集（只增加冲突检测，不会漏冲突）；唯一占位是“必须撤回，否则破坏唯一性”的安全边界，两者不同。保留现状并在诚实声明中说明。
- **备选三：把 `rollback_to` 后的 `sps` 全部截断为空**。否决：SQL/PostgreSQL 语义是目标 savepoint 仍存在且可再次回滚；只有它之后创建的 savepoint 被销毁。

## 关键机制

- `Savepoint { name, batch_len, mirror, unique_cursor }`（`crates/furnacedb-txn/src/lib.rs`）。
- `Txn { ..., sps: Vec<Savepoint>, next_unique_cursor: usize, ... }`（`lib.rs`），`Txn::begin` 初始化为 0（`lifecycle.rs`）。
- `savepoint(name)` 捕获 `unique_cursor: self.next_unique_cursor`（`savepoint.rs`）。
- `register_unique(prefix)` 成功才推进 `next_unique_cursor`，失败不消耗游标；DB 冲突仍映射为 `LockConflict`（`error.rs:map_kv_lock_error`）。
- `rollback_to(name)`：截断 `ops`、`truncate_unique_pending(id, sp.unique_cursor)`、恢复 `mirror`、`sps.truncate(idx+1)`。
- 回归测试（`tests.rs`）：
  - `txn_rollback_to_discards_later_savepoints_and_their_mirror`：创建 sp1/sp2，`rollback_to(sp1)` 后 `rollback_to(sp2)` 返回 `NoSuchSavepoint`，b/c 都不可见，提交后也不存在。
  - `txn_savepoint_rollback_keeps_claims_registered_before_it`：先 `set` 使 `ops.len()==1`，claim `before`，savepoint，claim `after`，回滚后另一事务对 `before` 得到 `LockConflict`、对 `after` 可成功占位。

## 过程中抓到的 bug

见“为什么做”中两处。开发过程中还确认了旧测试 `txn_register_unique_pending_and_savepoint_truncation` 的注释“p1 cursor 0 / p2 cursor 1”依赖 `ops.len()` 恰好递增；新测试特意让保存点创建时 `ops.len()` 与保存点前 claim 的旧 cursor 相等，从而稳定复现旧实现的误删。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-txn --all-targets -- -D warnings`
- `cargo test -p furnacedb-txn --lib --quiet`：**30 passed / 0 failed**（原 28 + 2 新增回归）。
- 工作区测试基线 481 → **483**（本 PR 仅新增 2 个事务回归；文档计数同步更新）。
- 文档：更新 `docs/26-架构分层与职责边界.md` §3、`.data-structures/mvcc-txn.md`、`.algorithms/txn-si.md`、`.algorithms/strict-serializability.md` 与各 README/地图计数。

## 诚实声明

- 本次只修复两处确定性 bug，不改变 `Txn` 的公开方法签名、错误枚举、提交校验顺序、锁协议或存储格式。
- `rollback_to` 仍故意保留行锁、`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences`（fail-safe 保守超集）；它们只可能带来额外冲突，不会像唯一占位那样允许两个事务同时持有同一索引前缀。若未来要求 savepoint 回滚后完全消除保守依赖，需要单独设计并评估性能。
- 未修改 KV 层 `truncate_unique_pending(owner, cursor)` 的 API/语义；其他调用方仍按原契约使用。未处理 SQL 层之外的 savepoint 扩展语义。
