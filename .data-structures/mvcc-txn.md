# MVCC 事务：快照隔离、先提交者胜与严格可串行化

> 一句话：`Txn` 在 `BEGIN` 固定快照，把点写缓冲进草稿镜像与 batch，`COMMIT` 在单次 DB 锁内完成 first-committer-wins 校验并原子应用；SQL 可通过 `BEGIN [TRANSACTION] SERIALIZABLE` 显式登记读键/读前缀，在同一锁内做严格可串行化验证。
>
> 源码：`crates/furnacedb-txn/src/lib.rs`（`Txn` / `Kv` / 状态结构）与同目录 `{lifecycle,locks,write,read,deps,savepoint,error}.rs`（`locks/{row,table,write_checks,tests}.rs`；`Error` / `Savepoint` / `SeenSchema`）、`crates/furnacedb-kv/src/db/{txn.rs,read.rs,write.rs}` 与 `db/txn/{tracker,commit,lifecycle,locks,wait,tests}.rs`（`DB::begin_transaction/commit_txn` / `TxnTracker` / `commit_txn_locked` / `TxnCommitRequest` / `TxnSchemaCheck` / `ActiveTxn` / `PendingUnique`）、SQL 接入 `crates/furnacedb-sql/src/{parse/lock.rs,exec.rs,exec/lock.rs,select/lock.rs}`。符号名为准，行号会漂移。

## 1 生活比喻

- **进门拍照**：`Txn::begin` 调 `DB::begin_transaction()`，在单次 DB 锁内固定 `begin_seq`、分配事务 id、登记活跃事务并 pin 住快照；之后别人提交的新版本在你的照片里看不见（可重复读），并发提交也不能在拍照与登记之间裁剪冲突历史。
- **草稿纸与覆盖层**：写操作先记进 `ops: Vec<PointOp>`（保留调用顺序，供 savepoint 截断）与 `mirror: HashMap<key, MirrorOp>`（把同 key 的 SET/DELETE/MERGE 折叠成当前可见效果）。读取时先看草稿，再叠加 `begin_seq` 快照，做到读己之写且提交前对外不可见。
- **结账柜台**：`COMMIT` 时在**同一把 DB 锁**内核对：写集键是否被并发修改、有没有并发区间操作、读键/读前缀是否被修改、DDL 行前缀栅栏下有没有新写、观察到的 catalog 字节是否仍一致。冲突则整单 `WriteConflict` 回滚；全部通过则 `apply_locked` 原子落盘。
- **占座牌与书签**：行锁（`SELECT ... FOR UPDATE` / `Txn::lock` / `Txn::lock_table_row`/`lock_table_range`）以统一锁管理器占用行/范围；raw 与表作用域锁互相可见，写前同时升级同事务持有的弱锁，`set_in_table`/`delete_in_table` 自带表 IX，提交/回滚/`Drop` 自动释放；UNIQUE 索引用 `TxnTracker.pending_unique` 先占座，同时把唯一前缀记入 `unique_prefixes` 作为提交依赖，防止快照未命中但对方已释放占座的并发重复；savepoint 回滚按独立单调游标撤回占位并恢复 `unique_prefixes`（不依赖 `ops.len()`，因此不会误删保存点之前登记的占位）；`SAVEPOINT` 还记录 `ops` 长度、`mirror` 深拷贝与唯一占位游标。
- **自动清理**：未提交事务被 `Drop` 或 `SQL::drop` 时执行 `abort_active`，注销事务、释放行锁/pending unique/快照并置 `RolledBack`。错误发生后事务被毒化，只有事务控制语句可恢复。

## 2 为什么需要它

- **多语句原子性**：没有事务时，`INSERT` 的 catalog、行与索引写入若中途失败会留下半截；`Txn` 缓冲全部点操作，`commit` 一次 `Batch` 应用，要么全有要么全无。
- **可重复读与隔离**：长查询需要固定快照，避免读到一半被并发写撕裂；`Snapshot` 以 RAII pin 住 `last_seq`，关闭/回滚自动释放。
- **并发写不丢更新**：只有快照隔离而无冲突检测会退化成 last-writer-wins；first-committer-wins 让后提交者失败而非静默覆盖。
- **并发 DDL 不污染数据**：`note_schema` 保存首次看到的已提交 catalog 字节，写行表时登记 `note_row_write`，提交时重新比对；DDL 还通过 `fence_rows` 栅栏行前缀，冲突时整事务失败。
- **写偏斜与幻影**：默认 SI 不防写偏斜；SQL 显式 `BEGIN [TRANSACTION] SERIALIZABLE` 时，`s_get` / `s_scan` 自动登记读键与读前缀，提交时与区间删除一起做乐观验证，冲突 abort 并返回 `WriteConflict`。

## 3 长什么样

```text
Txn {
  db: kv::DB
  id: u64
  begin_seq: SequenceNum
  snap: Option<kv::Snapshot>                 // RAII 快照 guard
  ops: Vec<PointOp>                          // Set/Delete/Merge 调用顺序
  mirror: HashMap<Vec<u8>, MirrorOp>         // base / deleted / merges 折叠视图
  sps: Vec<Savepoint>                        // name + batch_len + mirror/unique_prefixes 快照 + unique_cursor
  next_unique_cursor: usize                  // 每次成功 claim 递增的独立游标
  schema_seen: HashMap<Vec<u8>, SeenSchema>  // 首次 catalog 观测字节
  rows_written: HashSet<Vec<u8>>
  read_keys: HashSet<Vec<u8>>                // 精确读键依赖
  read_prefixes: HashSet<Vec<u8>>            // 严格模式扫描前缀
  unique_prefixes: HashSet<Vec<u8>>          // 唯一索引值前缀提交依赖（随 savepoint 恢复）
  row_fences: HashSet<Vec<u8>>               // DDL 行前缀栅栏
  state: Active | Committed | RolledBack
}

提交路径（同一把 DB 锁）：
  build_commit_request()
    └─ kv::TxnCommitRequest {
         begin_seq, batch, write_keys, read_keys, read_prefixes,
         fence_prefixes, schemas, check_range
       }
       └─ DB::commit_txn(req) -> db/txn/commit.rs:commit_txn_locked(req)
            1. write_keys 撞 TxnTracker.recent_writes(seq > begin_seq)?       -> TxnConflict
            2. check_range && TxnTracker.last_range_seq > begin_seq?          -> TxnConflict
            3. read_keys 撞 TxnTracker.recent_writes(seq > begin_seq)?        -> TxnConflict
            4. read_prefixes ∪ fence_prefixes 前缀下有新写?        -> TxnConflict
            5. schemas 当前 catalog 字节 != 观测字节?              -> TxnConflict
            6. apply_locked(&mut batch, WriteOptions::default())
```

| 方法 / 错误 | 语义 | 关键细节 |
|---|---|---|
| `Txn::begin(db)` | 固定快照、分配 id、注册活跃事务 | 单次 DB 锁原子调用 `DB::begin_transaction()`，防裁剪竞态 |
| `Txn::get/get_opt` | 读己之写：mirror 优先，否则快照 `get_at` | `get` 缺失返回 `Error::Kv(NotFound)`；`get_opt` 返回 `Ok(None)` |
| `Txn::scan_prefix` | 快照行 + mirror 叠加，按 key 升序 | 空快照用 `Some(0)`，事务关闭返回 `TxnClosed` |
| `set/delete/merge` | 缓冲点写并更新 mirror | 先 `check_active`，再 `check_write_lock`（他人持锁 → `LockConflict`） |
| `lock(key)` | NOWAIT 行锁 | 同事务可重入；其他活跃事务占用 → `LockConflict` |
| `note_schema/note_row_write/fence_rows` | schema 观测、行写登记、DDL 行前缀栅栏 | 行写入必须有 schema 观测，否则提交前 `SchemaUntracked` |
| `note_read_key/note_read_prefix` | 登记精确读键 / 扫描前缀依赖 | 空前配合法；读依赖只让提交更保守 |
| `savepoint/rollback_to/release_savepoint` | 命名书签、回滚、销毁 | 重名 `DuplicateSavepoint`，不存在 `NoSuchSavepoint`；回滚恢复 `mirror`/`unique_prefixes` 并丢弃其后创建 savepoint，不撤回锁/schema/读依赖 |
| `register_unique(prefix)` | 唯一索引前缀占座并登记提交依赖 | 他人活跃 owner 占用 → `LockConflict`；同 owner 重入保留最早 cursor；prefix 记入 `unique_prefixes` |
| `commit(self)` | 消费式提交 | 失败先 `abort_active` 再返回 `WriteConflict`/`Kv`；成功注销事务并释放快照 |
| `rollback(self)` / `Drop` | 消费式回滚 / 自动清理 | 注销事务、释放行锁与 pending unique、归还快照 |

不变量：`Txn` 提交前不直接写 DB；`Snapshot` 释放钩子只运行一次；同一事务 `begin_seq` 不变；mirror 折叠后的读取结果与提交后重放 `ops` 一致；`DB` 的冲突校验与 batch 应用必须在同一把锁内完成。

## 4 源码实现

- **开始与读取**（`Txn::begin/get_active/get/get_opt/scan_prefix/materialize`）：`begin` 调原子的 `db.begin_transaction()`（`db/txn/lifecycle.rs`），一次 DB 锁内固定 `last_seq`、生成 `id`、登记活跃事务并构造带释放钩子的 `Snapshot`。`get_active` 命中 mirror 时调用 `materialize`：`deleted` 返回 `None`；有 merges 时把操作数反转成 newest-first 并与快照基值或 SET base 交给 `db.merger().assemble`；无 mirror 条目才读 `db.get_at(key, begin_seq)`。`scan_prefix` 用 `IterOptions { prefix, snapshot: Some(begin_seq) }` 读快照到 `HashMap`，再对 mirror 中同前缀 key 物化覆盖/删除，最后按 key 排序返回 owned `Vec<Kv>`。
- **写入、行锁与唯一占位**（`txn/locks/{row,table,write_checks}.rs` + `db/txn/{locks,wait}.rs`）：`set/delete/merge` 先检查状态与写锁，再 push `PointOp` 并更新 `mirror`（SET 清 merges、置 base、取消 deleted；DELETE 清 base/merges、置 deleted；MERGE 追加操作数）；`set_in_table`/`delete_in_table` 自动取得表 IX，并检查/升级作用域行、范围及 raw 弱锁。`lock*` 支持 S/U/X/IS/IX/SIX、`NoWait/Timeout/Forever`、FIFO 与 wait-for 死锁检测，错误映射为 `Txn` 错误。`claim_unique(prefix, owner, cursor)` 检查其他活跃 owner 的 pending 冲突；`Txn::register_unique` 成功后再登记 `unique_prefixes`，`truncate_unique_pending(owner, cursor)` 删除 `cursor >= 指定值` 的占位。
- **Schema 与依赖**（`Txn::note_schema/note_row_write/fence_rows/note_read_key/note_read_prefix`）：`note_schema` 保存每表首次观测的 `(catkey, committed_bytes: Option<Vec<u8>>)`；`fence_rows` 同时登记 `rows_written` 与 `row_fences`；`note_read_prefix` 登记扫描前缀（空前配合法）。`build_commit_request` 重建 `kv::Batch`，收集 `write_keys`（`mirror.keys()`）、`read_keys`、`read_prefixes`、`fence_prefixes`，为 `rows_written` 中每表查找 `schema_seen`（缺失返回 `SchemaUntracked`），并设置 `check_range = !write_keys.is_empty() || !read_keys.is_empty() || !read_prefixes.is_empty()`。
- **Savepoint**（`txn/savepoint.rs`）：`savepoint` 记录 `ops.len()`、`mirror.clone()`、`unique_prefixes.clone()` 与 `unique_cursor = next_unique_cursor`；`register_unique` 每次成功 claim 用独立单调游标递增（与 `ops.len()` 解耦）。`rollback_to` 截断 `ops`、恢复 `mirror` 与 `unique_prefixes`、调用 `db.truncate_unique_pending(self.id, sp.unique_cursor)`，并 `sps.truncate(idx + 1)` 丢弃在目标之后创建的所有 savepoint（回滚后它们不再合法）；目标保存点本身保留可重复回滚。`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences` 与行锁故意不撤回（fail-safe 超集）；SQL 层 `ROLLBACK TO` 会清 `txn_err` 并保留 `serializable` 标志。
- **原子提交与校验**（`Txn::commit/build_commit_request/abort_active` + `DB::commit_txn/commit_txn_locked`）：`commit(mut self)` 消费事务，`build_commit_request` 失败则 `abort_active` 后返回。`commit_txn_locked` 在同一把 `Mutex<DbInner>` 锁内完成：
  1. `write_keys` 逐键查 `TxnTracker.recent_writes`，`seq > begin_seq` 即冲突；
  2. `check_range` 且存在写键或读依赖时，检查 `TxnTracker.last_range_seq > begin_seq`；
  3. `read_keys` 逐键查 `TxnTracker.recent_writes`；
  4. `read_prefixes` 与 `fence_prefixes` 串联遍历 `TxnTracker.recent_writes`，存在 `seq > begin_seq` 且 `key.starts_with(prefix)` 即冲突；
  5. `schemas` 用 `get_at_locked(&sc.key, last_seq)` 取当前值（`NotFound` 当不存在），与观测值比较（`Some` 精确字节含空，`None` 要求不存在），不等即冲突；
  6. 调用 `apply_locked(&mut req.batch, WriteOptions::default())`，WAL 与 memtable 在同一锁临界区应用。
  任一步冲突都会递增 `metrics.write_conflicts` 并返回 `kv::Error::TxnConflict`；`Txn::commit` 映射为 `WriteConflict` 并调用 `abort_active`。其他错误映射为 `Error::Kv`，同样回滚。
- **冲突索引维护**（`db/txn/tracker.rs:TxnTracker::{record_commit,prune_recent_writes,unregister}`）：`record_commit` 仅在活跃事务存在时记录点操作 `key -> base + i`，存在区间删除/区间键操作时把 `last_range_seq` 抬到该批末尾；`prune_recent_writes(last_seq)` 以最老活跃事务 `begin_seq` 为地板保留 `seq > floor` 的条目；`unregister` 移除活跃事务、清理行锁与 `pending_unique` 并触发裁剪。`DB::unregister_txn` 在释放 `DbInner` 锁后调用 `notify_all`；`DB::get_metrics` 的 `pinned_snapshots` 来自活跃快照数，`write_conflicts` 为累计冲突计数。
- **SQL 接入**（`crates/furnacedb-sql/src/parse/lock.rs`、`parse/parser/lock.rs`、`exec.rs` + `exec/{session,lock,table,row,ddl,dml}.rs`、`select.rs` + `select/{lock,plan,project,aggregate}.rs`）：`SQL { db, session: TxnSession }`，`TxnSession` 收口 `txn: Option<txn::Txn>`、`poison` 与 `serializable`，只有 `begin/commit/rollback/close/rollback_to` 迁移状态。`exec_stmt_autocommit` 为 autocommit DDL/DML 开启隐式事务。`BEGIN` / `BEGIN TRANSACTION` 走默认 SI；`BEGIN [TRANSACTION] SERIALIZABLE` 映射为 `Stmt::BeginSerializable` 并设置 `serializable`。`s_get` / `s_scan` 仅在 `serializable && txn` 时先登记 `note_read_key` / `note_read_prefix`（含缺失键与空前缀）再读取。`exec`/`query` 普通语句错误调用 `poison` 记录首错，后续仅控制语句（`BEGIN`、`BEGIN SERIALIZABLE`、`COMMIT`、`ROLLBACK`、`ROLLBACK TO`）可恢复；`Sink::apply` 只把写入逐条缓冲进 `Txn`（没有活动事务返回 `InternalError`，杜绝无锁裸 `Batch` 旁路）。`load_schema` 在事务内用 `db.get` 观测 catalog 并 `note_schema`；`INSERT/UPDATE/DELETE` 调 `note_row_write`；DROP/CREATE INDEX/REINDEX 调 `fence_rows`；向量质心读取调 `note_read_key`。`SELECT ... FOR UPDATE` 仅支持单表且无聚合/去重/连接，在 WHERE 后、LIMIT 前对行主键加锁。
- **快照 GC**（`gc_group_with_snap` / `scan_compaction_survivors`）：compaction 读取当前快照，取最老三 `oldest = min`，对每个 user key 的版本链保留快照线以上与快照可见链（含 merge 链完整性），其下被遮蔽的历史版本才回收，避免长事务/快照迭代被压缩撕裂。

## 5 在本仓库的演进

- **Zig 版本**：`ab7f6f0` 建立快照事务与 SQL 控制语句（最初为 last-writer-wins）；`a355461` 加入 first-committer-wins、`recent_writes` / `last_range_seq`、oldest-snapshot GC 与冲突指标；`8b69c1e` 补齐行锁 NOWAIT、schema 冲突、`SeenSchema`、savepoint 与 poison；`9308f35` 加入 `pending_unique` 占座与游标截断；`9130462` 修复 prune 假冲突。
- **Rust 完整移植 `fbaf754`**：重写 `Txn` 与 KV 事务段，使用 typed `Error` + `Result`、`Option<SequenceNum>` 快照、消费式 `commit(self)`/`rollback(self)` 与 `Drop` 自动回滚；`DB::commit_txn` 将全部冲突检查与 `apply_locked` 合并到单次锁内。测试覆盖 `txn_read_your_writes_invisible_until_commit`、`txn_write_write_conflict`、`txn_schema_conflict`、`txn_row_locks`、`txn_savepoints`、`txn_register_unique_pending_and_savepoint_truncation`、`txn_fence_rows_conflicts_on_prefix_writes`、`concurrent_commits_same_key_serialize_atomically` 及 SQL 侧 `ddl_table_locks_block_concurrent_autocommit_and_explicit_writers`、`vector_index_reindex_table_lock_blocks_concurrent_writer`。
- **严格可串行化 `1474731`**：新增 `Stmt::BeginSerializable` / `SQL.serializable`、`Txn::note_read_prefix` / `read_prefixes`、`TxnCommitRequest.read_prefixes`；`commit_txn_locked` 把读前缀与行栅栏合并做前缀验证，并把读依赖纳入 `check_range`。详见 [严格可串行化算法](../.algorithms/strict-serializability.md) 与 [设计手记](../.commit/1474731-sql-strict-serializability.md)。
- **KV 分层 `85366eb`**：活跃事务/近期写/范围水位/唯一占位/锁管理器统一收进 `DbInner.txns: TxnTracker`（`db/txn.rs`），`commit_txn_locked` 通过 tracker 查询冲突并保持单锁校验顺序不变；`unregister_txn` 走同一 `TxnTracker::unregister` 清理路径。
- **相邻修复**：`c2c5a15` 为 `TableReader::reopen` 增加 Linux `/proc/self/fd` 回退与懒迭代器端到端 parity 测试，保证快照/事务 pin 住的迭代器在旧 SST 被压缩删除后仍可克隆读取；不改变事务状态机。
- **锁/事务层级与并发修复 `947bb76`**：原子 `begin_transaction` 修复快照与活跃登记之间的裁剪窗口；唯一索引前缀作为 `unique_prefixes` 提交依赖并随 savepoint 恢复；SQL autocommit 走隐式事务；锁相关模块拆为 `locks/`、`db/txn/`、`txn/locks/` 与 SQL `lock.rs` 子模块。测试基线 **530 passed**。

## 6 动手玩

```sh
cargo test -p furnacedb-txn --lib txn_read_your_writes_invisible_until_commit
cargo test -p furnacedb-txn --lib txn_write_write_conflict
cargo test -p furnacedb-txn --lib txn_savepoints
cargo test -p furnacedb-txn --lib txn_row_locks
cargo test -p furnacedb-txn --lib txn_commit_failure_releases_locks_snapshot_and_unique_pending
cargo test -p furnacedb-txn --lib concurrent_commits_same_key_serialize_atomically
cargo test -p furnacedb-txn --lib txn_read_prefix_detects_phantom_writes_and_range_deletes
cargo test -p furnacedb-kv --lib db_commit_txn_concurrent_atomic
cargo test -p furnacedb-kv --lib db_transaction_hooks_and_atomic_commit
cargo test -p furnacedb-sql --lib sql_transaction_isolation_between_handles
cargo test -p furnacedb-sql --lib sql_savepoint_partial_rollback
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict
```

两个事务修改同一 key，先提交者胜，后提交者失败并释放快照与锁：

```rust
use furnacedb_kv::{DB, Options};
use furnacedb_txn::{Error, Txn};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = DB::open("/tmp/furnacedb-ds-txn-demo", Options::for_tests())?;
    db.set(b"k", b"v0")?;

    let mut t1 = Txn::begin(&db)?;
    let mut t2 = Txn::begin(&db)?;
    t1.set(b"k", b"from-t1")?;
    t2.set(b"k", b"from-t2")?;
    assert_eq!(t1.get(b"k")?, b"from-t1"); // 读己之写
    assert_eq!(t2.get(b"k")?, b"from-t2");
    t1.commit()?;
    assert_eq!(t2.commit(), Err(Error::WriteConflict));
    assert_eq!(db.get(b"k")?, b"from-t1");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    db.close()?;
    Ok(())
}
```

在 CLI 中可体验 savepoint 与严格可串行化脚本：

```sh
BIN=./target/release/furnacedb
$BIN sql /tmp/tx-demo "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
$BIN sql /tmp/tx-demo "BEGIN; INSERT INTO t VALUES (1,1); SAVEPOINT sp; INSERT INTO t VALUES (2,2); ROLLBACK TO sp; COMMIT;"
$BIN sql /tmp/tx-demo "BEGIN SERIALIZABLE; UPDATE t SET v = 10 WHERE id = 1; COMMIT;"
```

## 7 自测 3 问

1. **`commit_txn_locked` 具体检查哪些内容？为什么普通只读事务通常不冲突，而严格模式只读事务可能冲突？**
   <details><summary>答案</summary>检查五类：写集 key 在 `recent_writes` 中是否有 `seq > begin_seq`；存在写集或读依赖时 `last_range_seq > begin_seq` 是否成立；`read_keys` 是否被点写；`read_prefixes` / `fence_prefixes` 前缀下是否有新写；`schemas` 观测的 catalog 字节是否仍等于当前值。默认普通只读事务没有写集和依赖登记，不会命中冲突；但 SQL 在 `BEGIN SERIALIZABLE` 下会自动登记读键/读前缀，或底层调用方显式 `note_read_key`/`note_read_prefix`，并发写就会让它以 `WriteConflict` 结束。</details>

2. **`SAVEPOINT` 回滚哪些状态、保留哪些状态？为什么？**
   <details><summary>答案</summary>`rollback_to` 截断 `ops` 到保存点长度、恢复 `mirror` 深拷贝、按独立 `unique_cursor` 撤销目标之后的 `pending_unique` 占座，并丢弃目标之后创建的 savepoint；目标保存点本身保留。行锁、`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences` 故意保留：它们只会让冲突检测更保守，不会漏掉真实并发写，符合 fail-safe；撤回锁则可能放过已基于锁状态决策的其他事务。</details>

3. **为什么冲突检查与 `apply_locked` 必须在同一把锁内？**
   <details><summary>答案</summary>冲突检查读取 `recent_writes` / `last_range_seq` / `get_at_locked`，应用批次写入 WAL 与 memtable。若拆成两次持锁，两个事务可能同时通过检查后各自提交，或在检查后、应用前被其他提交插队，first-committer-wins 失效。`commit_txn_locked` 在 `DB::run` 的单次 `Mutex<DbInner>` 临界区中完成检查与应用，`Txn::commit` 只在成功/失败后注销并释放资源。</details>

## 8 误区与扩展

- **误区“快照隔离 = 可串行化”**：默认 SI 仍允许写偏斜；需要严格可串行化时显式使用 `BEGIN [TRANSACTION] SERIALIZABLE`（乐观读集验证，前缀/范围校验保守，可能误报）或 `SELECT ... FOR UPDATE`，也可在应用层加约束/重试。
- **误区“只读事务永远不参与冲突检查”**：默认 `Txn::begin + get/scan` 没有写集和依赖登记，确实不冲突；但显式登记 `read_keys` / `read_prefixes` / `row_fences` 后，`DB::commit_txn` 同样会检查，严格模式只读事务可能返回 `WriteConflict`。
- **误区“`commit` 失败后事务还能继续用，快照会泄漏”**：`commit` 在任何错误分支调用 `abort_active`，注销活跃事务、释放行锁与 pending unique、归还快照并置 `RolledBack`；`commit(self)` 消费 self，之后需重新 `begin`。`Drop` 对仍为 `Active` 的事务执行同样清理。
- **误区“快照 pin 只影响 metrics，不影响磁盘”**：`Snapshot` 会把 seq 放入 `DB.snapshots`，compaction 按最老快照保留旧版本；长事务或未释放快照会放大空间并延迟旧 SST/Blob 回收，关注 `Metrics.pinned_snapshots`。
- **延伸阅读**：[batch.md](./batch.md) · [secondary-index.md](./secondary-index.md) · [快照隔离算法](../.algorithms/txn-si.md) · [严格可串行化](../.algorithms/strict-serializability.md) · [事务与快照隔离](../docs/22-事务-快照隔离.md) · [first-committer-wins 手记](../.commit/a355461-first-committer-wins.md) · [Rust 移植手记](../.commit/fbaf754-rust-port.md) · [严格可串行化手记](../.commit/1474731-sql-strict-serializability.md)。
