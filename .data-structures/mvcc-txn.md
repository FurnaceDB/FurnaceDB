# 进门拍照、草稿暂存与先交卷者胜：MVCC 快照隔离事务

> 一句话：默认它是“BEGIN 固定快照、写进草稿镜像、COMMIT 在单次 DB 锁内做 first-committer-wins 并原子应用批次”的快照隔离事务；SQL `BEGIN [TRANSACTION] SERIALIZABLE` 可 opt-in 登记读键/读前缀并在提交时验证严格可串行化。Rust 源码在 `crates/furnacedb-txn/src/lib.rs`（`Txn/Error/Kv/Savepoint/SeenSchema`），锁、冲突索引与原子提交在 `crates/furnacedb-kv/src/db.rs`（`DB::commit_txn/commit_txn_locked/TxnCommitRequest/TxnSchemaCheck/ActiveTxn/PendingUnique/new_snapshot`），SQL 接入在 `crates/furnacedb-sql/src/{parse,exec,select}.rs`，行号漂移，以符号名为准。

## 1 生活比喻

考场规则：开考时先发一张“时间冻结照”（`Txn::begin` 调 `DB::new_snapshot()`，把当前 `last_seq` 放进 `Snapshot` 并挂到 `Txn.snap: Option<kv::Snapshot>`）。别人之后交卷产生的任何新版本，你的卷面都看不见（可重复读）；你答题先写草稿纸（`ops: Vec<PointOp>` 保存点写操作调用顺序，`mirror: HashMap<key, MirrorOp>` 负责读己之写，把同 key 的多次 SET/DELETE/MERGE 折叠成当前可见效果），扫读时把草稿叠在快照上（`scan_prefix` 先装快照行，再应用 mirror 的覆盖/删除/合并）。

交卷（`commit(self)`）时监考员在**同一把数据库锁**里查五件事：你的写集有没有被别人在你开考后改过、你写入时是否有人做过区间操作、你登记读依赖的 key/前缀有没有被改（`read_keys`/`read_prefixes`，后者由 opt-in 严格可串行化 SQL 事务自动登记）、你的 DDL 行栅栏前缀下有没有并发写、你观察到的表 schema 字节是否仍一致。有冲突 → 记一次 `write_conflicts`，返回 `WriteConflict` 并自动回滚（`abort_active` 释放行锁、唯一占座、快照）；没冲突 → 草稿 Batch 在该锁内 `apply_locked` 原子贴进正式卷，然后注销事务、释放快照。没交卷就走人（`Rollback`、提前 `drop`、`SQL::drop`）按弃考处理：`Drop for Txn` 自动回滚。

点名册（UNIQUE 索引）是另一套“交卷前先占座”的机制：事务内写唯一键先 `register_unique(prefix)` 在 `DB.pending_unique` 挂上 `(owner=txn_id, cursor=ops.len())`，别人活事务碰同一前缀立刻 `LockConflict`；保存点回滚按游标撤回占座；交卷后占座由 `unregister_txn` 清除。`SAVEPOINT` 像草稿纸上的折角：`rollback_to` 截断折角后的 `ops`、恢复折角时的 mirror 深拷贝、截断之后的 unique 占座；但已经拿到的行锁、schema 观测、读依赖登记故意保留（超集 fail-safe：宁可多报冲突，不静默漏冲突）。

## 2 为什么需要它

- **多语句原子性**：没有事务时，`INSERT` 目录+行+索引若中途失败会留半截；`Txn` 缓冲全部点操作，`commit` 一次 `Batch` 应用，要么全有要么全无。
- **可重复读与隔离**：长查询需要固定快照，避免读到一半被并发写撕裂；`Snapshot` 以 RAII 方式 pin 住 `last_seq`，ctx 关闭/回滚自动释放，不泄漏 pin。
- **并发写不丢更新**：只有快照隔离没有冲突检测会退化成 last-writer-wins；first-committer-wins 让后提交者在 `commit` 时失败，而不是静默覆盖先提交者。
- **并发 DDL 不投毒**：事务观察 schema（`note_schema` 保存首次看到的已提交 catalog 字节）并在写行表时登记 `note_row_write`，提交时 `DB::commit_txn` 重读 catalog 比较；DDL 还通过 `fence_rows` 对表行前缀加栅栏，冲突时整事务失败。
- **显式锁与写偏斜缓解**：行锁 `lock`/`SELECT FOR UPDATE` 提供 NOWAIT 的悲观占位，读己之写仍由 mirror 保证；快照隔离**默认不保证可串行化**，写偏斜仍可能发生。SQL 的 `BEGIN [TRANSACTION] SERIALIZABLE` 可 opt-in 严格可串行化：`s_get`/`s_scan` 自动登记精确读键与读前缀，提交时与区间操作一起做乐观验证，冲突 abort 返回 `WriteConflict`；底层 `Txn` 调用方需显式 `note_read_key`/`note_read_prefix`。

## 3 长什么样

```text
Txn {
  db: kv::DB (clone Arc<Mutex<DbInner>>)
  id: u64
  begin_seq: SequenceNum
  snap: Option<kv::Snapshot>                 // 快照 guard，Drop/提前释放自动归还
  ops: Vec<PointOp>                          // Set/Delete/Merge，保存调用顺序
  mirror: HashMap<Vec<u8>, MirrorOp{         // 读己之写折叠视图
      base: Option<Vec<u8>>, deleted: bool, merges: Vec<Vec<u8>> }>
  sps: Vec<Savepoint{name, batch_len, mirror clone}>
  schema_seen: HashMap<Vec<u8>, SeenSchema{catkey, bytes: Option<Vec<u8>>}>
  rows_written: HashSet<Vec<u8>>
  read_keys: HashSet<Vec<u8>>
  read_prefixes: HashSet<Vec<u8>>     // opt-in 严格可串行化扫描依赖
  row_fences: HashSet<Vec<u8>>
  state: Active | Committed | RolledBack
}

提交路径（同一 DB 锁）：
  build_commit_request()
    └─ kv::TxnCommitRequest { begin_seq, batch, write_keys, read_keys,
                              read_prefixes, fence_prefixes, schemas, check_range }
         └─ DB::commit_txn(req) ──► DbInner::commit_txn_locked(req)
              ├─ write_keys 撞 recent_writes(seq > begin_seq)? ──► TxnConflict
              ├─ check_range && last_range_seq > begin_seq? ──────► TxnConflict
              ├─ read_keys 撞 recent_writes? ────────────────────► TxnConflict
              ├─ read_prefixes/fence_prefixes 有前缀下新写? ──────► TxnConflict
              ├─ schemas 当前 catalog 字节 != 观测字节? ─────────► TxnConflict
              └─ apply_locked(&mut batch, WriteOptions::default())  // WAL+memtable 原子
```

| 方法 / 错误 | 语义 | 细节与错误映射 |
|---|---|---|
| `Txn::begin(db)` | 取新快照、分配 id、注册活跃事务 | `new_snapshot()?`；注册失败立即 `release_snapshot`；返回 `txn::Result<Txn>` |
| `Txn::get/get_opt` | 读己之写：mirror 优先，否则 `DB::get_at(begin_seq)` | `get` 缺失/已删返回 `Error::Kv(kv::Error::NotFound)`；`get_opt` 映射成 `Ok(None)` |
| `Txn::scan_prefix(prefix)` | 快照行 + mirror 叠加，按 key 升序返回 owned `Vec<Kv>` | 空快照用 `Some(0)`（看得见“无行”而非最新）；事务关闭返回 `TxnClosed` |
| `set/delete/merge` | 缓冲点写并更新 mirror | 先 `check_active`、再 `check_write_lock`（他人持锁 → `LockConflict`） |
| `lock(key)` | NOWAIT 行锁 | `DB::try_lock` 同一事务重入成功；他人活事务占用 → `LockConflict` |
| `note_schema/note_row_write/fence_rows/note_read_key/note_read_prefix` | 记录 schema 观测、行写表、DDL 行栅栏、精确读键/读前缀依赖 | 首见 schema 生效；写了行但没观测 schema → 提交前 `SchemaUntracked`；读依赖只让提交更保守 |
| `savepoint/rollback_to/release_savepoint` | 命名保存点、回滚、销毁 | 重名 `DuplicateSavepoint`；不存在 `NoSuchSavepoint`；回滚不撤回锁/schema/读依赖 |
| `register_unique(prefix)` | 唯一索引前缀占座 | 他人活事务占用 → `LockConflict`；同 owner 重入成功；`UniqueConflict` 保留为 `Error::Kv` |
| `commit(self)` | 消费式提交 | 失败先 `abort_active` 再返回 `WriteConflict`/`Kv`；成功后 `unregister_txn`、释放快照、状态 `Committed` |
| `rollback(self)` / `Drop` | 消费式回滚 / 自动清理 | `abort_active`: 注销事务（释放行锁与 pending unique）、归还快照、状态 `RolledBack` |
| `furnacedb_txn::Error` | typed 错误枚举 | `WriteConflict/TxnClosed/LockConflict/SchemaUntracked/DuplicateSavepoint/NoSuchSavepoint/Internal/Kv` |

不变量：`Txn` 不直接把写放进 DB（提交前对外不可见）；`Snapshot` 的释放钩子只运行一次；同一事务 `begin_seq` 固定；mirror 折叠后的读结果必须与提交后重放 `ops` 的结果一致；`SQL` 层错误毒化事务后仅控制语句可恢复；`DB` 的冲突校验与 batch 应用必须在同一把锁内完成。

## 4 源码实现

- **类型与状态**（`crates/furnacedb-txn/src/lib.rs:Error/Kv/MirrorOp/SeenSchema/Savepoint/State/Txn`）：`Txn` 拥有 `db: kv::DB` 克隆句柄、`id`、`begin_seq`、`snap: Option<kv::Snapshot>`；`PointOp` 保留调用顺序以支持保存点截断和按序重建 `kv::Batch`；`MirrorOp.base: Option<Vec<u8>>` 区分“无 SET 基值”与“有值但空向量”；`SeenSchema.bytes: Option<Vec<u8>>` 区分“期待 catalog 键不存在”与“期待精确字节（含空字节）”；`Drop for Txn` 在 `state == Active` 时调用 `abort_active`。
- **开始与读取**（`lib.rs:Txn::begin/get_active/get/get_opt/scan_prefix/materialize`）：`begin` 先 `db.new_snapshot()?`（Rust 侧 `Snapshot` 在 `crates/furnacedb-kv/src/options.rs`，`Drop`/`release_early` 经 `closed` 标志保证 hook 只执行一次），再 `next_txn_id()` 与 `register_txn(id, begin_seq)`；登记失败释放快照并返回存储错误。`get_active` 对 mirror 条目调用 `materialize`：`deleted` 返回 `None`；有 merges 时把 `merges` 反转成 newest-first 并与 `snap_base`（或 mirror 的 SET base）交给 `db.merger().assemble(...)`；没有 mirror 条目才读 `db.get_at(key, begin_seq)`。`scan_prefix` 构造 `IterOptions { prefix, snapshot: Some(begin_seq), ..Default::default() }` 读快照行到 `HashMap`，再对 mirror 中同前缀 key 逐个 `materialize`（Some 插入、None 删除），最后按 key 排序返回 owned `Vec<Kv>`；snapshot 显式用 `Some(0)` 保证空快照不偷看后续写。
- **写入与锁**（`lib.rs:Txn::lock/set/delete/merge/check_write_lock`）：`set/delete/merge` 先 `check_active`，再 `check_write_lock`（`db.locked_by_other(key, self.id)` 为真返回 `LockConflict`），然后 push `PointOp` 并更新 `mirror`：SET 清 merges、置 base、取消 deleted；DELETE 清 base/merges、置 deleted；MERGE 只 append 操作数。`lock` 调 `DB::try_lock(key,id)` 并把 `kv::Error::LockConflict` 映射为 `txn::Error::LockConflict`；`DB::try_lock` 检查 holder 是否其他**活跃**事务，同 owner 或已注销 holder 可重入/接管。
- **Schema 与依赖**（`lib.rs:Txn::note_schema/note_row_write/fence_rows/note_read_key/note_read_prefix`）：`note_schema` 用 `entry(...).or_insert_with(...)` 保证每表只保留首次观测（first-wins）；`note_row_write` 把表加入 `rows_written`；`fence_rows(table, key_prefix)` 同时把表加入 `rows_written` 并把前缀加入 `row_fences`；`note_read_key`/`note_read_prefix` 记录精确读键/读前缀依赖（空前缀合法，覆盖整个 keyspace）。`build_commit_request` 在重建 `kv::Batch` 后，从 `mirror.keys()` 收集 `write_keys`，从 `read_keys`/`read_prefixes`/`row_fences` 收集对应 Vec；遍历 `rows_written` 为每表找 `schema_seen`，缺失直接返回 `Error::SchemaUntracked`（并且 `commit` 会先 `abort_active` 再返回错误）；构造 `schemas: Vec<TxnSchemaCheck>{key: seen.catkey, value: seen.bytes}`；`check_range = !write_keys.is_empty() || !read_keys.is_empty() || !read_prefixes.is_empty()`。
- **保存点**（`lib.rs:Txn::savepoint/rollback_to/release_savepoint/find_savepoint`）：`savepoint(name)` 查重后 push `Savepoint{name, batch_len: ops.len(), mirror: mirror.clone()}`；`rollback_to(name)` 克隆保存点，若 `ops.len() > batch_len` 则 `truncate`，调用 `db.truncate_unique_pending(self.id, batch_len)`，再把 `self.mirror = sp.mirror`；保存点本身保留，可重复回滚。注意 `rollback_to` **不**截断 `schema_seen/rows_written/read_keys/read_prefixes/row_fences`，也不释放行锁，这是 super-set fail-safe 设计；SQL 层 `ROLLBACK TO` 会清 `txn_err` 治愈 poison 且保留 `serializable` 标志。
- **原子提交与冲突**（`lib.rs:Txn::commit/build_commit_request/abort_active` + `crates/furnacedb-kv/src/db.rs:DB::commit_txn/DbInner::commit_txn_locked`）：`commit(mut self)` 消费 self，`build_commit_request` 失败则 `abort_active` 后返回；调用 `db.commit_txn(req)` 在 `DB::run` 的单次 `Mutex<DbInner>` 持有期内执行 `commit_txn_locked`：
  1. `write_keys` 逐个查 `recent_writes`，若记录 seq `> begin_seq` 冲突；
  2. `check_range && (!write_keys.is_empty() || has_reads)` 且 `last_range_seq > begin_seq` 冲突（`has_reads = !read_keys.is_empty() || !read_prefixes.is_empty()`；区间操作/只读严格事务都保守检查）；
  3. `read_keys` 逐 key 查 `recent_writes`；
  4. `read_prefixes` 与 `fence_prefixes` 串联遍历 `recent_writes`，有 `seq > begin_seq` 且 `key.starts_with(prefix)` 冲突；
  5. `schemas` 用 `get_at_locked(&sc.key, last_seq)` 取当前值（`NotFound` 当不存在），与 `sc.value: Option<Vec<u8>>` 比较（`Some` 精确字节含空，`None` 要求不存在），不等冲突；
  6. 全部通过才调用 `apply_locked(&mut req.batch, WriteOptions::default())`，把 WAL+memtable 应用放进同一锁临界区。
  任一冲突都会 `metrics.write_conflicts += 1` 并返回 `kv::Error::TxnConflict`；`commit` 把 `TxnConflict` 映射成 `txn::Error::WriteConflict`，其他映射成 `Error::Kv`，并在所有错误分支 `abort_active`（注销事务释放行锁/占座、归还快照、状态置 `RolledBack`）。成功分支注销事务、释放快照、状态置 `Committed`。
- **冲突索引维护**（`db.rs:record_commit_locked/prune_recent_writes_locked/unregister_txn`）：`record_commit_locked` 只在存在活跃事务时记录点操作 `key -> base+i`，有区间操作就把 `last_range_seq` 抬到这批末尾；`prune_recent_writes_locked` 以最老活跃事务 `begin_seq` 为地板保留 `> floor` 的条目；`unregister_txn` 移除活跃事务、清理 `row_locks` 中 holder==id 的项、清 `pending_unique` 中 owner==id 的项，再裁剪 conflict 索引。`DB::get_metrics` 的 `pinned_snapshots` 取 `snapshots.len()`，`write_conflicts` 是累计计数。
- **唯一占座与 SQL 接入**（`crates/furnacedb-kv/src/db.rs:PendingUnique/claim_unique/check_unique_pending/truncate_unique_pending` + `crates/furnacedb-sql/src/exec.rs/select.rs`）：`claim_unique(prefix,owner,cursor)` 若被其他**仍活跃** owner 占用返回 `Error::LockConflict`，同 owner 重复 claim 保留最早 cursor；`truncate_unique_pending(owner,cursor)` 删除该 owner 且 `p.cursor >= cursor` 的登记。SQL `SQL { db, txn: Option<txn::Txn>, txn_err: Option<Error>, serializable: bool }`：`BEGIN`/`BEGIN TRANSACTION` 走 SI，`BEGIN [TRANSACTION] SERIALIZABLE` 映射 `Stmt::BeginSerializable` 并调 `begin_txn(true)`；`commit_txn`/`rollback_txn`/`close`/毒化回滚都清 `serializable`；`s_get`/`s_scan` 在 `serializable && txn` 时先登记 `note_read_key`/`note_read_prefix`（缺失键/空前缀也登记），因此 `&mut self`；`Sink::apply` 在事务内逐条 `t.set/t.delete`，autocommit 则组装 `kv::Batch` 调 `DB::apply`；`exec/query` 普通语句出错调用 `poison` 记录首错，`recovers_txn` 允许 `BEGIN/BEGIN SERIALIZABLE/COMMIT/ROLLBACK/ROLLBACK TO` 继续，`ROLLBACK TO` 清 `txn_err`；`load_schema` 在事务内用 `db.get` 取已提交 catalog 字节并 `note_schema`（读己之写仍走 `s_get`）；INSERT/UPDATE/DELETE 调 `note_row_write`；DROP/CREATE INDEX/REINDEX 调 `fence_table_rows`→`fence_rows`；`load_vector_centroids` 调 `note_read_key` 记录对质心键的读依赖；`SELECT FOR UPDATE` 走 `Txn::lock`（只允许单表无聚合/去重/连接形状）。`Drop for SQL` 回滚仍活跃事务。
- **快照 GC**（`db.rs:gc_group_with_snap` 与 `scan_compaction_survivors`）：compaction 读取 `self.snapshots`，若有快照取最老 `oldest = min`，对每个 user key 版本链调用 `gc_group_with_snap(entries, kept_idx, ..., oldest)`，保留快照线以上与快照可见链（含 merge 链完整性），其下被遮蔽历史才回收，避免长事务/快照读被压缩撕掉旧版。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/ab7f6f0-snapshot-txn.md` 记录首版快照事务与 SQL `BEGIN/COMMIT/ROLLBACK`（当时是 last-writer-wins，明确无冲突检测）；`.commit/a355461-first-committer-wins.md` 加入 `recent_writes` 冲突索引、FCW、`last_range_seq` 保守 fence、oldest-snapshot 版本 GC 与 metrics；`.commit/8b69c1e-mvcc-complete.md` 补齐行锁 NOWAIT、schema 冲突、`SeenSchema`、savepoint、poison 语义与 blob GC fail-closed；`.commit/9308f35-unique-index.md` 加入 `pending_unique` 占座与 savepoint 游标截断。这些 Zig 提交不在当前浅历史中，手记保留在 `.commit/`。
- **Rust 完整移植 `fbaf754`**：重写为 `crates/furnacedb-txn/src/lib.rs` 与 `crates/furnacedb-kv/src/db.rs` 的事务段，使用 typed `Error` + `Result`、`Option<SequenceNum>` 快照、`Txn::commit(self)/rollback(self)` 消费式状态转换与 `Drop` 自动回滚；`DB::commit_txn` 把冲突检查（点写/范围/读依赖/DDL 行栅栏/schema）与 `apply_locked` 合并到单次 DB 锁内，解决检查与提交分离的竞态（`.commit/fbaf754-rust-port.md` 记录的原子提交语义）。Rust 测试覆盖 `txn_read_your_writes_invisible_until_commit`、`txn_write_write_conflict`、`txn_schema_conflict`、`txn_row_locks`、`txn_savepoints`、`txn_register_unique_pending_and_savepoint_truncation`、`txn_fence_rows_conflicts_on_prefix_writes`、`concurrent_commits_same_key_serialize_atomically`，以及 SQL 侧 `txn_row_bearing_ddl_conflicts_with_concurrent_writes`、`vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids`。
- **严格可串行化扩展 `1474731`**：新增 `Stmt::BeginSerializable`/`SQL.serializable`、`Txn::note_read_prefix` 与 `read_prefixes`、`TxnCommitRequest.read_prefixes`，`DB::commit_txn_locked` 把读前缀与行栅栏合并做前缀验证并把读依赖纳入 `check_range`；测试覆盖写偏斜、只读幻影、索引回表读键隔离、缺失键/空前缀、默认 SI 兼容、`SAVEPOINT/ROLLBACK TO` 与回滚清理。详见 `../.algorithms/strict-serializability.md`、`../.commit/1474731-sql-strict-serializability.md`。
- **后续与继承修复**：Go 回审修复引入的原子提交/DDL 栅栏/读依赖语义被 Rust 移植（`fbaf754`）继承；PR #1 的 Rust 补齐 `c2c5a15` 修正 `TableReader::reopen` 并新增 `lazy_iterator_forward_backward_seek_clone_parity`，保证事务/快照 pin 住的迭代器在旧 SST 被压缩删除后克隆仍可读旧版本。`506addb` 的 review hardening 与 `6a0ad94`/`807fb27` 的 Raft 测试/成员安全修复不改变事务状态机，但共享同一份 `KvStore`/DB 基础语义。

## 6 动手玩

```sh
cargo test -p furnacedb-txn --lib txn_read_your_writes_invisible_until_commit
cargo test -p furnacedb-txn --lib txn_write_write_conflict
cargo test -p furnacedb-txn --lib txn_savepoints
cargo test -p furnacedb-txn --lib txn_row_locks
cargo test -p furnacedb-txn --lib txn_commit_failure_releases_locks_snapshot_and_unique_pending
cargo test -p furnacedb-txn --lib concurrent_commits_same_key_serialize_atomically
cargo test -p furnacedb-kv --lib db_commit_txn_concurrent_atomic
cargo test -p furnacedb-kv --lib db_transaction_hooks_and_atomic_commit
cargo test -p furnacedb-sql --lib sql_transaction_isolation_between_handles
cargo test -p furnacedb-sql --lib sql_savepoint_partial_rollback
cargo test -p furnacedb-sql --lib txn_row_bearing_ddl_conflicts_with_concurrent_writes
cargo test -p furnacedb-sql --lib vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids
```

小实验：两个事务改同一个 key，观察 first-committer-wins 与自动回滚释放快照：

```rust
use furnacedb_kv::{Options, DB};
use furnacedb_txn::{Error, Txn};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("furnacedb-ds-txn-demo");
    let db = DB::open(&dir, Options::for_tests())?;
    db.set(b"k", b"v0")?;

    let mut t1 = Txn::begin(&db)?;
    let mut t2 = Txn::begin(&db)?;
    t1.set(b"k", b"from-t1")?;
    t2.set(b"k", b"from-t2")?;
    assert_eq!(t1.get(b"k")?, b"from-t1".as_slice()); // 读己之写
    assert_eq!(t2.get(b"k")?, b"from-t2".as_slice());
    t1.commit()?; // 先交卷者胜
    assert_eq!(t2.commit(), Err(Error::WriteConflict));
    assert_eq!(db.get(b"k")?, b"from-t1".as_slice());
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    assert_eq!(db.get_metrics().write_conflicts, 1);
    db.close()?;
    Ok(())
}
```

再用 `cargo run --release -p furnacedb-cli -- sql <dir>` 试 `BEGIN; SAVEPOINT sp; INSERT ...; ROLLBACK TO sp; COMMIT;`，并用 `SELECT ... FOR UPDATE` 观察 `LockConflict`。

## 7 自测 3 问

1. first-committer-wins 在 `commit_txn_locked` 里具体检查哪些东西？为什么只读事务通常不冲突，但登记了读依赖的只读事务仍可能冲突？
   <details><summary>答案</summary>检查五类：写集 key 是否在 `recent_writes` 中有 `seq > begin_seq`；有写集或任一读依赖（`read_keys`/`read_prefixes`）时是否有 `last_range_seq > begin_seq` 的并发区间操作；`read_keys` 是否被点写；`read_prefixes`/`fence_prefixes` 前缀下是否有新写；`schemas` 观测的 catalog 字节是否仍等于当前已提交值。普通只读事务（默认 `BEGIN` 且未调用依赖登记）没有写集、schema/read_key/read_prefix 依赖，冲突检查不会命中，因此不会冲突；但若调用方显式登记了依赖，或 SQL 在 `BEGIN SERIALIZABLE` 下自动登记了读键/读前缀（例如只读扫描遇到并发插入/删除），并发写会让它在提交时 `WriteConflict`，这是有意把读依赖也纳入 FCW 以提供严格可串行化。</details>

2. `SAVEPOINT` 回滚哪些状态、保留哪些状态？为什么这样设计？
   <details><summary>答案</summary>`rollback_to` 截断 `ops` 到保存点长度、恢复保存点时的 `mirror` 深拷贝、按 `cursor >= batch_len` 截断 `pending_unique` 占座；保存点本身保留可重复回滚。行锁、`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences` 故意不撤回：它们只会让冲突检测更保守（多报冲突），不会漏掉真实并发写，符合 fail-safe；若撤回锁则可能出现“回滚后放锁但别的事务已按锁状态决策”的风险。</details>

3. 为什么 `DB::commit_txn` 要把冲突检查与 `apply_locked` 放在同一把锁？若拆开分别调用会怎样？
   <details><summary>答案</summary>冲突检查读取 `recent_writes/last_range_seq/get_at_locked`，应用批次又写入 WAL/memtable；若分两次持锁，两个事务可能同时通过检查后各自提交，或者在检查后、应用前被别的提交插队，first-committer-wins 失效。`commit_txn_locked` 在 `DB::run` 单次 `Mutex<DbInner>` 临界区内完成检查并调用 `apply_locked`，`Txn::commit` 只在成功/失败后做注销与释放，因此并发提交严格串行（测试 `concurrent_commits_same_key_serialize_atomically` 与 `db_commit_txn_concurrent_atomic`）。</details>

## 8 误区与扩展

- **误区 1：“快照隔离 = 可串行化”** → 纠正：默认 SI 仍允许写偏斜：T1 读 A、B 后写 A，T2 读 A、B 后写 B，两者写集不交可同时提交，FCW 拦不住；SQL 需显式用 `BEGIN [TRANSACTION] SERIALIZABLE`（opt-in 严格可串行化读集验证）或 `SELECT FOR UPDATE` 锁住读到的行，或应用层加约束/重试。`docs/22` 与 `../.algorithms/txn-si.md` 描述默认 SI，严格模式详见 `../.algorithms/strict-serializability.md`。
- **误区 2：“只读事务永远不参与冲突检查”** → 纠正：默认普通只读 `Txn::begin + get/scan` 没有写集与依赖登记，确实不会冲突；但 `read_keys`/`read_prefixes` 与 `row_fences` 是显式登记接口，`BEGIN SERIALIZABLE` 的 SQL 只读事务会自动登记它们，`DB::commit_txn` 对它们照样比较 `recent_writes`/`last_range_seq`，因此只读严格事务遇到并发插入/删除/更新也会 `WriteConflict`。
- **误区 3：“`commit` 失败后事务还能继续用/快照会泄漏”** → 纠正：`commit` 在任一错误分支调用 `abort_active`，注销活跃事务、释放行锁与 pending unique、释放快照并置状态 `RolledBack`；`Txn::commit(self)` 消费 self，之后类型上不能再操作，需重新 `begin`。`Drop` 对仍 `Active` 的事务也自动执行同一清理。
- **误区 4：“快照 pin 只影响 metrics，不影响磁盘”** → 纠正：`Snapshot` 会把 seq 放进 `DB.snapshots`，compaction 通过 `gc_group_with_snap` 以最老快照为界保留旧版本；长事务/未释放快照会放大空间并使旧 SST/Blob 延迟 GC，需关注 `Metrics.pinned_snapshots`，不要让事务或迭代器长期不释放。
- **下一步读**：[batch.md](./batch.md)（事务提交的原子载体）→ [secondary-index.md](./secondary-index.md)（唯一占座与索引维护）→ [.algorithms/txn-si.md](../.algorithms/txn-si.md)（快照隔离原理）→ [.algorithms/strict-serializability.md](../.algorithms/strict-serializability.md)（严格可串行化 opt-in）→ [docs/22-事务-快照隔离.md](../docs/22-事务-快照隔离.md) → [.commit/a355461-first-committer-wins.md](../.commit/a355461-first-committer-wins.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md) → [.commit/1474731-sql-strict-serializability.md](../.commit/1474731-sql-strict-serializability.md)。
