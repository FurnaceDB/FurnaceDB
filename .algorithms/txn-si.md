# 快照隔离、先提交者胜与严格可串行化

> 一句话：事务在 `BEGIN` 时固定 `begin_seq` 快照，写操作先进入草稿镜像与 batch；`COMMIT` 在单次 DB 锁内完成冲突校验并原子落盘。默认是快照隔离（SI）+ first-committer-wins；SQL 可用 `BEGIN [TRANSACTION] SERIALIZABLE` 显式开启严格可串行化（读集/读前缀/范围验证，见 [strict-serializability.md](strict-serializability.md)）。
>
> 源码：`crates/furnacedb-txn/src/lib.rs:Txn` 与 `src/{lifecycle,locks,write,read,deps,savepoint,error}.rs`（`locks/{row,table,write_checks}.rs`）、`crates/furnacedb-kv/src/db/txn.rs` 与 `db/txn/{tracker,commit,lifecycle,locks,wait}.rs`（`DB::begin_transaction/commit_txn/claim_unique/truncate_unique_pending`，事务簿记在 `TxnTracker`）、`crates/furnacedb-sql/src/{parse/lock.rs,exec.rs,exec/lock.rs,select/lock.rs}`。符号名为准。

## 1 生活比喻

学校自习室进门时先拍一张**馆藏目录照片**（`Txn::begin` 固定 `begin_seq`）：

- **只看照片 + 自己草稿**：整场写作业只按进门那张照片读（`DB::get_at(key, begin_seq)`），别人后来改书、搬书你看不见。自己的写先记进草稿（`mirror` 覆盖层 + `ops` 点操作列表），自己能读到（read-your-writes），提交前对外不可见。
- **交卷时结账**：`COMMIT` 把整篮草稿交给 `DB::commit_txn`。柜台在**同一把锁**里核对：改过的点键（`write_keys`）是否被别人在你进门后写过；是否存在并发区间操作（`last_range_seq`）；显式登记的读键/读前缀（`read_keys` / `read_prefixes`）、DDL 行前缀栅栏（`fence_prefixes`）与目录字节（`schemas`）是否变化。任一冲突就整单退回 `WriteConflict`，一行不落；全部通过才 `apply_locked` 原子持久化。
- **严格模式**：显式开启 `BEGIN SERIALIZABLE` 后，SQL 读路径会把读键与扫描前缀记入 `read_keys` / `read_prefixes`，让写偏斜（两事务各读一半、各写另一半）和幻影读在提交时暴露为 `WriteConflict`。
- **占座牌（行锁）**：`SELECT ... FOR UPDATE` 或 `Txn::lock` 以 NOWAIT 方式占用行主键；别人已占立即 `LockConflict`，同事务可重入，提交/回滚/`Drop` 自动释放。
- **书签（savepoint）**：记录 `ops` 长度 + `mirror` 深拷贝 + `unique_prefixes` 集合 + 独立唯一占位游标；`ROLLBACK TO` 截断之后的点操作、恢复镜像与唯一前缀依赖、撤销目标之后的 UNIQUE pending 占位并丢弃其后创建的书签，目标书签本身保留可重复回滚。
- **忘交卷自动作废**：`Txn` 的 `Drop` 若发现仍为 `Active`，自动 `abort_active` 释放快照 pin、行锁与 UNIQUE pending。

## 2 为什么需要它

| 不做 | 后果 | 本仓机制 |
|---|---|---|
| 无快照 | 长查询读到一半被并发写撕裂，不可重复读 | `Txn::begin` 用 Snapshot 固定 `begin_seq` |
| 无冲突检测 | 并发写同键后提交覆盖先提交，丢失更新 | first-committer-wins + `recent_writes` |
| 校验与 apply 分两把锁 | 两个事务同时通过检查后各自提交 | `DB::commit_txn` 单锁校验并应用 |
| 老快照钉住旧版本 | 旧版本永不回收，磁盘膨胀 | 最老快照感知 compaction GC + `pinned_snapshots` |
| 并发 DDL 改列 | 旧事务把旧结构行写进新表 | `note_schema` 首见字节比对 + `fence_rows` |
| 无行锁 / savepoint | 写冲突只能提交时发现；一错全事务报废 | NOWAIT 行锁、savepoint 与 UNIQUE pending 撤销 |
| 默认 SI 的隔离边界 | 写偏斜与幻影读仍可能发生 | 显式 `BEGIN [TRANSACTION] SERIALIZABLE` 读依赖验证 |

隔离保证一览：

| 维度 | 默认 SI | 显式严格模式 / 边界 |
|---|---|---|
| 快照读 | `begin_seq` 固定可见版本，重复读一致 | 要看新提交需开新事务 |
| 提交 | 单锁原子校验 + `apply_locked`，first-committer-wins | 默认不防写偏斜；严格模式追加读键/读前缀/范围验证 |
| 冲突面 | 点写 + 区间删除 + 读依赖 + 行前缀栅栏 + schema 字节 | 前缀/范围校验是保守 OCC，可能误报但不漏报 |
| 行锁/表锁 | S/U/X/IS/IX/SIX 多粒度锁，NOWAIT/Timeout/Forever，FIFO 队列与 wait-for 死锁检测，提交/回滚自动释放 | 自动提交变更语句通过隐式事务参与锁；纯 SELECT 无锁快照读 |
| GC | 最老快照之前的不可见历史可回收 | 长事务会推迟版本回收 |

## 3 怎么做

```text
BEGIN:
  (snap, id, begin_seq) = db.begin_transaction()
    // 单次 DB 锁内：last_seq -> 分配 id -> 注册活跃事务 -> 压入 snapshot
    // 防止并发 commit 在取快照与注册之间裁剪 recent_writes

读:
  get(key): 先看 mirror；merge-only 条目回查 db.get_at(key, begin_seq) 后由 merger 折叠
  scan_prefix(prefix): 以 snapshot=Some(begin_seq) 读快照行，再叠加 mirror
  （SQL 严格模式下，s_get/s_scan 在读取前先登记 read_keys/read_prefixes）

写:
  set/delete/merge: check_write_lock(key) -> ops.push(PointOp) + 更新 mirror
  lock(key/table/row/range): db.acquire_resource_lock(...)（等待/死锁/超时见 lock-manager）
  register_unique(prefix): db.claim_unique(prefix, id, cursor)
    + unique_prefixes.insert(prefix)（提交时作为前缀读依赖检查近期写）

COMMIT(self):
  build_commit_request:
    batch(ops) + write_keys(mirror.keys) + read_keys + read_prefixes
    + fence_prefixes(row_fences) + schemas(rows_written 查 schema_seen)
    + check_range = !write_keys.empty() || !read_keys.empty() || !read_prefixes.empty()
  db.commit_txn(req) // 单锁：写键冲突 -> 区间检查 -> 读键 -> 读前缀/行栅栏 -> schema -> apply_locked
  成功: unregister_txn + 释放 snapshot -> Committed
  失败: abort_active（注销事务、释放行锁/pending/快照）-> RolledBack

ROLLBACK(self) / Drop: abort_active -> RolledBack
SAVEPOINT sp: 记录 batch_len + mirror 深拷贝 + unique_prefixes 快照 + unique_cursor（重名 DuplicateSavepoint）
ROLLBACK TO sp: 截断 ops、恢复 mirror/unique_prefixes、truncate_unique_pending；sp 保留
RELEASE sp: 销毁书签（未知 NoSuchSavepoint）
```

## 4 源码实现与数据结构

`Txn` 持有 `db: kv::DB` 克隆、`id`、`begin_seq`、`snap: Option<kv::Snapshot>`、`ops: Vec<PointOp>`、`mirror: HashMap<Vec<u8>, MirrorOp>`、`sps: Vec<Savepoint>`、`schema_seen: HashMap<..., SeenSchema>`、`rows_written/read_keys/read_prefixes/unique_prefixes/row_fences: HashSet<Vec<u8>>` 与状态机 `Active | Committed | RolledBack`。`commit(mut self)`、`rollback(mut self)` 消费式转换，关闭后的任何操作返回 `TxnClosed`。

```rust
pub fn begin(db: &kv::DB) -> Result<Txn>;
pub fn get(&self, key: &[u8]) -> Result<Vec<u8>>;
pub fn get_opt(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Kv>>;
pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
pub fn delete(&mut self, key: &[u8]) -> Result<()>;
pub fn merge(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
pub fn lock(&mut self, key: &[u8]) -> Result<()>;
pub fn note_read_key(&mut self, key: &[u8]) -> Result<()>;
pub fn note_read_prefix(&mut self, prefix: &[u8]) -> Result<()>;
pub fn savepoint(&mut self, name: &[u8]) -> Result<()>;
pub fn rollback_to(&mut self, name: &[u8]) -> Result<()>;
pub fn release_savepoint(&mut self, name: &[u8]) -> Result<()>;
pub fn register_unique(&mut self, prefix: &[u8]) -> Result<()>;
pub fn commit(mut self) -> Result<()>;
```

- **快照与读己之写**：`begin` 调用原子的 `db.begin_transaction()`，在单次 DB 锁内固定 `begin_seq`、分配 `id`、登记活跃事务并挂上 RAII 快照释放钩子；不再分两步 `new_snapshot` + `register_txn`，堵住并发提交在两步之间裁剪 `recent_writes` 的竞态。`get_active` 命中 `mirror` 时按 `MirrorOp` 物化：`deleted` 返回不存在；有 merges 时把快照基值（或 SET base）与操作数交给 `db.merger().assemble`（newest-first）。`scan_prefix` 用 `IterOptions { prefix, snapshot: Some(begin_seq) }` 读快照行，再叠加镜像覆盖/删除/合并后按 key 升序返回。`Some(0)` 是合法空快照，不能与表示最新状态的 `None` 混用。
- **写入、行锁与唯一占位**：`set/delete/merge` 先 `check_active` 与 `check_write_lock`，再追加 `PointOp` 并更新 `mirror`（SET 清 merges、置 base、取消 deleted；DELETE 清 base/merges、置 deleted；MERGE 追加操作数）；SQL 表行写走 `set_in_table`/`delete_in_table`，会先在事务层取得表 IX 并检查/升级作用域行/范围/raw 弱锁。`lock*` 调用 `DB::acquire_resource_lock`，支持 S/U/X/IS/IX/SIX、`LockWait::{NoWait,Timeout,Forever}`、FIFO 与 deadlock 检测。`register_unique` 调用 `DB::claim_unique(prefix, id, next_unique_cursor)`（游标单调递增、与 `ops.len()` 解耦），其他活跃 owner 占用返回 `LockConflict`；成功时把 prefix 加入 `unique_prefixes`，提交时并入 `read_prefixes` 与 `recent_writes` 比对，防止“快照扫描未命中 + 对方已释放占座”的重复唯一值提交。
- **Schema 与读依赖**：`note_schema` 用 `or_insert_with` 只保留每表首次观测的已提交 catalog 字节；`note_row_write` 把表加入 `rows_written`；`fence_rows(table, prefix)` 同时登记 `rows_written` 与 `row_fences`；`note_read_key` / `note_read_prefix` 登记精确读键与前缀（空前配合法）。`build_commit_request` 收集 `write_keys`（`mirror.keys()`）、`read_keys`、`read_prefixes`、`fence_prefixes`，并为每个 `rows_written` 表查找 `schema_seen`，缺失返回 `SchemaUntracked`；`check_range` 在写集或任一读依赖非空时为 true。
- **Savepoint**：`savepoint(name)` 记录当前 `ops.len()`、`mirror.clone()`、`unique_prefixes.clone()` 与 `unique_cursor`；`rollback_to` 截断 `ops`、恢复 `mirror` 与 `unique_prefixes`、按 `sp.unique_cursor` 调用 `truncate_unique_pending` 并 `sps.truncate(idx + 1)` 丢弃其后书签。行锁、`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences` 故意不撤回，保持 fail-safe 超集；SQL 层 `ROLLBACK TO` 还会清 `txn_err` 治愈中毒状态。
- **提交校验与冲突索引**（`db/txn/commit.rs` + `tracker.rs`）：`DB::commit_txn` 在 `Arc<Mutex<DbInner>>` 单次锁内执行 `commit_txn_locked`：写键撞 `TxnTracker.recent_writes`（`seq > begin_seq`）→ 区间检查（`check_range` 且 `TxnTracker.last_range_seq > begin_seq`）→ 读键检查 → `read_prefixes` 与 `fence_prefixes` 串联前缀检查 → schema 当前字节比对 → `apply_locked`。任一冲突递增 `write_conflicts` 并返回 `TxnConflict`，由 `Txn::commit` 映射为 `WriteConflict` 并调用 `abort_active`。
- **近期提交索引维护**：`TxnTracker::record_commit` 仅在存在活跃事务时记录点写 `key -> base + i`，有区间操作时把 `last_range_seq` 抬到批末尾；`TxnTracker::prune_recent_writes(last_seq)` 以最老活跃事务 `begin_seq` 为地板裁剪；`TxnTracker::unregister` 清理活跃事务、行锁、pending unique 并裁剪索引。由于 `begin_transaction` 在单锁内原子完成快照与注册，裁剪地板覆盖所有可能持有旧快照的事务。
- **SQL 接入与事务中毒**：`SQL { db, session: TxnSession }`；`exec_stmt_autocommit` 为 autocommit 的 DDL/DML 开启隐式事务，使锁、schema 与唯一占位对单语句写入同样生效。`BEGIN` / `BEGIN TRANSACTION` 走默认 SI；`BEGIN [TRANSACTION] SERIALIZABLE` 解析成 `Stmt::BeginSerializable` 并置 `serializable`。`s_get` / `s_scan` 在该标志下先调用 `note_read_key` / `note_read_prefix`；`commit_txn`/`rollback_txn`/`close`/中毒回滚清标志。事务内首个普通语句错误写入 `txn_err` 并毒化事务，后续语句重放根错误，控制语句（`BEGIN`、`BEGIN SERIALIZABLE`、`COMMIT`、`ROLLBACK`、`ROLLBACK TO`）可恢复；`COMMIT` 遇到毒化事务会回滚并返回根错误。`SQL::Drop` 自动回滚活动事务。`SELECT ... FOR UPDATE` 仅允许单表、无 `DISTINCT`/聚合/连接，在 WHERE 后、LIMIT 前对主键行键加锁。
- **DDL 与向量索引协同**：DDL 锁策略在 `exec/lock.rs`，`CREATE INDEX`、`DROP INDEX`、`CREATE VECTOR INDEX`、`REINDEX`、`DROP TABLE` 等读整表操作调用 `fence_rows` 保护行前缀；`load_vector_centroids` 用 `note_read_key` 登记质心键依赖，使并发 `REINDEX` 与基于旧质心的写入在提交时冲突。`check_unique` 组合 `seen` 集合、`s_scan`（含本事务镜像）与 `check_unique_pending`，UPDATE 搬键时用旧键豁免自身。

## 5 在本仓库的演进

- **Zig 参考实现**：`ab7f6f0` 建立快照隔离闭环；`a355461` 引入 first-committer-wins、`recent_writes` / `last_range_seq`、最老快照 GC 与冲突指标；`8b69c1e` 补齐行锁、schema 冲突、savepoint 与 blob GC；`9308f35` 加入 UNIQUE pending 占位与游标撤销；`9130462` 修复 prune 时迭代器失效导致的假冲突。
- **Go 复审与 Rust 移植 `fbaf754`**：将写/范围/读依赖/行栅栏/schema 校验与 batch 应用合并进 `DB::commit_txn` 单锁临界区；Rust 版用 `Result`/typed `Error`、`Option<SequenceNum>` 快照、`Arc<Mutex<_>>` 与消费式 `Txn::commit(self)` 实现，`Drop` 自动回滚。
- **严格可串行化 `1474731`**：新增 `BEGIN [TRANSACTION] SERIALIZABLE`、`Txn::read_prefixes` / `note_read_prefix`、`TxnCommitRequest.read_prefixes`，把读键、读前缀与区间删除纳入单锁校验；默认 SI 语义与存储编码不变。详见 [strict-serializability.md](strict-serializability.md) 与 [设计手记](../.commit/1474731-sql-strict-serializability.md)。
- **KV 分层 `85366eb`**：`DbInner` 不再散落 6 个事务字段，统一由 `db/txn.rs:TxnTracker` 持有；锁、唯一占位与冲突索引继续在同一 `Mutex<DbInner>` 下变换，语义不变。
- **事务模块拆分 `115411c`**：`Txn` 类型与内部状态留在 `lib.rs`，`begin/commit/rollback/abort`、锁门面、读写/依赖/savepoint/错误分别迁入 `lifecycle/locks/write/read/deps/savepoint/error.rs`，测试整体移入 `tests.rs`；公开 API 与行为不变。
- **后续基础设施修复**：`c2c5a15` 补齐懒迭代器与 `TableReader::reopen` 在旧 SST 被压缩删除后的可读性（Linux `/proc/self/fd` 独立句柄），确保快照/事务钉住的迭代器克隆仍可读；该改动不改变事务语义。
- **锁与事务层级重构 `947bb76`**：原子 `DB::begin_transaction` 消除快照/注册竞态；唯一占位增加 `unique_prefixes` 提交依赖并随 savepoint 回滚恢复；SQL autocommit 改为隐式事务；模块拆分为 `locks/{mode,resource,policy,state,conflict,manager}`、`db/txn/{tracker,commit,lifecycle,locks,wait}` 与 `txn/locks/{row,table,write_checks}`。测试基线 **530 passed**。

## 6 动手玩

```sh
# 事务核心
cargo test -p furnacedb-txn --lib txn_read_your_writes_invisible_until_commit
cargo test -p furnacedb-txn --lib txn_write_write_conflict
cargo test -p furnacedb-txn --lib txn_savepoints
cargo test -p furnacedb-txn --lib txn_row_locks
cargo test -p furnacedb-txn --lib txn_register_unique_pending_and_savepoint_truncation
cargo test -p furnacedb-txn --lib concurrent_commits_same_key_serialize_atomically
# 严格可串行化
cargo test -p furnacedb-txn --lib txn_read_prefix_detects_phantom_writes_and_range_deletes
cargo test -p furnacedb-sql --lib sql_begin_serializable_syntax_and_controls
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict
cargo test -p furnacedb-sql --lib sql_default_begin_still_allows_write_skew
```

两个事务同时写同一键，先提交者胜，后者失败并自动释放快照与锁：

```rust
use furnacedb_kv::{DB, Options};
use furnacedb_txn::{Error, Txn};

let db = DB::open("/tmp/txn-lab", Options::for_tests()).unwrap();
let mut t1 = Txn::begin(&db).unwrap();
let mut t2 = Txn::begin(&db).unwrap();
t1.set(b"k", b"a").unwrap();
t2.set(b"k", b"b").unwrap();
assert_eq!(t1.get(b"k").unwrap(), b"a");
assert_eq!(t2.get(b"k").unwrap(), b"b"); // 读己之写
t1.commit().unwrap();
assert_eq!(t2.commit(), Err(Error::WriteConflict));
assert_eq!(db.get_metrics().pinned_snapshots, 0);
```

命令行可运行多语句事务脚本：

```sh
cargo run -p furnacedb-cli -- sql /tmp/tx \
  "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER); BEGIN; INSERT INTO t VALUES (1,7); ROLLBACK;"
```

## 7 自测 3 问

<details><summary>1. 先提交为什么能赢？后提交者还有机会吗？</summary>先提交者在 DB 锁内把 batch 落盘并推进 `last_seq`，`record_commit_locked` 把被写键记入 `recent_writes`。后提交者提交时发现其 `write_keys` / `read_keys` / `read_prefixes` / `fence_prefixes` / schema 在 `begin_seq` 后被修改，返回 `WriteConflict` 且不应用任何写入。它可以用新事务读取最新快照后重试。</details>

<details><summary>2. 保存点为什么不是嵌套事务？回滚点后锁和依赖怎么处理？</summary>savepoint 只保存外层事务的 `ops` 长度、`mirror` 与 `unique_prefixes` 深拷贝及独立唯一占位游标，没有独立提交、可见性或快照。`rollback_to` 截断后续写操作、恢复镜像与唯一前缀依赖、撤销目标之后的 UNIQUE pending 并丢弃其后创建的 savepoint；已取得的行锁和严格模式读依赖/schema 观测故意保留（超集 fail-safe，宁可多报冲突也不漏冲突）。</details>

<details><summary>3. 为什么提交校验与 batch 应用必须在同一把 DB 锁内？</summary>若先校验、释放锁后再应用，两个事务可能同时看到“无冲突”，随后先后落盘，first-committer-wins 失效。`commit_txn_locked` 在 `DB::run` 的单次 `Mutex<DbInner>` 临界区中完成全部校验和 `apply_locked`，使校验瞬间成为线性化点。</details>

## 8 误区与扩展

- **误解“快照隔离 = 拷贝整库”**：快照只是固定序列号与 pin，读时按版本过滤，零拷贝；成本是长事务会推迟旧版本回收。
- **误解“有了 SI 就没有并发异常”**：默认 `BEGIN` 只防写写冲突与丢失更新，仍允许写偏斜。需要严格可串行化时显式使用 `BEGIN [TRANSACTION] SERIALIZABLE`（乐观读集验证，冲突时 `WriteConflict` 重试）或对读到的行使用 `SELECT ... FOR UPDATE`。
- **误解“NOWAIT 行锁不是锁”**：NOWAIT 只是不排队，拿不到立即 `LockConflict`；拿到后排斥其他事务对同行键的写与加锁，并在提交/回滚/`Drop` 时释放。
- **误解“savepoint 可以跨事务或提交后使用”**：书签仅存在于当前 `Txn` 内存中；`commit(self)`/`rollback(self)` 消费事务后一律返回 `TxnClosed`。
- **误解“UNIQUE pending 是持久锁”**：它只在进程内活跃事务之间生效，崩溃后消失；持久唯一性由已提交索引条目、first-committer-wins 与提交时检查共同保证。
- **边界**：严格模式是保守 OCC，前缀与区间检查可能对无关并发写误报；执行器直接使用 `Txn` 时需显式 `note_read_key` / `note_read_prefix`。

继续读：[MVCC 事务数据结构](../.data-structures/mvcc-txn.md)、[严格可串行化](strict-serializability.md)、[SQL 执行器](sql.md)、[事务与快照隔离](../docs/22-事务-快照隔离.md)、[设计手记](../.commit/1474731-sql-strict-serializability.md)。
