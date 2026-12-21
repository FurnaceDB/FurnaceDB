# 自习室旧地图与结账小票：快照隔离、先提交者胜、行锁与保存点

> 一句话：事务进门先钉住一个序列号快照，写先进草稿镜像与 batch，提交时在 DB 的单次锁内完成冲突校验与原子落盘——后提交者撞上先提交者就 `WriteConflict` 重来；默认是快照隔离（SI），SQL `BEGIN [TRANSACTION] SERIALIZABLE` 可选启用读集/读前缀验证（见 [strict-serializability.md](strict-serializability.md)）。实现见 `crates/furnacedb-txn/src/lib.rs:Txn` 与 `crates/furnacedb-kv/src/db.rs:DB::commit_txn/try_lock/claim_unique/truncate_unique_pending`，SQL 接线在 `crates/furnacedb-sql/src/exec.rs:SQL`。符号名为准。

## 1 生活比喻

学校自习室允许每个人进门时先拍一张**馆藏目录照片**（`Txn::begin` 固定 `begin_seq`）：

- **只看照片 + 自己草稿**：整场写作业只按进门那张照片读（`get_at(key, begin_seq)`）；别人后来把书改了、搬了，你看不见。自己写的内容先写进一本草稿（`mirror` 覆盖层 + `ops` 点操作列表），自己能看到（read-your-writes），但还没上架（`commit` 前对外不可见）。
- **交卷时的结账柜台**：`COMMIT` 时把整篮草稿递进柜台（`DB::commit_txn`）。收银员在**同一把锁**里逐项核对：你改过的每个点键（`write_keys`）在你进门后有没有被别人提交过？有没有人做过范围删除（`last_range_seq`）？你声明依赖的读键（`read_keys`）与读前缀（`read_prefixes`，opt-in 严格可串行化时由 SQL 自动登记）、整表前缀栅栏（`fence_prefixes`）与目录字节（`schemas`）有没有变？任何一项冲突 -> 整单退回 `WriteConflict`，一行不落；全过 -> 整篮一次性贴上墙（`apply_locked` 原子持久化），先到先得（first-committer-wins）。
- **占座牌（行锁）**：`SELECT ... FOR UPDATE` 或 `Txn::lock` 是“我把这张桌子占了”的牌子，**NOWAIT**：别人已占就立刻 `LockConflict`，不排队不等；同事务可重入，提交/回滚/`Drop` 自动摘牌。
- **书签（savepoint）**：写一半夹一张书签（记录 `ops` 长度 + 深拷贝当前 `mirror`）；写坏了撕回书签（截断 `ops`、恢复 `mirror`、按游标撤销未提交 UNIQUE 占位），书签本身还在，可以反复回滚；它不是嵌套事务，提交仍随外层一次落盘。
- **忘交卷自动作废**：`Txn` 的 `Drop` 发现仍是 `Active` 就自动 `abort_active`——释放快照 pin、注销活跃事务、清掉行锁与 UNIQUE pending，不让一个被遗忘的事务钉死 GC。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 无快照 | 不可重复读/幻读，长查询读到一半被并发写撕裂 | `ab7f6f0`：`Txn::begin` 钉 Snapshot、草稿覆盖层 |
| 无冲突检查 | 并发写同键后提交覆盖先提交，丢更新 | `a355461`：first-committer-wins + `recent_writes` |
| 无版本回收 | 老快照钉住后旧版本永不回收，磁盘涨 | `a355461`：oldest-snapshot 感知 GC + `pinned_snapshots` |
| 先查冲突再另锁 apply | 两个提交同时通过检查，后写覆盖前写 | `fbaf754`（继承 Go 复审修复）：`DB::commit_txn` 单锁原子校验+应用 |
| 无行锁 | 抢同一行只能等提交后才吵架，重试风暴 | `8b69c1e`：`try_lock`/`locked_by_other` NOWAIT |
| 无 schema 冲突检查 | 并发 DDL 改列后旧事务把“毒行”写进新表 | `8b69c1e`：`note_schema` 首见字节比对 |
| 无 savepoint/唯一占位撤销 | 一错全事务报废；回滚后幽灵 UNIQUE 占位挡路 | `8b69c1e`、`9308f35`：savepoint + `truncate_unique_pending` |
| 脏数据行栅栏缺失 | 并发 `DROP TABLE`/`CREATE INDEX`/`REINDEX` 与行写交错 | `fbaf754`（继承 Go 复审修复）：`fence_rows` + 向量质心 `note_read_key` |
| prune 边遍历边删 | 冲突索引残留旧 seq，无辜事务假冲突 | `9130462`：两阶段 prune（Rust `Vec::retain` 语义自然安全） |

## 3 怎么做

```text
BEGIN:
  snap = db.new_snapshot() -> begin_seq = snap.seq（钉住，Drop/commit/rollback 释放）
  id = db.next_txn_id(); db.register_txn(id, begin_seq)
读:
  get(key): 看 mirror；merge-only 条目回查 db.get_at(key, begin_seq) 后按 merger 折叠
  scan_prefix(prefix): new_iter(snapshot=Some(begin_seq)) 读快照行，再叠加 mirror
写:
  set/delete/merge: check_write_lock(key) -> ops.push(PointOp) + 更新 mirror
  lock(key): db.try_lock(key, id)（他人活锁即 LockConflict）
  register_unique(prefix): db.claim_unique(prefix, id, ops.len())
COMMIT(self):
  build_commit_request: batch(ops) + write_keys(mirror.keys) + read_keys + read_prefixes
    + fence_prefixes + schemas(rows_written 每表查 schema_seen，缺失报 SchemaUntracked)
    + check_range = !write_keys.empty() || !read_keys.empty() || !read_prefixes.empty()
  db.commit_txn(req)  // 单锁内：点写冲突 -> 区间 fence -> 读键 -> 前缀(读/行栅栏) -> schema -> apply_locked
  成功: unregister_txn + 释放 snapshot -> Committed
  失败: abort_active（unregister + 释放 snapshot + 释放锁/pending） -> WriteConflict/Kv
ROLLBACK(self) / Drop: abort_active -> RolledBack
SAVEPOINT sp: 重名 DuplicateSavepoint；保存 ops.len() + mirror.clone()
ROLLBACK TO sp: ops.truncate(batch_len); db.truncate_unique_pending(id, batch_len); mirror 恢复
RELEASE sp: 删除书签
```

| 隔离保证 | 本仓语义 | 不保证 |
|---|---|---|
| 快照读 | `begin_seq` 固定可见版本，重复读一致 | 最新读（要看新提交需新事务） |
| 提交 | 单锁原子校验 + `apply_locked`，先提交者胜；`BEGIN SERIALIZABLE` 追加读集验证 | 默认 `BEGIN` 仍不防写偏斜（需显式 opt-in） |
| 冲突面 | 点写 + 范围删除 fence + 读键/读前缀 + 行前缀栅栏 + 目录字节 | 谓词级精确冲突（前缀/范围 fence 是保守误杀） |
| 锁 | 行级 NOWAIT，自锁可重入 | 阻塞等待/死锁检测/锁升级 |
| GC | 最老快照之前的不可见历史可回收 | 长事务钉住水位会拖慢/停滞回收 |

## 4 源码实现

`Txn` 拥有 `db: kv::DB`（廉价 `Arc` 克隆）、`snap: Option<kv::Snapshot>`（RAII，drop 触发释放回调）、`ops: Vec<PointOp>`、`mirror: HashMap<Vec<u8>, MirrorOp>`、`sps: Vec<Savepoint>`、`schema_seen/rows_written/read_keys/read_prefixes/row_fences` 集合与状态机 `State { Active, Committed, RolledBack }`。`commit(mut self)`、`rollback(mut self)` 以消费 `self` 的方式防止关闭后误用；状态关闭后的任何操作返回 `Error::TxnClosed`，底层存储错误包装为 `Error::Kv(kv::Error)`，冲突为 `Error::WriteConflict`。

```rust
pub fn begin(db: &kv::DB) -> Result<Txn>;
pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
pub fn merge(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
pub fn savepoint(&mut self, name: &[u8]) -> Result<()>;
pub fn rollback_to(&mut self, name: &[u8]) -> Result<()>;
pub fn commit(mut self) -> Result<()>;
impl Drop for Txn { /* Active 自动 abort_active */ }
```

- **快照与读己所写**：`begin` 先 `new_snapshot()` 再 `register_txn`；注册失败立刻 `release_snapshot` 避免泄漏 pin。`get_active` 先看 `mirror`：`deleted` 返回 NotFound；有 `merges` 时把快照基或 `base` 与新到操作数交给 `db.merger().assemble`（newest-first 传入）。`scan_prefix` 用 `IterOptions { prefix, snapshot: Some(begin_seq) }`（`Some(0)` 是合法空快照，不能与“最新”的 `None` 混用），读完快照后叠加所有覆盖项并按 key 字节升序输出。`get_opt` 把 `NotFound` 映射 `Ok(None)`，`get` 保留 `Err(Error::Kv(kv::Error::NotFound))`；空值 `Some(vec![])` 与不存在严格区分。
- **提交原子性**：`build_commit_request` 把 `ops` 顺序重放成 `kv::Batch`（保留 merge 顺序与 savepoint 截断语义），`write_keys` 取 `mirror` 全部键（包含只 merge 的键），读依赖包含 `read_keys` 与 `read_prefixes`（`check_range` 只要存在写键或任一读依赖即为 true），`rows_written` 中每张表必须在 `schema_seen` 有首见记录，否则 `SchemaUntracked`；`FenceRows` 还会把表加入 `rows_written`，所以缺 schema 同样大声报错。`DB::commit_txn` 通过 `run` 拿单把内部锁执行 `commit_txn_locked`：依次检查 `recent_writes[k] > begin_seq`（点写）、`check_range && last_range_seq > begin_seq`、读键、读前缀/`fence_prefixes` 共用前缀遍历（遍历 `recent_writes` 匹配前缀）、目录键当前值是否等于首见 `Some(bytes)`/`None`，全过才 `apply_locked`；`Txn::commit` 把 `kv::Error::TxnConflict` 映射为 `WriteConflict`，其余错误 `abort_active` 后原样返回。
- **冲突索引与 prune**：`DB` 维护 `recent_writes: HashMap<Vec<u8>, SequenceNum>` 与 `last_range_seq`，仅在存在活跃事务时记录提交（`record_commit_locked`，autocommit 快路径零开销），`unregister_txn` 后 `prune_recent_writes_locked` 以最老活跃 `begin_seq` 为地板清理过期项（`retain` 两阶段语义，避免旧 Zig 版边遍历边删导致假冲突，见 `9130462`）。`active_txns` 是 `Vec<ActiveTxn { id, begin_seq }>`，按 id 注销，修掉了按 seq 值删除的歧义。
- **行锁、唯一占位与 savepoint**：`try_lock` 若持有者是他人且仍 live 返回 `LockConflict`，同 owner 重入，持有者已退出的 stale 锁可被覆盖；`locked_by_other` 用于写前 `check_write_lock`。`claim_unique(prefix, owner, cursor)` 检查其他 live owner 的 pending 冲突，同 owner 重claim 保留最早 `cursor`；`unregister_txn` 统一释放行锁与 pending；`truncate_unique_pending(owner, cursor)` 在 `rollback_to` 时删掉 `cursor >= sp.batch_len` 的占位。savepoint 重名报 `DuplicateSavepoint`，未知名字报 `NoSuchSavepoint`；`rollback_to` 恢复 `mirror` 与 `ops` 但故意保留已取得的行锁与 schema 笔记（超集 fail-safe：宁可多锁大声冲突，不可漏锁静默错）。
- **SQL 集成与事务毒化**：`SQL { db, txn: Option<txn::Txn>, txn_err: Option<Error>, serializable: bool }`；`BEGIN`/`BEGIN TRANSACTION` 调 `Txn::begin` 走 SI，`BEGIN [TRANSACTION] SERIALIZABLE` 解析成 `Stmt::BeginSerializable` 并在 `begin_txn(true)` 置标志；`COMMIT` 取出事务提交，`ROLLBACK` 调 `rollback(self)`，`SAVEPOINT/ROLLBACK TO/RELEASE` 映射到同名方法，`commit_txn`/`rollback_txn`/`close`/毒化回滚都会清掉 `serializable`。`s_get`/`s_scan` 仅在 `serializable && txn` 时先调 `Txn::note_read_key`/`note_read_prefix` 再走快照/镜像读（缺失键和空前缀也登记）。事务内普通语句出错后 `poison` 只记录第一个根错误，后续 `exec/query` 直接重放该错误；`ROLLBACK`/`ROLLBACK TO` 是恢复路径（`ROLLBACK TO` 清 `txn_err`），`COMMIT` 遇到毒化事务会回滚并返回根错误。`Drop for SQL` 自动回滚活动事务。`SELECT ... FOR UPDATE` 要求处于事务中，且限制为单表、无 `DISTINCT`/聚合/连接；在 `WHERE` 过滤后、`LIMIT` 截断前逐行对主键 `row_key` 加锁（pre-LIMIT 超集加锁），形状不合法返回 `ForUpdateUnsupported`，无事务返回 `NoTransaction`。
- **与 DDL/向量索引的协同**：SQL 的 `CREATE INDEX`、`DROP INDEX`、`CREATE VECTOR INDEX`、`REINDEX`、`DROP TABLE` 等读整表操作会 `fence_rows` 栅栏住行前缀；`load_vector_centroids` 把质心键 `note_read_key` 记为读依赖，使并发 `REINDEX` 与使用旧质心的写入在提交时冲突（测试 `vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids`）。`sql` 侧唯一性检查 `check_unique` 组合 `seen` 集合、`s_scan`（含本事务 overlay）与 `check_unique_pending`，UPDATE 搬键时用 `ignore_key` 豁免自家旧条目。

## 5 在本仓库的演进

- **Zig 参考实现**：`ab7f6f0` 立快照隔离最小闭环（`begin` pin 快照、草稿镜像、原子提交、SQL `BEGIN/COMMIT/ROLLBACK`）；`a355461` 把后写覆盖改为 first-committer-wins，加 `recent_writes`/`rangeConflicted`、最老快照感知 GC 与 `write_conflicts`/`pinned_snapshots` 指标；`8b69c1e` 补齐行锁、schema 冲突、savepoint 与 fail-closed blob GC；`9308f35` 加 UNIQUE pending 声明与 savepoint 游标撤销；`9130462` 修 `pruneRecentWrites`/`removePendsOf` 迭代器失效导致的假冲突。
- **Go 复查修复（Rust 移植 `fbaf754` 继承）**：把 `WriteConflict`、范围、读依赖、行栅栏、schema 字节校验与 batch 应用合并为一个 `CommitTxn` 单锁原子操作，修复“先检查后另锁 apply”的竞态；补 `note_read_key`/`fence_rows` 支撑 DDL 与向量质心冲突；该修复被 Rust 移植完整吸收（`DB::commit_txn`/`TxnCommitRequest`，`sql` 回归见 `crates/furnacedb-sql/src/tests/review.rs`）。
- **Rust 完整移植 `fbaf754`**：`Txn::commit(self)` / `rollback(self)` 消费式状态转换，`Drop for Txn` 自动回滚，`TxnCommitRequest` + `DB::commit_txn` 单锁校验应用；`Snapshot` 用 `Option<SequenceNum>`/`with_release` 回调 RAII 释放；测试 `concurrent_commits_same_key_serialize_atomically` 用多线程屏障 25 轮验证任意并发提交恰有一个成功。
- **严格可串行化扩展 `1474731`**：在保持默认 SI 不变的前提下，新增 `BEGIN [TRANSACTION] SERIALIZABLE`、`Txn::note_read_prefix`/`read_prefixes`、`TxnCommitRequest.read_prefixes` 与 `commit_txn_locked` 前缀/范围读验证；SQL 的 `s_get`/`s_scan` 在 `serializable` 事务内自动登记依赖（含缺失键与空前缀），提交时写偏斜、幻影、索引/目录/向量 posting 变更或并发区间删除都会 `WriteConflict`。详见 [strict-serializability.md](strict-serializability.md)、[.commit/1474731-sql-strict-serializability.md](../.commit/1474731-sql-strict-serializability.md) 与 [.data-structures/mvcc-txn.md](../.data-structures/mvcc-txn.md)。
- **后续与周边**：`c2c5a15`补 KV 懒迭代器 clone/reopen（Linux `/proc/self/fd` 回退），保证旧快照迭代器在 SST 被压缩删除后仍可克隆读取；`9308f35` 的 SQL `check_unique` 与 savepoint 占位撤销在 Rust `sql_transactional_unique_reuse_after_delete` / `txn_register_unique_pending_and_savepoint_truncation` 中继续有回归覆盖。

## 6 动手玩

```sh
# 事务核心：冲突、savepoint、行锁、唯一占位、快照 pin、并发提交
cargo test -p furnacedb-txn --lib txn_write_write_conflict
cargo test -p furnacedb-txn --lib txn_savepoints
cargo test -p furnacedb-txn --lib txn_row_locks
cargo test -p furnacedb-txn --lib txn_register_unique_pending_and_savepoint_truncation
cargo test -p furnacedb-txn --lib txn_commit_failure_releases_locks_snapshot_and_unique_pending
cargo test -p furnacedb-txn --lib txn_snapshot_pins_released
cargo test -p furnacedb-txn --lib concurrent_commits_same_key_serialize_atomically
# SQL 层事务、FOR UPDATE、savepoint 与 CLI
cargo test -p furnacedb-sql --lib sql_transaction_write_conflict
cargo test -p furnacedb-sql --lib sql_transaction_schema_conflict
cargo test -p furnacedb-sql --lib sql_select_for_update_locks_rows
cargo test -p furnacedb-sql --lib sql_savepoint_partial_rollback
cargo test -p furnacedb-sql --lib vector_index_reindex_conflicts_with_concurrent_writer_read_of_centroids
# 严格可串行化 opt-in（读键/读前缀/范围验证）
cargo test -p furnacedb-txn --lib txn_read_prefix_detects_phantom_writes_and_range_deletes
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_default_begin_still_allows_write_skew
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict

# 命令行：多语句脚本会走 exec_script 回退
cargo run -p furnacedb-cli -- sql /tmp/tx "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
cargo run -p furnacedb-cli -- sql /tmp/tx "BEGIN; INSERT INTO t VALUES (1,7); ROLLBACK;"
cargo run -p furnacedb-cli -- sql /tmp/tx "SELECT * FROM t;"
```

小实验（Rust 测试片段）：两个事务同时写同一键，先 `commit` 的赢，后者失败且自动释放快照与锁：

```rust
use furnacedb_kv::{DB, Options};
use furnacedb_txn::{Error, Txn};

let dir = std::env::temp_dir().join("txn-lab");
let _ = std::fs::remove_dir_all(&dir);
let db = DB::open(&dir, Options::for_tests()).unwrap();
let mut t1 = Txn::begin(&db).unwrap();
let mut t2 = Txn::begin(&db).unwrap();
t1.set(b"k", b"a").unwrap();
t2.set(b"k", b"b").unwrap();
t1.commit().unwrap();
assert_eq!(t2.commit(), Err(Error::WriteConflict));
assert_eq!(db.get_metrics().pinned_snapshots, 0);
```

## 7 自测 3 问

<details><summary>1. 先提交为什么能赢？后提交者还有机会吗？</summary>先提交者在 `DB` 锁内把 batch 落盘并推进 `last_seq`，`record_commit_locked` 把被写键记入 `recent_writes`。后提交者的 `commit_txn_locked` 发现其 `write_keys/read_keys/fence` 或 schema 在 `begin_seq` 之后被改，返回 `TxnConflict` -> `WriteConflict`，不应用任何一行。它可以在失败后开新事务重读最新快照再试。</details>
<details><summary>2. 保存点为什么不是嵌套事务？行锁和唯一占位在回滚点后怎么处理？</summary>savepoint 只是外层事务的 `ops` 长度 + `mirror` 深拷贝，不拥有独立提交/可见性/快照；提交仍由外层一次 `commit` 完成。`rollback_to` 截断 `ops` 并恢复 `mirror`，同时按 `batch_len` 游标 `truncate_unique_pending` 撤掉之后登记的 UNIQUE 前缀；已取得的行锁与 schema 笔记故意保留（多锁只会带来显式 `LockConflict`，漏锁则可能静默破坏约束）。</details>
<details><summary>3. 为什么提交校验和 batch 应用必须放进同一个 DB 锁内？</summary>若先调 `has_conflict` 检查、释放锁后再 `apply`，两个事务可能在同一时刻都看到“无冲突”，随后先后落盘，后写静默覆盖先写（lost update）。`DB::commit_txn` 把点写、区间、读键、前缀栅栏、schema 比对与 `apply_locked` 都包在一次 `run` 锁内，使冲突判定与写入成为不可分割的临界区。</details>

## 8 误区与扩展

- **误解“快照隔离 = 拷贝整库”**：错。快照只是一个固定的序列号，读时按版本过滤，零拷贝；真正的成本是它钉住压缩 GC 的水位，长事务会保留更多旧版本。
- **误解“有了 SI 就不会有并发异常”**：错。默认 `BEGIN`/`Txn::begin` 是 SI + first-committer-wins，只检查写写冲突（以及显式登记的读依赖/行栅栏），仍允许写偏斜（A、B 各读对方余额再各自扣款，写集不相交）。SQL 可用 `BEGIN [TRANSACTION] SERIALIZABLE` 启用读键+读前缀+范围的乐观验证（冲突 abort 返回 `WriteConflict` 重试），也可用 `SELECT ... FOR UPDATE` 显式锁；前缀/范围验证是保守的，可能对无关并发写误报。
- **误解“NOWAIT 锁等于没有锁”**：错。NOWAIT 只是拒绝排队等待，拿不到立刻 `LockConflict`；拿到后同样排斥其他事务的 `set/delete/merge/lock`，并在提交、回滚、`Drop` 时释放，用于显式避免死锁与等待风暴。
- **误解“savepoint 可以跨事务/提交后继续回滚”**：错。书签只存在于当前 `Txn` 的内存中，且 `commit(self)`/`rollback(self)` 消费事务后任何操作都返回 `TxnClosed`；提交后的回滚只能靠新事务覆盖写。
- **误解“UNIQUE 占位是全局持久锁”**：错。pending unique 声明只在进程内活跃事务间生效，进程崩溃即失；跨进程/提交后的唯一性靠已提交索引条目、FCW 与提交时前缀扫描/约束检查，二者互补。
- 继续读：结构侧 `../.data-structures/mvcc-txn.md`；严格可串行化 `strict-serializability.md`；用户故事 `../docs/22-事务-快照隔离.md`；SQL 篇 `sql.md`；手记 `../.commit/ab7f6f0-snapshot-txn.md`、`../.commit/a355461-first-committer-wins.md`、`../.commit/8b69c1e-mvcc-complete.md`、`../.commit/9308f35-unique-index.md`、`../.commit/9130462-audit-prune-fix.md`、`../.commit/fbaf754-rust-port.md`、`../.commit/c2c5a15-pr1-rust-parity.md`、`../.commit/1474731-sql-strict-serializability.md`。
