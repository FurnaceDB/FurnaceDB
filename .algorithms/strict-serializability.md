# 严格可串行化：显式读集与读前缀验证

> 一句话：SQL 事务可用 `BEGIN [TRANSACTION] SERIALIZABLE` 显式开启严格可串行化；事务在 `s_get` / `s_scan` 时登记精确读键和读前缀，`COMMIT` 在 `DB::commit_txn_locked` 的同一把锁内验证写集、读依赖、区间删除与 schema，冲突返回 `WriteConflict` 并回滚，全部通过才原子应用写批。
>
> 源码锚点：`crates/furnacedb-sql/src/{parse,exec}.rs:Stmt::BeginSerializable/SQL::s_get/s_scan`、`crates/furnacedb-txn/src/lib.rs:Txn::note_read_prefix/build_commit_request`、`crates/furnacedb-kv/src/db.rs:TxnCommitRequest`、`crates/furnacedb-kv/src/db/txn/{commit,tracker}.rs:commit_txn_locked/TxnTracker.recent_writes`。符号名为准，行号会漂移。

## 1 生活比喻

默认的快照隔离（SI）像进门先拍一张馆藏照片：

- 整个事务只按这张照片阅读（`begin_seq` 快照），写操作先记在自己的草稿里；
- 结账时柜台只查“我改过的书有没有被别人动过”（`write_keys`），以及少量显式登记的依赖。

问题是：如果两个事务各读了对方准备修改的书，再分别修改自己读过的另一本，两人的写集没有交集，柜台会全部放行，结果却不符合任何串行顺序——这就是写偏斜（write skew）；并发插入新书造成的幻影行（phantom）也会漏掉。

严格可串行化在结账时多核对一张**借阅清单**：

- 每次 `s_get(key)` 记下读过的精确键（包括发现它不存在）；
- 每次 `s_scan(prefix)` 记下看过的前缀书架（包括扫描结果为空）；
- `COMMIT` 在同一把 DB 锁里检查清单中的键和前缀是否在 `begin_seq` 后被并发事务点写、插入、删除或区间删除；任一命中就整事务回滚 `WriteConflict`，绝不留半批写入；
- 只读事务同样受保护：若它读完后有人修改了它的读集，提交时会失败并由应用重试。

## 2 为什么需要它

严格可串行化（strict serializability）要求存在一个尊重真实时间的串行执行顺序：若事务 T1 在 T2 开始前已提交，则 T1 在顺序中排在 T2 之前，且所有并发事务的结果等价于按该顺序串行执行。

| 场景 | 默认 SI（写集 + first-committer-wins） | 显式严格模式 |
|---|---|---|
| 写偏斜：T1 读 A 写 B，T2 读 B 写 A | 写集不相交，可同时提交 | 任一方的读键/读前缀被对方改写，后提交者冲突 |
| 幻影读：扫描后并发插入新行 | 新行键不在写集中，不冲突 | 扫描前缀下出现新写，后提交者冲突 |
| 缺失键依赖：查到“不存在”后并发插入 | 无写冲突，不冲突 | `s_get` 先登记缺失键，插入命中读键即冲突 |
| 并发 `delete_range` | 只影响显式写键检查 | 读依赖触发 `last_range_seq` 保守检查 |
| 校验通过后、写批前被插队 | 若分开两把锁会漏冲突 | 校验与 `apply_locked` 在同一把 DB 锁内完成 |

默认 `BEGIN` 仍保持 SI：现有 API、测试和只写事务的语义与成本不变；需要严格保证的事务显式选择加入。

## 3 怎么做

### 3.1 语法与事务状态

```sql
BEGIN SERIALIZABLE;            -- 或 BEGIN TRANSACTION SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 2;
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
COMMIT;                        -- 读依赖被并发改变 -> WriteConflict；否则原子提交
```

- 解析器把 `BEGIN [TRANSACTION] SERIALIZABLE` 解析为 `Stmt::BeginSerializable`；`BEGIN` / `BEGIN TRANSACTION` 仍为 `Stmt::Begin`。
- `SQL.serializable = true` 仅对当前显式事务生效；`COMMIT`、`ROLLBACK`、`close`、中毒事务回滚都会清除该标志。
- `SAVEPOINT` / `ROLLBACK TO` 不改变 `serializable`；读依赖在 savepoint 回滚后按 fail-safe 超集保留，可能带来保守冲突但不会漏检。
- `recovers_txn` / `is_control_stmt` 将 `BeginSerializable` 视作事务控制语句，中毒事务仍可通过控制语句恢复。

### 3.2 读路径登记

```text
SQL::s_get(key):
  if SQL.serializable && txn active:
      txn.note_read_key(key)       // 先登记再读取；NotFound 也登记
  txn ? txn.get(key) : db.get(key)

SQL::s_scan(prefix):
  if SQL.serializable && txn active:
      txn.note_read_prefix(prefix) // 先登记再扫描；空前缀也合法
  txn ? txn.scan_prefix(prefix) : db.new_iter(prefix)
```

| SQL 读取路径 | 登记的依赖 | 能捕获的并发修改 |
|---|---|---|
| 点键读取 `s_get(key)`（唯一性检查、索引回表、catalog/质心键等） | `read_keys` | 同 key 的更新、删除、插入 |
| 行表扫描 `row_prefix(table)`（含当前主键 WHERE 过滤） | `read_prefixes` | 任意行插入、删除、更新 |
| 二级索引 seek `index_prefix(...)` | `read_prefixes` 索引前缀 + 回表 `read_keys` | 新索引条目（幻影）+ 行更新 |
| 目录视图 / DDL 扫描 | `read_prefixes` 目录前缀 + catalog `read_keys` | 并发建表、删表、建索引 |
| 向量 IVF posting 扫描 | `read_prefixes` posting 前缀 + 质心 `read_keys` | 新行 posting、删除、`REINDEX` |
| `load_schema` 读取目录字节 | `Txn::note_schema` 字节校验 + catalog 读键 | 并发 DDL 修改 schema |

所有 SQL 行、索引、catalog 和向量 posting 都是同一 KV 字节空间中的用户键，因此前缀校验只需在 `recent_writes` 中做 `starts_with` 匹配，无需额外反向索引。

### 3.3 提交验证算法

```text
build_commit_request():
  write_keys    = mirror.keys()
  read_keys     = read_keys
  read_prefixes = read_prefixes
  fence_prefixes = row_fences
  schemas       = schema_seen 观测字节
  has_reads     = !read_keys.empty() || !read_prefixes.empty()
  check_range   = !write_keys.empty() || has_reads

DB::commit_txn_locked(req):          // 持有 Arc<Mutex<DbInner>> 的同一把锁
  1. write_key ∈ recent_writes 且 seq > begin_seq?          -> TxnConflict
  2. check_range && (write_keys 或 has_reads 非空)
       && last_range_seq > begin_seq?                       -> TxnConflict
  3. read_key ∈ recent_writes 且 seq > begin_seq?           -> TxnConflict
  4. any pfx in read_prefixes ∪ fence_prefixes:
       any (key, seq) in recent_writes:
         seq > begin_seq && key.starts_with(pfx)?            -> TxnConflict
  5. schemas 当前 catalog 字节 != 观测字节                     -> TxnConflict
  6. apply_locked(&mut batch)       // WAL + memtable 原子提交
```

- 任一步失败都会递增 `metrics.write_conflicts` 并返回 `kv::Error::TxnConflict`；SQL 将其映射为 `WriteConflict`，事务自动回滚，不应用任何写入。
- `recent_writes` 只在存在活跃事务时由 `record_commit_locked` 记录每个点操作的 `key -> seq`（含 delete）；batch 内有区间删除或区间键操作时把 `last_range_seq` 抬到该批末尾。`prune_recent_writes_locked` 以最老活跃事务的 `begin_seq` 为地板裁剪，既不会误删仍被需要的历史，也不会无限增长。
- 读依赖也会触发区间检查：即使事务只读或只做点查，只要登记了读键/读前缀，`check_range` 就为 true。区间删除不枚举点键，因此 `last_range_seq > begin_seq` 作为全局保守条件会拒绝可能受影响的严格事务。
- 验证成功后立即在同一锁内执行 `apply_locked`，该锁临界区就是线性化点，避免“先校验、解锁、再写入”的 TOCTOU 窗口。

### 3.4 正确性直觉

把成功事务按在 `commit_txn_locked` 中获得 DB 锁的先后排成全序 S：

1. **快照一致性**：事务读取来自 `begin_seq` 快照和自身镜像；S 中先于它提交的事务写入都发生在该快照之后时，会被 `recent_writes` 记录，命中读键/前缀/范围即被拒绝。
2. **读集保护**：点键、扫描前缀和区间删除均在提交时验证，因此 S 中排在事务之前的并发提交不会改变它读到的行或行集合。
3. **写冲突**：`write_keys` 由 first-committer-wins 检查，写同一 key 的后提交者失败，写结果等价于串行顺序。
4. **真实时间与只读事务**：若 T1 在 T2 `BEGIN` 前提交，T2 的 `begin_seq` 在 T1 提交序号之后，快照包含 T1；只读严格事务同样执行读集与范围检查。

### 3.5 复杂度

| 操作 | 时间复杂度 | 空间 |
|---|---|---|
| `s_get` 登记读键 | 哈希插入均摊 O(1) | 每事务 O(R) |
| `s_scan` 登记读前缀 | 哈希插入均摊 O(1) | 每事务 O(P) |
| `build_commit_request` | O(W + R + P + S) | O(W + R + P + S) |
| `commit_txn_locked` | O(W + R + P×W + S) | 校验状态 O(1) |
| `recent_writes` 维护 | 每次提交 O(batch ops)；按最老活跃 `begin_seq` 裁剪 | O(活跃事务窗口内的点写数) |
| 区间冲突检查 | O(1) 比较 `last_range_seq` | 1 个 `u64` |

其中 W 为 `recent_writes` 当前长度，R 为 `read_keys` 数量，P 为 `read_prefixes` 数量，S 为 schema 检查数。前缀检查与 `recent_writes` 长度相关，属于安全优先的保守实现。

## 4 源码实现与数据结构

### 4.1 SQL 层（`crates/furnacedb-sql/src`）

- `parse.rs`（AST 与入口；递归下降在 `parse/parser.rs`）：`Stmt::BeginSerializable`；`KwBegin` 后可选消费 `TRANSACTION`，再识别未加引号、大小写折叠为 `serializable` 的标识符；尾随多余 `TRANSACTION` 会因剩余 token 返回 `UnexpectedToken`。
- `exec.rs` + `exec/session.rs`：
  - `SQL { db: kv::DB, session: TxnSession }`，其中 `TxnSession` 统一持有 `txn: Option<txn::Txn>`、`poison: Option<Error>` 与 `serializable: bool`。
  - `TxnSession::{begin,commit,rollback,close}` 以及中毒提交路径维护标志清理；`exec_stmt` 将 `Stmt::BeginSerializable` 路由到 `session.begin(&db, true)`。
  - `SQL::s_get` / `SQL::s_scan` 先经 `TxnSession::note_read_key` / `note_read_prefix` 在严格事务内登记依赖，再走原有快照/事务读取路径；`select/views.rs` 的 `catalog_rows`、`index_view_rows` 等读取辅助方法相应接收 `&mut self`。
  - `exec/table.rs:load_schema` 仍通过 `db.get` 观测已提交 catalog 字节并调用 `Txn::note_schema`，再通过 `s_get` 读取 schema；DDL 行栅栏、行锁和 `SELECT ... FOR UPDATE` 沿用既有事务机制。
  - 不可信 SQL 的递归受解析上限 32、求值深度 128、别名替换深度 64/节点 4096 约束（`Error::NestingTooDeep`），不会在到达提交校验前把进程栈打崩。
- 读己之写、锁、唯一索引、DDL 和向量索引维护复用 SI 路径，不改变任何 SQL/向量键编码。

### 4.2 事务层（`crates/furnacedb-txn/src/lib.rs`）

- `Txn` 新增 `read_prefixes: HashSet<Vec<u8>>`，与 `read_keys`、`row_fences`、`schema_seen` 并列；`Txn::begin` 初始化为空。
- `Txn::note_read_prefix(&mut self, prefix: &[u8])`：`check_active` 后插入前缀集合；空前配合法，匹配整个 keyspace。
- `build_commit_request` 从 `mirror.keys()` 收集 `write_keys`，从 `read_keys`、`read_prefixes`、`row_fences` 收集对应字段，并设置：
  `check_range = !write_keys.is_empty() || !read_keys.is_empty() || !read_prefixes.is_empty()`。
- `rollback_to` 截断点操作、恢复 `mirror`、按独立 `unique_cursor` 撤销目标之后的 pending unique 占位并丢弃其后 savepoint；行锁、`schema_seen`、`rows_written`、`read_keys`、`read_prefixes`、`row_fences` 故意不撤回，保持超集 fail-safe。

### 4.3 KV 层（`crates/furnacedb-kv/src/db.rs` + `db/txn.rs`）

- `TxnCommitRequest` 新增 `read_prefixes: Vec<Vec<u8>>`。
- `commit_txn_locked`（`db/txn.rs`）在同一把 DB 锁内依次执行：写键点写冲突检查 → 区间冲突检查（写集或读依赖非空时比较 `TxnTracker.last_range_seq > begin_seq`）→ `read_keys` 点冲突检查 → `read_prefixes` 与 `fence_prefixes` 串联的前缀检查 → schema 字节比对 → `apply_locked`。
- 前缀检查遍历 `TxnTracker.recent_writes`，只要存在 `seq > begin_seq` 且 `key.starts_with(prefix)` 即冲突；冲突计数统一累加到 `metrics.write_conflicts`。
- `TxnTracker::record_commit` / `prune_recent_writes` 语义不变：活跃事务存在时记录提交点写的 `key -> seq`，有区间操作时抬高 `last_range_seq`，并按最老活跃 `begin_seq` 裁剪。

### 4.4 数据流

```text
SQL BEGIN [TRANSACTION] SERIALIZABLE
  │ TxnSession.serializable = true
  ├─ s_scan(prefix) ──────────────► Txn::note_read_prefix(prefix)
  ├─ s_get(key) ──────────────────► TxnSession::note_read_key → Txn::note_read_key(key)
  └─ load_schema(table) ──────────► Txn::note_schema(...)
                         │
并发提交 ──► apply_locked ─┴─► record_commit_locked:
                              recent_writes[key] = seq
                              last_range_seq = 区间操作批末尾 seq
                         │
COMMIT ──► build_commit_request ──► DB::commit_txn_locked（单锁）
                                      ├─ 写键 / 区间 / 读键 / 读前缀+行栅栏 / schema
                                      ├─ 任一冲突 → WriteConflict + 自动回滚
                                      └─ 通过 → apply_locked（线性化点）
```

## 5 在本仓库的演进

- **既有快照隔离**：`ab7f6f0` 建立快照、草稿镜像与 SQL 事务控制；`a355461` 引入 first-committer-wins、`recent_writes`、`last_range_seq` 与 oldest-snapshot GC；`8b69c1e` 补齐行锁、schema 冲突和 savepoint；`9308f35` 加入 UNIQUE pending 占位；Rust 移植 `fbaf754` 用 `TxnCommitRequest` 将校验与 `apply_locked` 合并到单把锁内。`note_read_key` 原本用于向量质心 `REINDEX` 冲突检测。
- **KV 分层 `85366eb`**：`recent_writes`/`last_range_seq`/活跃事务/唯一占位统一迁入 `db/txn.rs:TxnTracker`，`commit_txn_locked` 前缀/点/区间检查逻辑原样保留。
- **严格可串行化 `1474731`**：借鉴 VeloxDB 的严格可串行化一致性目标，在默认 SI 之上新增显式 `BEGIN [TRANSACTION] SERIALIZABLE`、`Txn::read_prefixes` / `note_read_prefix`、`TxnCommitRequest.read_prefixes`，并将读集与读前缀接入单锁提交验证。默认 `BEGIN` 的隔离语义、性能路径和存储编码保持不变。

## 6 动手玩

```sh
# 事务层：前缀插入冲突、只读幻影、区间删除、空前缀
cargo test -p furnacedb-txn --lib txn_read_prefix_detects_phantom_writes_and_range_deletes
# SQL 层：语法、写偏斜/幻影、读键隔离、缺失键/空前缀、默认 SI 兼容
cargo test -p furnacedb-sql --lib sql_begin_serializable_syntax_and_controls
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict
cargo test -p furnacedb-sql --lib sql_default_begin_still_allows_write_skew
```

两个 `SQL` 句柄并发演示写偏斜防护：

```sql
-- s1
BEGIN SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 2;   -- 100
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
-- s2
BEGIN SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 1;   -- 100（快照）
UPDATE accounts SET balance = balance - 10 WHERE id = 2;
-- s1 COMMIT 成功；s2 COMMIT -> WriteConflict（s1 改了 s2 的读依赖）
```

对照实验：把两边都改为 `BEGIN`（默认 SI），两个 `UPDATE` 会同时提交并各自丢失一次扣款，这正是严格模式阻止的写偏斜。

## 7 自测 4 问

1. **问：只给 `read_keys` 做点验证为什么不够？**
   <details><summary>答案</summary>点验证只能发现“同一个 key 被改”，发现不了幻影。例如 `SELECT COUNT(*) FROM accounts` 扫描行前缀 `d/accounts/`，并发 `INSERT` 写入该前缀下的新键，不在任何 `read_keys` 中。`s_scan` 登记前缀后，提交时的前缀校验会发现这个新键，从而报冲突。索引扫描、目录扫描和向量 posting 扫描同理。</details>

2. **问：只读事务没有写集，为什么也要做严格验证？**
   <details><summary>答案</summary>严格可串行化要求存在尊重真实时间的串行顺序。只读事务 T 读到旧值或少行后，其他事务提交了改变其读集的写；T 既不能排在写前（会读到旧值/少行），也不能排在写后（提交时间在写前）。因此 T 提交时返回 `WriteConflict`，让应用重试。它不会阻塞写事务，只是自己可能失败。</details>

3. **问：为什么 `BEGIN` 不默认采用严格可串行化？**
   <details><summary>答案</summary>为了保持已有 SI 语义、API 兼容性以及只写/简单事务的性能路径。需要严格保证的事务显式写 `BEGIN SERIALIZABLE` 或 `BEGIN TRANSACTION SERIALIZABLE`；两者共用同一写批、锁和提交校验，`serializable` 标志只控制 SQL 读路径是否自动登记读依赖。</details>

4. **问：并发 `delete_range` 不枚举点键，为什么仍能检测冲突？**
   <details><summary>答案</summary>`apply_locked` 处理区间删除/区间键时会把 `last_range_seq` 抬到该批末尾，而 `recent_writes` 只包含点操作。严格事务只要登记了读依赖，提交时就检查 `last_range_seq > begin_seq`；这是全局保守检查，可能对无关区间删除产生假阳性，但不会漏报。</details>

## 8 误区与边界

- **误区“`BEGIN SERIALIZABLE` 会把所有事务都变成严格模式”**：只有显式开启且通过 SQL 自动登记读依赖的事务受保护；默认 `BEGIN` 仍是 SI，底层直接使用 `Txn` 的调用方需自行调用 `note_read_key` / `note_read_prefix`。
- **误区“严格可串行化 = 冲突提前加锁阻塞”**：本实现是乐观读集验证（OCC）。读不阻塞写（除 `SELECT ... FOR UPDATE` 的 NOWAIT 行锁外），冲突在 `COMMIT` 返回 `WriteConflict`，应用重试即可。
- **误区“校验只看读键，不看扫描范围或 schema”**：`s_scan` 登记前缀；行、索引、catalog、向量 posting 前缀都在真实 KV 字节上匹配 `recent_writes`；schema 字节另由 `note_schema` 比对。
- **误区“`recent_writes` 里没有该 key 就一定安全”**：`recent_writes` 按活跃事务窗口维护，`delete_range` 通过 `last_range_seq` 单独检查；验证前必须已注册活跃事务（`Txn::begin` 会注册）。
- **边界**：严格模式只接入 SQL 层显式语法；前缀与区间检测是保守 OCC，可能对无关并发写误报；前缀校验复杂度为 O(P×W)，前缀很多的大事务应尽量合并扫描；savepoint 不回滚读依赖；事务隔离针对显式事务，单条 autocommit 查询不跨语句登记读集。

延伸阅读：[快照隔离算法](txn-si.md)、[MVCC 事务数据结构](../.data-structures/mvcc-txn.md)、[SQL 执行器](sql.md)、[设计手记](../.commit/1474731-sql-strict-serializability.md)、[VeloxDB](https://github.com/VeloxDB/VeloxDB)。
