# 从“快照隔离”到“严格可串行化”：VeloxDB 式读集验证

> 一句话：在原有快照隔离（SI）之上，SQL 可用 `BEGIN [TRANSACTION] SERIALIZABLE`
> 开启严格可串行化（strict serializability）：事务在 `s_get`/`s_scan` 时登记
> **读键**与**读前缀**，`COMMIT` 在 `DB::commit_txn_locked` 的同一把锁内验证
> 这些读依赖没有被并发提交改写/插入/删除/范围删除，全部通过才原子应用写批。
> Rust 锚点：`crates/furnacedb-sql/src/{parse,exec}.rs:Stmt::BeginSerializable/SQL::s_get/s_scan`、
> `crates/furnacedb-txn/src/lib.rs:Txn::note_read_prefix/build_commit_request`、
> `crates/furnacedb-kv/src/db.rs:TxnCommitRequest/commit_txn_locked/recent_writes`。
> 符号名为准，行号会漂移。

## 0. 为什么向 VeloxDB 学这一招

[VeloxDB](https://github.com/VeloxDB/VeloxDB) 是一个 C#/.NET 的内存对象数据库，README
列出的第一批核心优势里写着：

- **Strong consistency guarantees — strict serializability for read and read-write
  transactions**（读写事务都严格可串行化）；
- 高可用同步复制、只读副本、对象模型、inverse reference indexing 等其它方向。

FurnaceDB 原先的事务是**快照隔离（SI）+ first-committer-wins**：它能防写写冲突、
保证可重复读，但默认隔离下仍允许写偏斜（write skew）——两个事务各读对方要写的行、
各写自己读过的行，可能同时提交。VeloxDB 的严格可串行化
正好补上这一块：在保持原 SI API 兼容的前提下，本 PR 为 SQL 事务增加**可选择加入**
的严格可串行化路径，把“读集验证 + 前缀/范围反幻读”接入现有的单锁原子提交。

> 范围诚实声明：本 PR 只融合 VeloxDB 的**严格可串行化事务保证**这一项，不移植
> C# 对象模型、内存引擎、inverse reference 或同步复制；这些属于不同功能点，若后续
> 实现应各自拆成独立 PR。

## 1. 生活比喻：从“进门拍照”到“结账核对借阅清单”

原来（SI）像进门先拍一张馆藏目录照片：

- 你写作业只看进门照片（`begin_seq` 快照），不会被别人中途换书撕页影响；
- 交卷时柜台只检查“你改过的书有没有被人动过”（write_keys）以及你自己声明过的
  少量依赖（如向量质心 `note_read_key`）。

问题是：如果你** read 了 A 的内容，却去改 B**（同学也 read 了 B 去改 A），两人改的
书都没有撞车，柜台放行，可最终结果像发生了不存在的串行顺序——这就是写偏斜。

严格可串行化像结账时多交一张**借阅清单**：

- 每次 `s_get(key)` 把“我看过这本（含发现它不存在）”记进 `read_keys`；
- 每次 `s_scan(prefix)` 把“我在这个前缀书架前查过（含当时没有的书）”记进
  `read_prefixes`（行表、索引、目录、向量 posting 都按各自真实字节前缀记录）；
- `COMMIT` 时，在同一把 DB 锁里不仅校验写集，还检查清单里的每个点键/前缀是否
  在 `begin_seq` 后被任何人写过、插过、删过或范围删过；若被改过，整张卷退回
  `WriteConflict`，没有任何半成品写入；
- 只读事务同样可以加入（`BEGIN SERIALIZABLE; SELECT ...` 后若有人插入幻影行，
  提交也返回 `WriteConflict`），因为“只读”并不豁免可串行化。

## 2. 为什么需要它

| 不做 | 后果 | 对应机制 |
|---|---|---|
| 只用 SI | 写偏斜（各读对方、各写自己）可同时提交，不满足严格可串行化 | `Txn::read_keys`/`read_prefixes` + 提交时 `recent_writes` 验证 |
| 只登记点读 key | 只挡住“同一行被改”，挡不住并发插入/删除造成的**幻影行** | `s_scan` 登记前缀；索引/向量/目录扫描也登记对应前缀 |
| 只登记写前读、不登记缺失键读 | `SELECT ... WHERE id=7` 查到不存在，随后别人插入 `id=7` 也查不出冲突 | `note_read_key` 记录 key（即使 `get` 返回 `NotFound` 也先登记） |
| 只检查 `recent_writes` 点写 | 区间删除 `delete_range` 只写范围墓碑、不枚举每个点键，读键可能被静默删掉 | `last_range_seq > begin_seq` 全局保守检查（`check_range`） |
| 读校验和写批分开两把锁 | 校验通过后、写批前被别人插入，仍会漏冲突 | 沿用 `DB::commit_txn_locked` 单锁内验证 + `apply_locked` |
| 把 SI 默认改掉 | 破坏已有 API/测试与用户对 `BEGIN` 的既有语义 | 新增 `BEGIN SERIALIZABLE` 语法，默认 `BEGIN` 仍为 SI |

### 词汇表

- **严格可串行化（Strict Serializability）**：存在一个串行执行顺序 S，使并发事务的
  结果等价于按 S 串行执行，且 S 尊重真实时间：若事务 T1 的提交发生在 T2 开始之前，
  则 T1 排在 T2 之前。
- **快照隔离（SI）**：每个事务读一个固定快照，配合 first-committer-wins 防写写
  冲突与更新丢失，但允许写偏斜。
- **OCC 读集验证**：乐观并发控制的一种；读时记录依赖，提交时校验依赖没有被并发
  事务改变，失败就 abort。本 PR 的 SQL 严格可串行化路径就是“快照隔离 + OCC
  读键/前缀/范围验证”。

## 3. 怎么做

### 3.1 语法与状态机

```sql
BEGIN SERIALIZABLE;
-- 或标准化写法：
BEGIN TRANSACTION SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 2;
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
COMMIT;   -- 若并发事务改过读依赖 -> WriteConflict；否则原子提交
```

- 默认 `BEGIN;` / `BEGIN TRANSACTION;` 仍是 SI，不登记新的自动读依赖；
- `BEGIN [TRANSACTION] SERIALIZABLE;` 设置 `SQL.serializable = true`；
- `ROLLBACK`/`COMMIT`/`close`/毒化事务回滚都会清掉 `serializable`；
- `SAVEPOINT`/`ROLLBACK TO` 不改变 `serializable` 标志；读依赖按 fail-safe 保留
  （超集检测，宁可多报冲突）；
- 解析器把该语句解析成 `Stmt::BeginSerializable`，事务控制列表
  `recovers_txn`/`is_control_stmt` 同样认可它。

### 3.2 读路径怎样登记依赖

```text
SQL::s_get(key):
  if SQL.serializable && txn active:
      txn.note_read_key(key)          // 先登记，后 get；NotFound 也登记
  txn ? txn.get(key) : db.get(key)

SQL::s_scan(prefix):
  if SQL.serializable && txn active:
      txn.note_read_prefix(prefix)    // 前缀扫描登记，防幻影
  txn ? txn.scan_prefix(prefix) : db.new_iter(prefix)
```

什么查询走哪些前缀：

| SQL 读取路径 | 登记的依赖 | 覆盖的并发修改 |
|---|---|---|
| 主键 `get` / 唯一性检查 `s_get` | `read_keys` 精确 key | 同 key 更新/删除/插入 |
| 全表扫描 `row_prefix(table)` | `read_prefixes` 行前缀 | 任意行插入/删除/更新 |
| 二级索引 seek `index_prefix(...)` | `read_prefixes` 索引前缀 + 回表 `read_keys` | 新索引条目（幻影）+ 行更新 |
| 目录视图/DDL `CATALOG_PFX` 等 | `read_prefixes` 对应按键前缀 | 并发建表/删表/建索引 |
| 向量 IVF posting 扫描 | `read_prefixes` posting 前缀 + 质心 `read_keys` | 新行 posting / 删除 / REINDEX |
| `load_schema` 读取目录字节 | `Txn.note_schema`（既有机制） | 并发 DDL 修改 schema |

说明：所有 SQL 行/索引/catalog/vector posting 都是同一个 KvStore 字节 keyspace 里的
用户键，因此前缀验证只需 `recent_writes` 中的键字节做 `starts_with`，无需另建索引。
`load_schema` 走的是 `db.get` + `note_schema`（epoch 检查），与既有 DDL 冲突检查
复用，不会漏掉对 schema 字节的依赖。

### 3.3 提交验证算法（单锁内）

```text
build_commit_request():
  write_keys   = mirror.keys()
  read_keys    = read_keys ∪ ...
  read_prefixes= read_prefixes
  fence_prefixes = row_fences
  schemas      = schema_seen 观测字节
  check_range  = !write_keys.empty() || !read_keys.empty() || !read_prefixes.empty()

DB::commit_txn_locked(req):               // 持有 Arc<Mutex<DbInner>> 的同一把锁
  1. write_key ∈ recent_writes 且 seq > begin_seq?          -> TxnConflict
  2. check_range && (!write_keys || !read_keys || !read_prefixes)
        && last_range_seq > begin_seq?                       -> TxnConflict
  3. read_key ∈ recent_writes 且 seq > begin_seq?           -> TxnConflict
  4. any pfx in read_prefixes ∪ fence_prefixes:
        any (key, seq) in recent_writes:
          seq > begin_seq && key.starts_with(pfx)?           -> TxnConflict
  5. schemas 当前 catalog 字节 != 观测字节                      -> TxnConflict
  6. apply_locked(&mut batch)   // WAL + memtable 原子提交（同一锁内）
```

- **冲突计数**：任一步失败都递增 `metrics.write_conflicts` 并返回
  `kv::Error::TxnConflict`；SQL 的 `commit_txn` 映射为 `txn::Error::WriteConflict`
  再映射成 `sql::Error::WriteConflict`，事务自动回滚。
- **recent_writes 维护**：`record_commit_locked` 仅在存在活跃事务时记录每个提交
  点操作的 `key -> seq`（含 delete；若一个 batch 有多个 op，按 op 次序赋 seq）；
  有区间删除/区间键操作时把 `last_range_seq` 抬到该批末尾；`prune_recent_writes_locked`
  以最老活跃事务的 `begin_seq` 为地板只保留 `seq > floor`，所以长期活跃事务不会
  被裁剪误放行，已结束的旧事务不会无限占内存。
- **读集也参与范围检查**：`check_range` 在存在读依赖时也为 true，因此只读或
  读写严格可串行化事务都会对并发区间删除保守冲突；代价是跨表区间删除可能造成
  假阳性冲突（安全优先）。
- **验证与应用同锁**：验证成功后立即 `apply_locked`；“校验瞬间”就是串行化
  线性化点，避免先检后写两把锁之间的 TOCTOU。

### 3.4 为什么这能给出严格可串行化（直觉证明）

把每个成功事务按其在 `commit_txn_locked` 中拿到 DB 锁的先后排成全序 S：

1. **快照读一致性**：事务 T 的所有读取都来自 `begin_seq` 快照 + 自己的 mirror；
   因为写批在提交锁内应用，S 中先于 T 提交的事务的所有写入都在 T 的 `begin_seq`
   之前（若 T 开始后先于它提交，则那些写入会进入 `recent_writes`，只要碰到 T 的
   读键/前缀/范围就会被下面的验证拒绝）。
2. **读集验证**：T 提交时检查了每个读键是否被后续提交写过、每个扫描前缀下是否
   出现后续点写、以及是否有后续区间删除。因此 S 中排在 T 前面的并发事务不会改变
   T 读到的任何行/行集合；把 T 放到 S 中它读到的内容与串行执行一致。
3. **写冲突**：`write_keys` 校验保证 S 中先提交事务若写同一个 key，后提交事务 T
   会被拒（first-committer-wins），因此写结果等价于串行顺序。
4. **真实时间**：若 T1 在 T2 `BEGIN` 之前已提交，T2 的 `begin_seq` 在 T1 提交序号
   之后，快照天然包含 T1 的结果；因此 S 尊重真实时间先后。
5. **只读事务**：读集验证与范围检查同样执行，若读依赖被并发改变则只读提交也
   abort，不会出现“只读事务排在写事务之前却看到了写后不可见状态”的异常。

### 3.5 复杂度与内存

| 操作 | 时间复杂度 | 空间 |
|---|---|---|
| `s_get` 记录依赖 | 哈希插入均摊 O(1) | 每事务 O(读键数) |
| `s_scan` 记录前缀 | 哈希插入均摊 O(1) | 每事务 O(扫描次数) |
| `commit_txn_locked` | O(W) 写键 + O(R) 读键 + O(P×W) 前缀检查 + O(S) schema | O(W + R + P + S) |
| `recent_writes` 维护 | 每次提交 O(ops)；prune 以最老活跃 begin 为地板 | O(活跃事务窗口内的键数) |
| 范围冲突检查 | O(1) 比较 `last_range_seq` | 1 个 `u64` |

其中 W 为 `recent_writes` 当前长度，P 为 `read_prefixes` 数。SQL 一次全表扫描只
加一个前缀（不是逐行加 prefix），点查每个访问键一条 read_key；目录/索引/向量扫描
同样按访问到的前缀计。冲突检查是保守的：任何前缀内写入都报冲突，宁可假阳性也不
漏报。

## 4. 源码实现与数据结构

### 4.1 SQL 层（`crates/furnacedb-sql/src`）

- `parse.rs`：`Stmt::BeginSerializable`；`parse_stmt` 的 `KwBegin` 分支在可选
  `TRANSACTION` 后接受未加引号的 `serializable` 标识符（大小写折叠）；其他情况
  仍返回 `Stmt::Begin`。只接受 `BEGIN [TRANSACTION] SERIALIZABLE`，多写尾随
  `TRANSACTION` 会因剩余 token 报 `UnexpectedToken`。
- `exec.rs`：
  - `SQL { db, txn, txn_err, serializable: bool }`；
  - `begin_txn(serializable)`、`commit_txn`/`rollback_txn`/`close` 清理标志；
  - `s_get(&mut self, key)` / `s_scan(&mut self, prefix)` 在 `serializable` 且事务
    活跃时先调 `Txn::note_read_key` / `Txn::note_read_prefix`，再走原快照/事务读取
    路径；`find_index_table`/`catalog_rows`/`index_view_rows` 随之改为 `&mut self`；
  - `exec_stmt` 的 `Stmt::BeginSerializable` 调 `begin_txn(true)`；
  - `recovers_txn`/`is_control_stmt` 把 `BeginSerializable` 当控制语句（事务中毒时
    仍允许控制语句恢复）。
- 读己之写/锁/唯一索引/DDL 行栅栏与 SI 路径完全复用，不改 SQL 存储键编码。

### 4.2 事务层（`crates/furnacedb-txn/src/lib.rs`）

- `Txn` 新增 `read_prefixes: HashSet<Vec<u8>>`（与 `read_keys`、`row_fences`、`schema_seen`
  并列）；`Txn::begin` 初始化为空。
- `note_read_prefix(&mut self, prefix)`：`check_active` 后插入集合；空前缀合法（栅栏
  整个 keyspace）。
- `build_commit_request` 把 `read_prefixes` 转成 `Vec<Vec<u8>>` 放入
  `kv::TxnCommitRequest`，并把 `check_range` 设为
  `!write_keys.is_empty() || !read_keys.is_empty() || !read_prefixes.is_empty()`。
- savepoint 的 `rollback_to` 故意不回滚 `read_keys`/`read_prefixes`/`row_fences`/
  `schema_seen`，保持超集 fail-safe；行锁/唯一占座按既有逻辑处理。

### 4.3 KV 层（`crates/furnacedb-kv/src/db.rs`）

- `TxnCommitRequest` 新增 `read_prefixes: Vec<Vec<u8>>` 字段（测试构造点同步补空 Vec）。
- `commit_txn_locked`：
  - 原写键、range、读键、schema 顺序不变；在 read_keys 之后用同一个前缀遍历检查
    `read_prefixes` 与既有 `fence_prefixes`（两者冲突条件相同）；
  - range 冲突条件扩展为 `check_range && (!write_keys.is_empty() || has_reads)
    && last_range_seq > begin_seq`，其中 `has_reads = !read_keys.is_empty()
    || !read_prefixes.is_empty()`；
  - 冲突统一 `write_conflicts += 1` + `TxnConflict`。
- `record_commit_locked`/`prune_recent_writes_locked` 保持原逻辑：所有活跃事务窗口
  内的点写（含 delete/insert/update 产生的 SQL 行键、索引键、向量 posting 键、
  catalog 键）都记录在 `recent_writes`，所以前缀验证无需额外反向索引。

### 4.4 数据流总图

```text
SQL BEGIN SERIALIZABLE
   │ SQL.serializable = true
   ├─ SELECT/WHERE 扫描 → s_scan(pfx) → Txn.note_read_prefix(pfx)
   ├─ 主键/索引回表/唯一检查 → s_get(key) → Txn.note_read_key(key)
   └─ load_schema → Txn.note_schema(table, catkey, committed_bytes)
                         │
BEGIN 之后并发事务提交 ──► apply_locked → record_commit_locked
                         │   recent_writes[key] = seq; range 时 last_range_seq = seq
                         ▼
COMMIT ──► build_commit_request(read_keys, read_prefixes, schemas, ...)
           └─ DB::commit_txn_locked（单锁）
                 ├─ 写键 / read_keys / read_prefixes / range / fence / schema 校验
                 ├─ 任一失败 → WriteConflict + 回滚（无部分写入）
                 └─ 全过 → apply_locked 原子落盘（线性化点）
```

## 5. 在本仓库的演进

- **VeloxDB 启发**：VeloxDB README 把 strict serializability for read and read-write
  transactions 列为核心一致性保证；其实现依赖对象存储的事务排序/冲突验证。
  FurnaceDB 已有单锁原子 `commit_txn`、`recent_writes` 点写冲突索引与
  `note_read_key` 内建读依赖，只差“SQL 自动登记读集 + 前缀/范围反幻读验证”，
  因此以最小侵入方式在 SQL 层 opt-in 接入。
- **已有前序机制**：
  - `ab7f6f0`：快照隔离最小闭环；
  - `a355461`：first-committer-wins 与 `recent_writes`/`last_range_seq`；
  - `8b69c1e`：行锁、schema 冲突、savepoint；
  - `9308f35`：UNIQUE pending 占位；
  - Rust 移植 `fbaf754`：`TxnCommitRequest` 单锁原子提交；
  - 既有 `note_read_key` 用于向量质心 REINDEX 冲突检测。
- **本提交 `1474731`**：新增 `BEGIN [TRANSACTION] SERIALIZABLE` 解析/状态机、
  `Txn::note_read_prefix` 与 `read_prefixes`、`TxnCommitRequest.read_prefixes`、
  `DB::commit_txn_locked` 前缀与范围读验证，以及 SQL/Txn 回归测试（写偏斜、幻影、
  索引回表读键隔离、缺失键/空前缀读、默认 SI 兼容、保存点/回滚标志清理）。

## 6. 动手玩

```sh
# 解析与事务级前缀冲突（单测）
cargo test -p furnacedb-sql --lib sql_begin_serializable_syntax_and_controls
cargo test -p furnacedb-txn --lib txn_read_prefix_detects_phantom_writes_and_range_deletes
# SQL 写偏斜/幻影/索引/保存点/默认 SI 回归
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_default_begin_still_allows_write_skew
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict
```

命令行（需要先构建 CLI）：

```sh
cargo build --release -p furnacedb-cli
BIN=./target/release/furnacedb
DIR=/tmp/fdb-serializable-demo
$BIN sql $DIR "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER);"
$BIN sql $DIR "INSERT INTO accounts VALUES (1, 100), (2, 100);"
```

两个连接（或测试代码里的两个 `SQL` 实例）并发：

```sql
-- s1
BEGIN SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 2;   -- 100
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
-- s2
BEGIN SERIALIZABLE;
SELECT balance FROM accounts WHERE id = 1;   -- 100（快照）
UPDATE accounts SET balance = balance - 10 WHERE id = 2;
-- s1 COMMIT 成功；s2 COMMIT => Error::WriteConflict（s2 的读依赖被 s1 改了）
```

对照实验：把两边的 `BEGIN SERIALIZABLE` 改成 `BEGIN`（SI），两边都可以提交，结果
会同时丢失两笔扣款——这就是本 PR 阻止的写偏斜。

## 7. 自测 4 问

1. **问：为什么只给 `read_keys` 做点验证还不够？**
   <details><summary>答案</summary>点验证只能发现“同一个 key 被改”，发现不了幻影：
   例如 `SELECT COUNT(*) FROM accounts WHERE id > 0` 读的是扫描前缀 `d/accounts/`，
   并发 `INSERT id=3` 写的是 `d/accounts/` 下一个新 key，不在你的 read_keys 中。
   `s_scan` 登记前缀后，提交时前缀扫描 `recent_writes` 会发现这个新 key 起始于该前缀，
   从而报冲突。索引扫描、向量 posting 扫描、目录扫描同理。</details>

2. **问：只读事务也要严格可串行化吗？它没有写集，会不会影响别人？**
   <details><summary>答案</summary>只读事务也要验证读依赖。严格可串行化要求存在尊重真实
   时间的串行顺序：若只读事务 T 读完后，别人提交了改变其读集的写，T 不能既排在写前
   （会读到旧值/少行）又排在写后（时间上 T 提交在写前）——因此 T 提交时返回
   `WriteConflict`，应用层可重试。只读事务不会阻塞别人（是乐观验证），只是自己可能
   失败重试。</details>

3. **问：`BEGIN` 为什么保持 SI 而不是默认严格可串行化？**
   <details><summary>答案</summary>保持向后兼容：原有 API/测试/文档把 `Txn::begin` 和
   SQL `BEGIN` 定义为 SI，且很多只写或单行操作不需要额外前缀验证成本。需要严格保证的
   事务显式写 `BEGIN SERIALIZABLE` / `BEGIN TRANSACTION SERIALIZABLE`；两者共用同一
   写批、锁与提交校验，`serializable` 标志只决定 SQL 读路径是否自动登记读依赖。</details>

4. **问：并发 `delete_range` 为什么即使不枚举点键也能检测冲突？**
   <details><summary>答案</summary>区间删除在 `apply_locked` 时通过 `last_range_seq`
   记录该批末尾序列号；`recent_writes` 只枚举点操作，不会包含区间内每个 key。因此任何
   带读依赖（read_keys/read_prefixes）的事务提交时，只要存在 `check_range` 且
   `last_range_seq > begin_seq`，就保守判定可能被范围删除影响而返回 `WriteConflict`。
   这是全局保守检查，可能对无关表的范围删除产生假阳性，但绝不漏报。</details>

## 8. 误区与扩展

- **误区 1：“`BEGIN SERIALIZABLE` 让所有事务默认都严格可串行化了”** → 纠正：只有
  该事务内 SQL 的 `s_get`/`s_scan` 自动登记读依赖；默认 `BEGIN` 仍走原 SI；直接使用
  底层 `furnacedb-txn::Txn` 的调用方需自己调用 `note_read_key`/`note_read_prefix`。
- **误区 2：“严格可串行化 = 所有冲突都提前加锁阻塞”** → 纠正：这是乐观读集验证
  （OCC），读不阻塞写（除 `SELECT ... FOR UPDATE` 的 NOWAIT 行锁外），冲突在
  `COMMIT` 时统一 abort 返回 `WriteConflict`，应用重试即可；`commit_txn_locked` 在
  单锁内校验+应用保证线性化点。
- **误区 3：“验证只检查读 key，不检查扫描范围”** → 纠正：`s_scan(prefix)` 会登记
  `read_prefixes`；行前缀/索引前缀/目录前缀/向量 posting 前缀分别在各自的真实
  keyspace 前缀上匹配 `recent_writes`，因此插入/删除/更新索引项与 catalog 变化也能
  捕获；schema 字节另由 `note_schema` 检查。
- **误区 4：“`recent_writes` 里没有某个 key 就不会冲突”** → 纠正：`recent_writes`
  只为活跃事务窗口记录点写，并由 `prune_recent_writes_locked` 按最老活跃 `begin_seq`
  裁剪；`delete_range` 不进点 map 而由 `last_range_seq` 全局检查。验证前必须先
  `register_txn`（`Txn::begin` 已注册），否则并发提交不会记录。
- **局限**：目前只有 SQL 层 `BEGIN SERIALIZABLE` 自动接入；底层对象 API 需要显式
  `note_read_key/prefix`；区间删除检查是全局保守的；`read_prefixes` 的前缀验证是
  O(前缀数 × recent_writes 长度)，超多前缀事务应合并/避免无谓扫描；`SAVEPOINT`
  不回滚读依赖，可能保守冲突。

延伸阅读：[VeloxDB README](https://github.com/VeloxDB/VeloxDB)、
[快照隔离算法](txn-si.md)、[MVCC 事务数据结构](../.data-structures/mvcc-txn.md)、
[SQL 执行器](sql.md)。
