# 从“进门拍照”到“结账核对借阅清单”：VeloxDB 式 opt-in 严格可串行化

> 提交：`1474731` —— `crates/furnacedb-sql/src/{parse,exec,select}.rs` 新增
> `Stmt::BeginSerializable`/`SQL.serializable` 与 `s_get`/`s_scan` 读依赖登记；
> `crates/furnacedb-txn/src/lib.rs` 新增 `Txn::note_read_prefix`/`read_prefixes`；
> `crates/furnacedb-kv/src/db.rs` 的 `TxnCommitRequest`/`commit_txn_locked` 把
> 读前缀接入单锁验证，并把读集纳入保守区间检查；回归测试与文档同步补齐。

## 1 为什么做

[VeloxDB](https://github.com/VeloxDB/VeloxDB) 的 README 把
**strict serializability for read and read-write transactions** 列为核心一致性
保证之一。它的对象存储与事务排序/冲突验证给 FurnaceDB 一个明确启发：FurnaceDB
已经有快照隔离（SI）、first-committer-wins、单锁原子 `DB::commit_txn`、
`recent_writes` 点写索引、`last_range_seq` 保守区间检查，以及向量质心使用的
`note_read_key`，但默认事务只验证写集与显式点读依赖：

- 两个事务各读对方要写的行、再各写自己读过的行（write skew），在默认 SI 下
  可以同时提交；`SELECT COUNT(*)` 后并发插入新行（phantom）也不会被拦截。
- 只读事务在默认 SQL 路径下不自动登记读依赖，无法提供严格可串行化所需的
  读集验证。

本 PR 只融合 VeloxDB 的**严格可串行化事务保证**这一项：在保持默认 `BEGIN`
仍为 SI、不改任何存储/键字节编码的前提下，为 SQL 增加显式
`BEGIN [TRANSACTION] SERIALIZABLE`，把读键、读前缀和区间删除验证接入现有单锁
原子提交。外键/反向引用、对象模型、同步复制等属于不同功能点，留作独立 PR。

## 2 方案是怎么选出来的

- **方案 A（采用）：opt-in 语法 + 复用现有 OCC 单锁验证。** 新增
  `BEGIN [TRANSACTION] SERIALIZABLE`，只在该事务的 SQL 读路径自动登记读依赖；
  `Txn` 新增 `read_prefixes`，`TxnCommitRequest` 带 `read_prefixes`，提交时在
  `commit_txn_locked` 里与既有 `fence_prefixes` 共用前缀扫描，并把读集纳入
  `check_range`。改动面小，校验与应用仍在同一把 DB 锁内，默认路径零额外成本。
- **方案 B（否决）：把所有 `BEGIN`/`Txn::begin` 默认改成严格可串行化。** 会破坏
  既有 SI 语义、测试与文档承诺，也给只写/不需要读集验证的事务增加登记和提交
  成本；VeloxDB 的强保证应通过显式 opt-in 融合，而不是悄悄改隔离级别。
- **方案 C（否决）：实现 SSI/2PL 谓词锁或独立读集锁表。** 需要额外的锁管理器、
  死锁处理/等待队列与生命周期清理，改动远大于本功能；FurnaceDB 现有单锁内
  `recent_writes` + `last_range_seq` 已足以做保守的前缀/范围读验证。
- **方案 D（否决）：只在 SQL 层另存读集，提交前再查一次 DB。** 校验与 `apply`
  分成两把锁会产生 TOCTOU；读集挂在 `Txn` 上并随 `TxnCommitRequest` 进入
  `DB::commit_txn` 才能与写批原子化。
- **语法收敛**：解析器只接受 `BEGIN [TRANSACTION] SERIALIZABLE`（可选
  `TRANSACTION` 只在 `SERIALIZABLE` 之前）；默认 `BEGIN`/`BEGIN TRANSACTION`
  保持原 `Stmt::Begin`，不自动登记读依赖。

## 3 关键机制

### 比喻：借阅清单 + 馆藏前缀

默认 SI 像进门先拍一张馆藏照片：交卷时只查“我改过的书有没有被别人动过”。
严格可串行化多交一张**借阅清单**：

- 每次 `s_get(key)` 记下“我读过/查过这个精确 key”（包括发现它不存在）；
- 每次 `s_scan(prefix)` 记下“我翻过这个前缀书架”（包括扫描结果为空）；
- `COMMIT` 在同一把 DB 锁里核对：清单里的点键是否被并发点写改过、前缀下是否
  出现新写/删除/新索引项/新 posting、有没有并发区间删除；任一命中就整单退回
  `WriteConflict`，应用重试，绝不留下半批写入；
- 只读严格事务也要核对清单，因为它们同样需要尊重真实时间的串行顺序。

### 数据结构与源码位置

- **SQL 层**（`crates/furnacedb-sql/src`）：
  - `parse.rs`：`Stmt::BeginSerializable`；`KwBegin` 后可选吃 `TRANSACTION`，再看
    未加引号且大小写折叠为 `serializable` 的标识符；其余仍为 `Stmt::Begin`。
  - `exec.rs`：`SQL { db, txn, txn_err, serializable: bool }`；`exec_stmt` 把
    `BeginSerializable` 交给 `begin_txn(true)`；`commit_txn`/`rollback_txn`/
    `close`/毒化回滚都会清掉 `serializable`；`recovers_txn`/`is_control_stmt`
    把 `BeginSerializable` 当控制语句。
  - `s_get(&mut self, key)` / `s_scan(&mut self, prefix)`：仅在
    `serializable && txn.is_some()` 时先 `Txn::note_read_key` /
    `Txn::note_read_prefix`，再走原快照/镜像读取路径；`find_index_table`、
    `catalog_rows`、`index_view_rows` 随之改为 `&mut self`。`load_schema` 继续用
    `db.get` 观测提交字节并 `note_schema`，同时经 `s_get` 记录 catalog key 读依赖。
  - 读路径覆盖：行表全扫 → `read_prefix(row_prefix)`；二级索引 seek →
    `read_prefix(index_prefix)` + 回表 `s_get` 的 `read_keys`；目录/视图 →
    `read_prefix(CATALOG_PFX)`；向量 IVF → posting 前缀 `read_prefixes` + 质心
    `s_get`/既有 `note_read_key`。`SELECT ... FOR UPDATE` 的行锁语义保持不变。
- **事务层**（`crates/furnacedb-txn/src/lib.rs`）：
  - `Txn` 新增 `read_prefixes: HashSet<Vec<u8>>`，与 `read_keys`/`row_fences` 并列；
    `Txn::note_read_prefix(&mut self, prefix)` 做 `check_active` 后插入，空前配合法
    （等价于栅栏整个 keyspace）。
  - `build_commit_request` 把 `read_prefixes` 转成 `Vec<Vec<u8>>` 填入
    `TxnCommitRequest`，并置 `check_range = !write_keys.is_empty()
    || !read_keys.is_empty() || !read_prefixes.is_empty()`。
  - `rollback_to` 故意不撤回 `read_keys`/`read_prefixes`/`row_fences`/`schema_seen`
    与行锁，保持超集 fail-safe：宁可多报冲突也不漏依赖；行锁与 UNIQUE 占座仍按
    既有 savepoint 逻辑处理。
- **KV 层**（`crates/furnacedb-kv/src/db.rs`）：
  - `TxnCommitRequest` 新增 `read_prefixes: Vec<Vec<u8>>`（公开结构体，测试构造点
    同步补空 `Vec`）。
  - `commit_txn_locked` 在 DB 锁内依次检查：写键是否在 `recent_writes` 中
    `seq > begin_seq`；`check_range && (!write_keys.is_empty() || has_reads)` 且
    `last_range_seq > begin_seq`；`read_keys` 逐 key 冲突；`read_prefixes` 与
    `fence_prefixes` 串联遍历 `recent_writes`，任一 `seq > begin_seq` 且
    `key.starts_with(prefix)` 即冲突；`schemas` 当前 catalog 字节是否等于观测值；
    全过才 `apply_locked` 原子应用。任一失败 `metrics.write_conflicts += 1` 并返回
    `TxnConflict` → SQL `WriteConflict` 并自动回滚。
  - `record_commit_locked`/`prune_recent_writes_locked` 不改逻辑：只在有活跃事务
    的窗口内记录点写 `key -> seq`，并按最老活跃 `begin_seq` 裁剪；有区间操作时
    把 `last_range_seq` 抬到批末尾。因此前缀验证无需另建反向索引，写自动提交
    事务也会被活跃严格事务看到。
  - 复杂度：点读登记均摊 O(1)；提交校验 O(写键 + 读键 + 前缀数×`recent_writes`
    长度 + schema 数)；范围检查 O(1) 比较 `last_range_seq`。

```text
SQL BEGIN SERIALIZABLE
  │ SQL.serializable = true
  ├─ SELECT/WHERE 扫描 → s_scan(pfx) → Txn.note_read_prefix(pfx)
  ├─ s_get(key)（含缺失键/索引回表）→ Txn.note_read_key(key)
  └─ load_schema → Txn.note_schema(table, catkey, committed_bytes)
                        │
并发事务提交 ──► apply_locked → record_commit_locked (recent_writes / last_range_seq)
                        │
COMMIT ──► build_commit_request(write_keys, read_keys, read_prefixes, schemas, ...)
           └─ DB::commit_txn_locked（单锁）
                 ├─ 写键 / range / read_keys / read_prefixes+fence / schemas 验证
                 ├─ 任一失败 → WriteConflict + 自动回滚（无部分写入）
                 └─ 全过 → apply_locked 线性化落盘
```

## 4 过程中抓到的 bug

1. **解析器过度宽松，接受畸形尾巴。** 初版在吃掉 `SERIALIZABLE` 后又可选吃一个
   `KwTransaction`，导致 `BEGIN SERIALIZABLE TRANSACTION;` 和
   `BEGIN TRANSACTION SERIALIZABLE TRANSACTION;` 都能解析成
   `Stmt::BeginSerializable`。根因是把可选 `TRANSACTION` 在两端都写了一遍；修法是
   只在 `SERIALIZABLE` 之前吃一次，并在 `sql_begin_serializable_syntax_and_controls`
   中断言这两种尾随写法返回 `UnexpectedToken`。
2. **写偏斜回归没真正隔离 `read_keys`。** SQL 的主键点查/UPDATE 没有 PK 索引，
   实际会全表扫描并登记整个 `row_prefix`；初版测试里两个 UPDATE 即使删掉
   `s_get` 的 `note_read_key`，也会因读前缀冲突而 abort，掩盖点读验证。修法是新增
   `sql_serializable_read_key_and_missing_reads_conflict`：通过二级索引回表读行，
   再让并发事务只改非索引列（索引键不变、只有行键重写），确认冲突确实来自
   `read_keys`；另加直接 `s_get` 缺失键与 `s_scan` 空前缀依赖测试。
3. **默认 SI 兼容性缺少显式回归。** 初版只测了严格模式会阻止写偏斜；补加
   `sql_default_begin_still_allows_write_skew`，确认两个普通 `BEGIN` 事务仍可同时
   提交并保留旧 SI 行为，同时在严格模式回归里覆盖 `SAVEPOINT` 保留标志、
   `COMMIT` 与 `ROLLBACK` 清标志。
4. **重复的前缀校验循环。** 初版 `commit_txn_locked` 为 `read_prefixes` 与
   `fence_prefixes` 各写一遍遍历 `recent_writes` 的循环；已合并为链式遍历，保持
   `seq > begin_seq && starts_with` 语义与短路顺序不变，避免后续两处逻辑漂移。
   另在 `closed_txn_rejects_all_operations` 补上 `note_read_prefix` 关闭事务报
   `TxnClosed` 的断言。

## 5 验证矩阵

- `cargo test --workspace --offline`：**444 passed / 0 failed / 0 ignored**（debug）。
- `cargo test --workspace --release --offline`：**444 passed / 0 failed / 0 ignored**。
- `FURNACE_SEED=1..6 cargo test --workspace --offline`：每个种子均 **444 passed /
  0 failed**。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets
  --all-features --offline`、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace
  --no-deps --offline` 全部通过。
- `BIN=./target/release/furnacedb DIR=/tmp/opencode/crashdb ./scripts/crash-loop.sh 10`：
  **ALL 10 ITERS PASSED**。
- CLI 冒烟：
  `furnacedb sql /tmp/opencode/fdb-sql-strict-demo "CREATE TABLE ...; INSERT ...;
  BEGIN SERIALIZABLE; UPDATE ...; COMMIT; SELECT ...;"` 返回 `ok: 3`，随后单独
  `SELECT id, balance ...` 输出 `1|90`、`2|100`，证明多语句回退 `exec_script`
  也能走新语法。
- 定向回归：`sql_begin_serializable_syntax_and_controls`、
  `sql_serializable_prevents_write_skew_and_phantoms`、
  `sql_default_begin_still_allows_write_skew`、
  `sql_serializable_read_key_and_missing_reads_conflict`、
  `txn_read_prefix_detects_phantom_writes_and_range_deletes`，以及更新后的
  `txn_note_read_key_conflict_and_success`/`closed_txn_rejects_all_operations`。

## 6 诚实声明

- 本 PR 只包含严格可串行化 opt-in；不包含 VeloxDB 的外键/反向引用索引、
  对象模型、内存存储引擎或同步复制，也不改变 MVCC GC、Raft 或复制协议。
- 默认 `BEGIN`/`Txn::begin` 仍是 SI + first-committer-wins，默认写偏斜仍可能
  发生；只有显式 `BEGIN [TRANSACTION] SERIALIZABLE` 的 SQL 事务自动登记读依赖，
  直接使用底层 `Txn` 的调用方需自行 `note_read_key`/`note_read_prefix`。
- 采用乐观读集验证（OCC）：冲突在 `COMMIT` 暴露为 `WriteConflict` 并整事务回滚，
  应用需重试；不提供谓词级精确锁/SSI/2PL。`read_prefixes` 与 `check_range` 都是
  保守检测：前缀下任何并发写、或任何并发区间操作都可能造成假阳性冲突，绝不漏报
  （区间删除不枚举点键，因此存在读依赖时用 `last_range_seq > begin_seq` 全局检查）。
- `SAVEPOINT`/`ROLLBACK TO` 不撤回读依赖（fail-safe 超集），可能造成保守冲突；
  前缀验证成本 O(前缀数 × `recent_writes` 长度)，超多前缀的大事务应合并扫描或
  拆分。严格模式的只读事务也可能因并发修改读集而 abort。
- 严格性针对显式事务；单条 autocommit `SELECT` 不跨语句登记读集，但并发
  autocommit 写会在严格事务活跃时写入 `recent_writes`/`last_range_seq`，仍会被
  严格事务提交检查捕获。
- 未改动 WAL/SST/MANIFEST/blob/SQL/向量任何持久键编码；既有 Zig 夹具互操作测试
  包含在 444 项工作区测试中通过。
