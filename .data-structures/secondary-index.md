# 点名册与草稿占座：二级索引和 UNIQUE 约束

> 一句话：它是“用等值查询直达主键”的有序旁表加上“写事务先占座、交卷才落定”的唯一性协议；Rust 源码在 `crates/furnacedb-sql/src/value.rs`（`IndexDef/TableSchema/build_index_entry/index_prefix/encode_ordered`）、`crates/furnacedb-sql/src/exec/{ddl,dml,table,row,lock}.rs`（`exec_create_index`/`check_unique`/`scan_table`/`Sink`）、`crates/furnacedb-sql/src/select/{lock,plan,explain}.rs`（`plan_table_use`/`exec_explain`）与 `crates/furnacedb-kv/src/db/txn.rs` + `db/txn/{tracker,commit,lifecycle,locks,wait}.rs`（`TxnTracker::{claim_unique,check_unique_pending,truncate_unique_pending}` / `DB` 门面），行号漂移，以符号名为准。

## 1 生活比喻

主键就像按学号排好的卷宗，按学号找人很快，但老师常问“手机号是 138…的是谁”——按学号翻全卷太慢。二级索引另起一本点名册：按索引列的值有序排列，每个条目记着“这个值对应哪张卷宗的主键回表钥匙”。等值查询先翻点名册定位（`Index Seek`），再拿主键回基表读整行；`WHERE` 的其余条件仍逐行验证，所以点名册只负责“缩小范围”，绝不能改变结果集。

并发交卷时撞号怎么办？写新行先在事务的草稿里用铅笔写“这个唯一值我占了”（`Txn::register_unique` → `DB::claim_unique`，存在 `pending_unique: HashMap<prefix, PendingUnique{owner,cursor}>`），同一时刻别人来占同一前缀会被立刻请出（`LockConflict`，NOWAIT）；同时把该前缀记入 `unique_prefixes`，提交时并入 `read_prefixes` 与近期写比对，因此即使对方先提交并释放占座、而自己的快照仍看不到对方的新索引条目，也会在 commit 时返回 `WriteConflict` 而不是写出重复值。保存点回滚时按登记游标把之后的占座擦掉并恢复 `unique_prefixes` 快照；提交/回滚离开时由 `unregister_txn` 清空该 owner 的全部占座。autocommit 的 INSERT/UPDATE/DELETE 现在也运行在隐式事务里，不再绕过占座/锁。`NULL` 值遵循 Postgres 规则：UNIQUE 索引里只要任一索引列为 `NULL` 就不生成条目，因此多行 `NULL` 可以共存；普通索引则照常记录 `NULL`。

`EXPLAIN` 是老师给你的路线单：看到 `Index Seek ux_phone ON t (phone)` 就是走了点名册，看到 `Seq Scan on t` 就是翻全卷。关键设计边界：当前 Rust 版支持普通索引与 UNIQUE 索引（都走前缀 planner），但只有等值前导列能用索引；向量列不能建普通索引，只能用专门的 IVF 向量索引（见 `vector-index.md`）。

## 2 为什么需要它

没有二级索引，每个 `WHERE uniq = ?` 都是全表扫描 O(n)，`UNIQUE` 也只能靠调用方先查后插，存在竞态窗口。索引把查询路径变成：

```text
WHERE phone = '138'
  └─ [等值前导列匹配] → 索引前缀 x/t/ux_phone/0x01<ordered '138'>
       └─ 前缀扫 → 得到若干 rowkey（d/t/<pkenc>）
            └─ 逐个 s_get 回表 → 解行 → 剩余 WHERE / ORDER BY / LIMIT 照常执行
```

索引维护与基表写共享同一个 `Sink`/`Txn` 的原子批次：INSERT/UPDATE/DELETE 对基表行与所有索引条目的改动要么一起提交，要么一起回滚；崩溃恢复重放同一个 `Batch`，索引与基表不会分叉。`IndexDef` 存在表 schema 目录快照里；建索引 DDL 在事务内同步回填并写入目录+条目，失败则在 `Sink` 尚未 `apply` 前返回，零副作用。

## 3 长什么样

```text
SQL 键空间（\x00__sql__/ 隔离前缀）：
  catalog: \x00__sql__/c/<table>                  → encode_schema(TableSchema{cols, pk_index, indexes})
  rows:    \x00__sql__/d/<table>/<pkenc>          → encode_row(values)
  index:   \x00__sql__/x/<table>/<iname>/<cols>/<pkenc> → rowkey bytes
             cols = 每个列值: NULL → 0x00；非 NULL → 0x01 ++ encode_ordered(value)

encode_ordered：
  INTEGER → sign-flip 符号位后大端 u64（字节序 = 数值序）
  REAL    → 拒绝 NaN/Inf；-0.0 规范化为 +0.0；位变换后大端 u64
  TEXT/BLOB → uvarint(len) ++ bytes

SQL:
  CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (col1, col2, ...)
  DROP INDEX [IF EXISTS] name
  EXPLAIN SELECT ... WHERE col1 = ? AND col2 = ?
```

| 操作 / 符号 | 路径与语义 | 代价 / 错误 |
|---|---|---|
| `IndexDef{name, cols, unique, vector}` | 索引目录定义；`vector: Option<VectorDef>` 区分普通与向量索引 | 名字全局唯一（跨表 `find_index_table` 检查） |
| `build_index_entry(table, schema, def, row)` | 生成 `BuiltEntry{key,row_key,pfx_len}`；UNIQUE 含 NULL 返回 `Ok(None)` | 与 INSERT/UPDATE/DELETE 同源，删建键一致 |
| `index_prefix(table, def, colvals)` | 等值查询 seek 前缀；`NULL` 列拒绝 `NullInPrefix` | 只接受前导连续等值列 |
| `encode_ordered/encode_index_cols` | 主键与索引列保序编码 | 非有限 float → `NonFinite`；NULL pk → `NullPk` |
| `check_unique(be, ignore_key, seen)` | 语句内 `seen` 去重 + 前缀扫已落定/本事务写 + 注册 pending 占座 | 重复 → `DuplicateKey`；他事务占座 → `LockConflict` |
| `plan_table_use` | 单表 WHERE 合取等值列，选最长匹配前导列索引 | 无匹配返回 `None` 走全扫；索引只做 advisory seek |
| `DB::claim_unique/check_unique_pending/truncate_unique_pending` | 事务唯一占座登记/查询/保存点截断 | 其他活跃 owner 占用 → `LockConflict`；同一 owner 重入成功 |
| `EXPLAIN [ANALYZE]` | 与真实 planner 同源输出路线行 | `Index Seek ix ON t (a, b)` / `Seq Scan on t`；ANALYZE 加实际行数耗时 |

不变量：索引条目 key 由 `(table, index, indexed column values, pk encoding)` 唯一决定；UNIQUE 条目在任何时刻最多一个非 NULL 前缀；索引与基表/向量 posting 在同一 `Sink` 批次；索引 DDL 在事务内用 `fence_table_rows` 登记行栅栏，提交时与并发写冲突；`NULL` 不进入 UNIQUE 条目；planner 错误最多变慢，不能少行/多行。

## 4 源码实现

- **目录与值编码**（`crates/furnacedb-sql/src/value.rs:IndexDef/TableSchema/Value/BuiltEntry/build_index_entry/index_entry_key/index_prefix/encode_ordered/encode_index_cols`）：`Value` 是 `Null/Integer/Real/Text/Blob/Vec` 枚举，全部 owned；`encode_ordered` 对整数做 `(x as u64) ^ (1<<63)` 大端编码，对 `REAL` 先拒绝 NaN/Inf、把 `x == 0.0` 规范化为 `0.0`（修复 `-0.0` 与 `+0.0` 在索引键/唯一约束中分裂的问题），再做 IEEE 位变换保证升序；文本/二进制用长度前缀；`encode_index_cols` 用 `0x00`/`0x01` 区分 NULL 与非 NULL；`build_index_entry` 先调 `index_has_entry`（UNIQUE 任一列为 NULL 则跳过），再计算 `row_key` 与 `x/.../pkenc` 完整键，并返回 `pfx_len` 供唯一性扫描截取前缀。`IndexDef` 的 `vector` 字段使普通索引与 IVF 向量索引共享同一张 schema 目录，但 planner 会跳过 `def.vector.is_some()` 的条目。
- **建索引与 DDL 生命周期**（`exec/ddl.rs:SQL::exec_create_index/exec_drop_index/exec_drop`、`exec/table.rs:fence_table_rows/load_schema/scan_table`、`exec/row.rs:Sink`）：`exec_create_index` 先检查索引名全局不重（`find_index_table`），`load_schema` 读取目录（事务中同时向 `Txn::note_schema` 记录首次看到的已提交目录字节），调 `fence_table_rows` 调 `Txn::fence_rows(table, row_prefix)` 登记行栅栏；校验列存在、拒绝向量列上的普通索引；`scan_table` 扫基表逐行 `build_index_entry`，UNIQUE 时逐条 `check_unique`，全部通过后用 `Sink` 同时写入新 schema 目录与所有索引条目，再 `Sink::apply`（所有语句都在显式或隐式事务内缓冲进 `Txn`）。`exec_drop_index` 同样 fence 行、更新目录、扫描 `x/<table>/<name>/` 前缀删除旧条目（向量索引同时清 posting 与 centroids key）；`exec_drop` 删目录行、行数据与全部索引/向量条目。任何校验或唯一性错误在 `Sink::apply` 前返回，因此自动提交模式零副作用，事务模式由 poison/回滚决定；autocommit 也通过隐式事务提前回滚，不留半截状态。
- **DML 维护**（`exec/dml.rs:SQL::exec_insert/exec_update/exec_delete`）：INSERT 先 `load_schema`（note schema）并 `note_row_write`，主键重复检查用 `s_get` 查快照+事务 overlay，再跑语句内 `pks` 去重；对每个普通索引调用 `build_index_entry`，UNIQUE 调 `check_unique`，收集 `idx_writes`，最后与基表行、向量 posting 一起 `Sink::apply`。UPDATE 先扫描+求值 WHERE 得到 `UpdateOp{old_pk,new_pk,old_row,row}`；对每个索引同时算旧条目与新条目，键相同则跳过，新键 UNIQUE 检查时把旧键作为 `ignore_key` 豁免（防止“搬同一行”自撞），生成 `idx_dels/idx_sets`；主键搬家还要检查目标主键不在库中且不与本语句其他搬家的新/旧键冲突。DELETE 扫出命中行（或 `SELECT FOR UPDATE` 锁住的行）后对每个索引用旧行计算条目并删除。所有删除/写入都进入同一个 `Sink`，所以基表与索引条目在同一批次原子生效。
- **唯一性协议**（`exec/dml.rs:SQL::check_unique` + `txn/savepoint.rs:Txn::register_unique/rollback_to` + `db/txn/{tracker,commit,lifecycle}.rs:TxnTracker::{check_unique_pending,claim_unique,truncate_unique_pending,unregister}`）：`check_unique` 先看语句内 `seen` 集合（同语句多行重复直接 `DuplicateKey`），再 `s_scan(pfx)` 查已落定/本事务已写条目（跳过 `be.key` 自身与 UPDATE 的 `ignore_key`，其余命中即 `DuplicateKey`），然后调 `register_unique(pfx)`（autocommit 已由隐式事务保证存在 `Txn`；Sink 若发现无事务直接 `InternalError`）。`TxnTracker` 的 `pending_unique` 表以唯一列前缀为键，记录 `PendingUnique{owner, cursor}`：`claim_unique` 若被其他**仍活跃**事务占用返回 `Error::LockConflict`，同一 owner 重复 claim 保留最早 cursor；成功后 `Txn` 把前缀加入 `unique_prefixes`，提交请求将其并入 `read_prefixes`，`commit_txn_locked` 的 `prefix_conflict` 会拦住快照后的同前缀提交。`truncate_unique_pending(owner, cursor)` 按独立游标截断，`unregister_txn` 清理全部 owner 占座。SQL 错误映射把 `kv::Error::LockConflict/UniqueConflict` 统一映射成 `sql::Error::LockConflict`，`TxnConflict` 映射成 `WriteConflict`（`map_kv_lock_err`/`translate_txn_err`）。
- **planner 与 EXPLAIN**（`select/plan.rs:plan_table_use`、`select/explain.rs:exec_explain` 与 `exec/table.rs:scan_table`）：`plan_table_use` 只处理单表、无 JOIN 的 SELECT；把 WHERE 合取项拆开，找 `col = 常量表达式` 形式的等值列，用 `normalize_seek_value` 按列类型归一化（INTEGER 仅接受精确可表示的整数值；REAL 拒绝非有限并把 `-0.0` 归一为 `+0.0`；文本/二进制直接匹配；NULL 不产生 seek；类型不匹配则把该列标为 blocked 强制全扫，避免隐藏残余谓词错误）。在非向量索引中找与 WHERE 等值列匹配的最长前导前缀，输出 `IndexUse{def_index,nprefix,prefix}`；`scan_table` 用 `index_prefix` 构造 seek 前缀，`s_scan` 取索引条目后逐个 `s_get(rowkey)` 回表解码，**若索引命中为空则回退一次全表扫描**，确保 `WHERE i = 5 AND 1/0 = 1` 之类的残余表达式错误仍会触发（测试 `sql_index_seek_zero_rows_still_raises_residual_errors`）；有命中时剩余 WHERE/JOIN/聚合/ORDER/LIMIT 原管线照常执行。`exec_explain` 调用同一个 `plan_table_use` 生成 `Index Seek ...` / `Seq Scan on ...`，`EXPLAIN ANALYZE` 再附 `Execution: N rows in X us` 与向量候选统计；`sql_indexes` 视图把每个索引展示为 `name|tbl|is_unique|cols|kind|vmetric|vlists|vnprobe|vquant` 九列。
- **所有权 / 错误 / 事务**：`IndexDef`、`TableSchema`、`BuiltEntry` 均为 owned 结构；`check_unique` 返回 `Result<()>`，SQL 层用 `Error` 枚举表达 `DuplicateKey`/`LockConflict`/`WriteConflict`；`SQL` 自身持有 `Option<txn::Txn>` 与 `txn_err`，普通语句失败会 poison 事务，仅 `ROLLBACK`/`ROLLBACK TO` 能清理，`Drop for SQL` 自动回滚。事务中 `CREATE INDEX`/`DROP TABLE` 持有表 X + metadata X，并发 DML 的隐式事务取表 IX 立即 `LockConflict`；MVCC 的 schema 字节比对 + `fence_rows` 仍保留为额外防线（测试 `ddl_table_locks_block_concurrent_autocommit_and_explicit_writers`、`sql_index_transactional_behavior`）。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/496680d-sql-layer.md` 记录 SQL 初版只有主键与全表扫；`.commit/ab7f6f0-snapshot-txn.md` 记录快照事务接入；`.commit/8b69c1e-mvcc-complete.md` 记录行锁、schema 冲突、savepoint 与 poison；`.commit/9308f35-unique-index.md` 记录 UNIQUE 索引全链路（DDL/维护/前缀 planner/EXPLAIN/pending claims）；`.commit/489cb5d-sql-value-leaf.md` 与 `.commit/1277582-eval-scope-split.md` 把 value 编解码与 eval/scope 从大执行器中拆出。旧 Zig 提交不在当前浅历史中，手记保留在 `.commit/`。
- **锁/唯一性收口 `947bb76`**：`register_unique` 增加 `unique_prefixes` 提交依赖并随 savepoint 恢复；SQL autocommit 改隐式事务；锁与事务模块拆分；修复并发唯一插入在“对方释放占座 + 本地旧快照”下双成功的问题（测试 `sql_autocommit_unique_claims_serialize_concurrent_inserts`、`sql_unique_claim_released_before_commit_still_conflicts_with_stale_snapshot`）。
- **Rust 完整移植 `fbaf754`**：重写为 `crates/furnacedb-sql/src/{value,exec,select,parse,lex,error,vec_glue}.rs`，`Value` 改为枚举 + owned payload，`IndexDef/BuiltEntry/TableSchema` 保留字节兼容编码；`SQL` 用 typed `Error` 与 `Result`，事务/唯一冲突映射集中在 `error.rs`。`README.md` 与 `.commit/fbaf754-rust-port.md` 记录继承 Go 复审修复（Rust 移植 `fbaf754` 继承）：`-0.0/+0.0` 索引与 UNIQUE 规范化（Rust 测试 `sql_signed_zero_index_seek_matches_both_zeros`）、索引零命中回退保留残余谓词错误（`sql_index_seek_zero_rows_still_raises_residual_errors`）、事务内 DDL 行栅栏与原子提交（`ddl_table_locks_block_concurrent_autocommit_and_explicit_writers`）。
- **向量索引共用目录**：`9b26bae`/`53bc324`/`58cf3b0`/`da814e8`（git 历史可查）把 `VectorDef` 放进 `IndexDef.vector`，`sql_indexes` 视图增加 `kind/vmetric/vlists/vnprobe/vquant`，本手册的二级索引与向量索引共用 schema 目录但 planner 分开处理（详见 `vector-index.md`）。`c2c5a15` 的 PR #1 补齐加强懒迭代器以支撑 SQL `s_scan` 的底层迭代路径。

## 6 动手玩

```sh
cargo test -p furnacedb-sql --lib sql_unique_index_enforcement
cargo test -p furnacedb-sql --lib sql_index_planner_and_explain
cargo test -p furnacedb-sql --lib sql_index_ddl_lifecycle
cargo test -p furnacedb-sql --lib sql_index_transactional_behavior
cargo test -p furnacedb-sql --lib sql_signed_zero_index_seek_matches_both_zeros
cargo test -p furnacedb-sql --lib sql_index_seek_zero_rows_still_raises_residual_errors
cargo test -p furnacedb-sql --lib sql_transactional_unique_reuse_after_delete
cargo test -p furnacedb-sql --lib sql_indexes_view_exposes_vector_params
```

用 CLI 亲眼看路线和撞号（注意 CLI 支持 `CREATE UNIQUE INDEX` 语法）：

```sh
cargo run --release -p furnacedb-cli -- sql /tmp/ds-idx \
  "CREATE TABLE t (id INTEGER PRIMARY KEY, phone TEXT);"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-idx \
  "CREATE UNIQUE INDEX ux_phone ON t (phone);"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-idx \
  "INSERT INTO t VALUES (1, '138');"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-idx \
  "EXPLAIN SELECT * FROM t WHERE phone = '138';"
cargo run --release -p furnacedb-cli -- sql /tmp/ds-idx \
  "INSERT INTO t VALUES (2, '138');"   # 应返回 DuplicateKey 错误
```

小实验：在 Rust 里验证 planner、残余谓词与事务占座：

```rust
use furnacedb_kv::{Options, DB};
use furnacedb_sql::{SQL, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("furnacedb-ds-index-demo");
    let db = DB::open(&dir, Options::for_tests())?;
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);")?;
    s.exec("INSERT INTO t VALUES (1, 10, 100), (2, 10, 200);")?;
    s.exec("CREATE INDEX ix_ab ON t (a, b);")?;
    let plan = s.query("EXPLAIN SELECT * FROM t WHERE a = 10 AND b = 200;")?;
    let text = match &plan.rows[0][0] { Value::Text(b) => String::from_utf8_lossy(b), _ => unreachable!() };
    assert_eq!(text, "Index Seek ix_ab ON t (a, b)");

    s.exec("BEGIN;")?;
    s.exec("INSERT INTO t VALUES (3, 10, 200);")?; // 不唯一？ix_ab 非 UNIQUE，可插
    s.exec("SAVEPOINT sp;")?;
    s.exec("INSERT INTO t VALUES (4, 10, 200);")?;
    s.exec("ROLLBACK TO sp;")?;
    s.exec("COMMIT;")?;
    assert_eq!(s.query("SELECT COUNT(*) FROM t;")?.rows[0][0], Value::Integer(3));
    s.close();
    db.close()?;
    Ok(())
}
```

## 7 自测 3 问

1. 索引与基表的一致性靠什么保证？崩溃恢复为什么不会只丢索引？
   <details><summary>答案</summary>INSERT/UPDATE/DELETE 把基表行、所有普通索引条目与向量 posting 都放进同一个 `Sink`，事务中进入同一个 `Txn` 的 `ops` 与最终 `Batch`，autocommit 也是单个 `Batch`；`DB::apply` 把整批写进一条 WAL 记录并原子更新 memtable，恢复时重放同一个 `Batch`。因此基表与索引总是同生共死，不会出现“行在索引丢”的分叉。</details>

2. UPDATE 修改唯一列时，为什么需要 `ignore_key`？不加会怎样？
   <details><summary>答案</summary>UPDATE 先把旧行与新行都算出索引条目；当新值恰好对应一个索引键，而旧条目还在库里尚未被同一批删除时，`check_unique` 的前缀扫描会扫到旧条目并误报 `DuplicateKey`（自撞）。`ignore_key` 让唯一性检查跳过正在被搬走的旧键，只与真正的其他行/其他事务占座冲突；如果旧键被别的行使用则不会被豁免。</details>

3. planner 在什么情况下走索引、什么情况下回退全扫？它会导致错误结果吗？
   <details><summary>答案</summary>只有单表 SELECT、WHERE 合取中存在某非向量索引的最长连续前导列等值匹配时才生成 `IndexUse`；等值字面量必须能通过 `normalize_seek_value` 类型归一化且不为 NULL，遇到类型不匹配列会 blocked 回退全扫。没有可用索引、命中为空（会回退全扫保留残余谓词错误）、聚合/连接/多表或向量索引不参与普通等值 seek 时走 `Seq Scan`。索引只负责候选行回表，WHERE 其余条件、ORDER BY、LIMIT 仍由原管线执行，所以 planner 错误最多让查询变慢或结果仍正确（正确性优先）。</details>

## 8 误区与扩展

- **误区 1：“索引免费，建越多越好”** → 纠正：每次 INSERT/UPDATE/DELETE 都要维护每个相关索引条目（O(索引数 × log n) 额外写），UNIQUE 还要做前缀扫描与 pending 占座检查；读加速是用写放大与冲突概率换来的，而且当前 planner 只利用等值前导列，范围扫描/多索引合并尚未实现。
- **误区 2：“SAVEPOINT 回滚会释放一切”** → 纠正：`Txn::rollback_to` 截断点操作、恢复 mirror，并按 `sp.batch_len` 截断该事务在 savepoint 之后登记的 `pending_unique` 占座；但行锁、已经记录的 `schema_seen`、`rows_written`、`read_keys`、`row_fences` 故意保留（超集 fail-safe），宁可多冲突也不放过并发写入。
- **误区 3：“索引在事务提交前对别人可见”** → 纠正：事务内索引条目写入 `Txn` 的草稿与镜像，只有本事务 `s_get/s_scan` 看得见（读己之写）；其他事务看不到未提交条目，只能通过 `pending_unique` 看到占座冲突（`LockConflict`）。提交冲突由 `DB::commit_txn` 在单次 DB 锁内判定，失败自动回滚。
- **误区 4：“`-0.0` 和 `0.0` 是两个不同的索引值”** → 纠正：`encode_ordered` 与 `normalize_seek_value` 都把 `-0.0` 规范化为 `+0.0`，所以 REAL 索引对 `WHERE r = 0`、`= 0.0`、`= -0.0` 都能命中同一批行，UNIQUE 也把二者视为同一个键（测试 `sql_signed_zero_index_seek_matches_both_zeros`）。
- **下一步读**：[mvcc-txn.md](./mvcc-txn.md)（占座、锁、冲突与提交）→ [vector-index.md](./vector-index.md)（同一目录中的 IVF 索引）→ [.algorithms/sql.md](../.algorithms/sql.md)（执行器与查询规划）→ [docs/21-SQL-迷你数据库.md](../docs/21-SQL-迷你数据库.md) → [.commit/9308f35-unique-index.md](../.commit/9308f35-unique-index.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
