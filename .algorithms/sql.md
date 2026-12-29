# SQL 三段式与向量近邻：从一句人话到可执行计划（sql）

> 一句话：解决“让人说人话、库干脏活”——像餐馆：迎宾断句（lex）→ 厨师长搭菜谱（parse）→ 厨房执行（exec，配值/作用域/求值三个帮厨）；源码锚点：`crates/furnacedb-sql/src/{lex,parse,value,eval,scope}.rs`、`parse/parser.rs`、`exec.rs` 与 `exec/{session,table,row,ddl,dml}.rs`、`select.rs` 与 `select/{model,plan,project,aggregate,explain,views}.rs`；另见 `crates/furnacedb-vec/src/{codec,index}.rs`、`crates/furnacedb-txn/src/lib.rs:Txn`、`crates/furnacedb-cli/src/commands/sql.rs:run`。行号会漂移，以符号名为准。

## 1 生活比喻

客人说 `SELECT v FROM t WHERE id = 7`：

- **迎宾（`lex::lex`）**：把整句切成小纸条——关键字（ASCII 大小写折叠为 `TokenKind::KwSelect` 等）、标识符、数字、`'...'` 文本、`X'AB'` blob、引号标识符（`"…"`、`` `…` ``、`[…]`）；`Token { kind, span, quoted }` 记录原文与是否带引号。
- **厨师长（`parse::parse`）**：递归下降把纸条搭成 AST：`Stmt::{CreateTable, DropTable, Insert, Update, Delete, Select, CreateIndex, DropIndex, CreateVectorIndex, Reindex, Explain, Begin, BeginSerializable, Commit, Rollback, Savepoint, RollbackTo, ReleaseSp}`；`Select` 带 `distinct/items/from(joins)/where_clause/group_by/having/order_by/limit/offset/for_update`。
- **厨房（`exec::SQL` / `select::SQL::exec_select`）**：按菜谱去库房（`SQL` 持有 `kv::DB` 与 `session: TxnSession`，后者管理活动 `txn::Txn`、毒化错误与 `serializable` 标志）：按索引前缀 seek、全表扫+过滤、嵌套循环 JOIN、哈希分组/聚合、`ORDER BY` 排序/Top-K、`DISTINCT`、三值逻辑筛子；写操作经 `exec/row.rs:Sink` 进一个原子 `Batch` 或当前事务；`BEGIN [TRANSACTION] SERIALIZABLE` 时 `s_get`/`s_scan` 自动登记读依赖。
- **三个帮厨**：`value.rs` 管 `Value::{Null,Integer,Real,Text,Blob,Vec}`、schema 与保序键编码；`eval.rs` 管表达式、`and3/or3`、`eval_where`、标量函数与向量距离；`scope.rs` 管 `Scope { bindings: Vec<Binding> }` 的列名解析/别名合并。
- **向量档口（`furnacedb-vec` + SQL planner）**：`VECTOR(n)` 列存规范字节（`dims u16 LE ++ n×f32 LE`，只允许有限值）；`ORDER BY l2_distance(emb,'[...]') LIMIT k` 可走精确 KNN，也可走 `CREATE VECTOR INDEX ... LISTS ... NPROBE ... METRIC ... [QUANTIZE sq8]` 的 IVF 候选窄化；`REINDEX INDEX` 重训质心。
- **两张菜单说明**：`EXPLAIN` 只给计划行（Index Seek / Vector IVF / Seq Scan / Nested Loop Join）；`EXPLAIN ANALYZE` 先真跑查询再报实际行数、微秒耗时与向量候选/扫描计数。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 没有 SQL 层 | 用户只能手拼 Batch/迭代器，JOIN/聚合全回客户端 | `496680d` lex+parse+exec+CLI+hostile |
| 只有主键查询 | 等值过滤永远全表扫，唯一性只有 PK | `9308f35` UNIQUE 二级索引 + 前缀 planner + `EXPLAIN` + pending claims |
| 无三值逻辑/宽松类型 | `NULL=NULL` 语义错、非法类型静默转换 | `496680d` Kleene 三值逻辑 + 严格类型；Rust `eval.rs:and3/or3/to_bool` |
| SQL 不接事务 | BEGIN/COMMIT/ROLLBACK、savepoint、行锁全无 | `ab7f6f0` 快照隔离事务；`8b69c1e` MVCC/savepoint/FOR UPDATE；Rust `furnacedb-txn` |
| 无向量类型/索引 | 相似检索只能全表拉回客户端 | `d3e9d10` 编码+距离，`55a3dbe` VECTOR/KNN，`9b26bae` IVF，`779f1ce` Top-K/metrics，`53bc324` REINDEX+SQ8 |
| IVF 丢 NULL/分析靠猜 | 索引路径静默丢行；只有计划没有实跑数 | `506addb` NULL 列表对齐；`58cf3b0` EXPLAIN ANALYZE；Rust `NULL_LIST` 与 `vec_index_scans` |
| 拆文件时接口漂移 | 改值语义牵动整个执行器 | `489cb5d` 拆 value 叶子、`1277582` 拆 eval/scope；Rust 对应模块化 crate |

## 3 怎么做

执行总流程：

```
SQL 字符串
  → lex::lex(src) → Vec<Token>（含 span 与 quoted 标记）
  → parse::parse(sql) / parse_one(toks,&mut pos) → Parsed{stmt: Stmt}
  → SQL::query（SELECT/EXPLAIN）或 SQL::exec（DDL/DML/事务控制）
       ├─ SELECT:
       │    bind_table: load_schema → plan_table_use（前缀索引 seek）
       │                否则 plan_vector_use（ORDER BY 距离+LIMIT+匹配向量索引）
       │                → scan_table（索引前缀 / IVF 列表+NULL_LIST / 全表）
       │    JOIN: 对每个 Join 嵌套循环 merge_scopes + eval_where(on)
       │    WHERE: eval_where（NULL/未知只留 TRUE）
       │    project: 表达式/聚合 → GROUP BY/HAVING 哈希分组
       │    finish: DISTINCT → ORDER BY（必要时 top_k_select）→ OFFSET/LIMIT → ResultSet
       ├─ DML:
       │    exec_insert/update/delete → 构造 row/index/vector posting 写入集
       │    → Sink::apply：有事务则 txn.set/delete；否则一个 Batch 经 DB::apply 原子提交
       └─ DDL:
            CREATE/DROP TABLE、CREATE [UNIQUE] INDEX、CREATE VECTOR INDEX、
            REINDEX、DROP INDEX → 校验/回填/训练 → Sink 原子写 catalog+数据
```

存储布局（SQL 与向量键都按字节兼容历史实现）：

```
\x00__sql__/c/<table>                      表 schema（列/类型/NOT NULL/PK/DEFAULT/indexes/vector 参数）
\x00__sql__/d/<table>/<pkenc>              行：uvarint 列数 ++ 每列 [tag u8 + payload]
\x00__sql__/x/<table>/<iname>/<colvals>/<pkenc>   二级索引条目 → 行键
\x00__vec__/c/<table>/<iname>              质心镜像: nlists uvarint ++ dims u16LE ++ quant u8 ++ payload
\x00__vec__/p/<table>/<iname>/<list u32BE>/<pkenc> → 行键（list=0xFFFFFFFF 为 NULL_LIST）
```

保序编码（`value.rs:encode_ordered`）：INTEGER 翻符号位；REAL 先拒绝 NaN/Inf、把 `-0.0` 归一化为 `+0.0`，再按 IEEE 位翻转标准 trick 后大端；TEXT/BLOB 长度前缀+字节；NULL 只能出现在非 PK 索引列并用 `0x00` 单字节排序，PK 为 NULL 报 `NullPk`。这样 RocksDB 式前缀扫描的字节序与 SQL 值序一致；`-0.0` 修复让 `WHERE r = 0`/`WHERE r = -0.0` 与 UNIQUE 索引都把两个零当同一个值。

| 算子/路径 | 复杂度 | 说明 |
|---|---|---|
| 主键点查/前缀索引 seek | O(log n + m) 或前缀扫描 m 行 | planner 仅作咨询，命中 0 行时回退全扫以保留残余谓词错误 |
| 全表扫+过滤 | O(n) | 兜底；解码每行做严格类型检查 |
| NESTED LOOP JOIN | O(左行数 × 右行数) | 当前 JOIN 全在内存，无哈希 join/索引 join |
| HASH GROUP BY / 聚合 | 平均 O(n)，内存 O(组数) | 基于分组键哈希编码；无外排/溢写 |
| 精确 KNN | O(n × d) + Top-K 堆 O(n log k) 或全排序 | 无向量索引时的路径 |
| IVF KNN | 查询 O(nlists×d + 候选×d)，训练 O(rows×d×lists/iter) | `nprobe` 列表 + NULL_LIST 候选，再精确距离排序；召回取决于 nprobe |
| CREATE VECTOR INDEX / REINDEX | 全表训练 + 回填/重写所有 posting | 同步事务内完成，SQ8 质心镜像约 4 倍缩小；数据漂移需 REINDEX |

## 4 源码实现

- **词法与语法**：`crates/furnacedb-sql/src/lex.rs` 的 `lex(src) -> Result<Vec<Token>>` 手写扫描器；支持关键字表、注释（`--`、`/* */`）、数字、`'...'`（`''` 转义）、`X'hex'`、引号标识；`unescape_text`、`decode_blob` 是公开辅助。`parse.rs` 保留公开 AST 与 `parse(sql)`/`parse_one(&toks, &mut pos)` 入口（前者要求恰好一条语句，分号可选，结尾必须 EOF，否则 `UnexpectedToken`；空串/单分号 `EmptyStatement`），递归下降实现位于 `parse/parser.rs`。括号、调用参数、一元 `+/-` 与 `NOT` 的逻辑嵌套上限为 `MAX_EXPR_DEPTH=32`，超限返回 `Error::NestingTooDeep` 而不是栈溢出。类型有 `ColType::{Integer,Real,Text,Blob,Vector}`；`Expr` 覆盖列、字面量、一元/二元、`IS [NOT] NULL`、`BETWEEN`、`IN`、函数、聚合；`CREATE VECTOR INDEX` 选项默认 `lists=8`、`nprobe=min(lists,4)`、metric 默认 `l2`、quant 默认 `none`，解析阶段拒绝 `lists=0`/超 `MAX_LISTS=4096`/未知 metric/quant/`nprobe=0` 或 `>lists`。
- **值、schema 与编码**：`value.rs` 的 `Value` 枚举与 `encode_value`/`decode_value`（tag 0..5，长度前缀 uvarint，`decode_value` 对 `TAG_VEC` 重新 `decode_vec` 校验维度与长度）；`encode_ordered`/`encode_pk`/`encode_index_cols`/`index_entry_key`/`index_prefix`/`index_row_prefix`/`row_key`/`row_prefix`/`catalog_key`；`encode_schema`/`decode_schema` 序列化表结构（含索引与向量参数）并严格校验坏字节/重复索引/无效 tag；`TableSchema::col_index`、`IndexDef`、`VectorDef`、`ColSchema`。所有字节编码与历史 Zig/Go 兼容，测试 `value_codec_roundtrips_every_variant`、`value_order_preserving_pk_encoding_sorts_like_values`、`sql_signed_zero_index_seek_matches_both_zeros` 覆盖。
- **作用域与求值**：`scope.rs` 的 `Binding{table,col,val}`、`Scope`、`merge_scopes`、`rescope_alias`、`resolve_col`（未限定重名返回 `AmbiguousColumn`，找不到 `NoSuchColumn`）。`eval.rs` 的 `eval_where` 把三值 `to_bool` 的 `None` 当 false；`eval_expr` 返回严格类型结果，NULL 传播，并用 `MAX_EVAL_DEPTH=128` 限制 AST 求值递归深度（超限 `NestingTooDeep`）；`and3/or3` 实现 Kleene 逻辑（`false AND UNKNOWN = false`、`true OR UNKNOWN = true`）；`eval_arith` 对整数加减乘/取负做溢出检查（`Overflow`、除零 `DivisionByZero`、`i64::MIN / -1` `NumericOverflow`）；`cmp_values`/`compare_values` 做类型排序与 NULL 处理；`like_match`、`eval_in`、`eval_scalar_func`、`vec_distance_func`（`l2_distance`/`cosine_distance`/`inner_product`）都返回 `Result`。
- **表/元数据锁**：`LOCK TABLE name [IN] {SHARE|EXCLUSIVE} MODE [NOWAIT|WAIT n|WAIT FOREVER]` 需显式事务；`LOCK TABLE` 在表资源取 S/X；显式事务 DML 开始时自动表 IX，`FOR SHARE/UPDATE` 自动表 IS/IX + `TableRow{table,key}`；DDL 自动表 X + `Metadata(name)` X；普通 MVCC 快照读不被表锁阻塞。
- **范围/间隙锁**：二级索引等值前缀 `FOR SHARE/UPDATE` 先对 `index_prefix(table,index,prefix)` 加 `TableRange` 共享范围锁（上界 `prefix_successor`），再锁命中的 row key；DML 写索引键落入该前缀时 `set_in_table` 检查范围冲突返回 `LockConflict`，阻止幻影插入/搬迁；`SKIP LOCKED` 遇范围冲突跳过整批行；全表扫描无索引前缀时仅按行锁处理。普通 MVCC 快照读不受影响。
- **锁子句**（SQL 锁表面）：`FOR UPDATE`（X）与 `FOR SHARE`（S）可接等待策略：默认/`NOWAIT` 立刻 `LockConflict`；`WAIT <ms>` 最多等待给定毫秒，超时返回 `LockTimeout`；`WAIT FOREVER` 等待直到授予/取消/死锁/关闭；`SKIP LOCKED` 跳过拿不到锁的行（不报错、不进结果集）。仍需显式事务（否则 `NoTransaction`），限制单表且无 `DISTINCT`/聚合/连接（否则 `ForUpdateUnsupported`）；带锁子句不做向量 planner 加速。持有 S 锁后写入会把该行锁升级 X（其他 S/X 持有者存在则 `LockConflict`）。
- **执行器与事务**：`exec.rs` 的 `SQL { db: kv::DB, session: TxnSession }`，`TxnSession`（`exec/session.rs`）统一持有 `txn: Option<txn::Txn>`、`poison: Option<Error>` 与 `serializable: bool`；`SQL::Drop` 调 `session.close()` 自动回滚未提交事务；`exec` 拒绝 SELECT/EXPLAIN（`IsQuery`），`query` 拒绝非查询（`NotAQuery`）；事务内首错 `session.poison` 记录根错误，后续语句重放它，只有 `BEGIN`/`BEGIN SERIALIZABLE`/`COMMIT`/`ROLLBACK`/`ROLLBACK TO` 可恢复，`COMMIT` 若已中毒则回滚并返回根错误。`BEGIN [TRANSACTION] SERIALIZABLE` 解析为 `Stmt::BeginSerializable` 并设置 `TxnSession.serializable`；`s_get`/`s_scan` 仅在该严格事务内先登记 `Txn::note_read_key`/`note_read_prefix`（缺失键与空前缀也登记），`commit`/`rollback`/`close` 清除标志。`exec/{ddl,dml}.rs` 分别承载 DDL 与 DML，`exec/table.rs` 管 catalog/scan/表锁，`exec/row.rs:Sink::apply` 在事务中逐条 `Txn::set/delete`（缓冲镜像+batch），否则汇总成一个 `Batch` 调 `DB::apply` 原子落盘。`CREATE TABLE` 校验单 PK、非空列名、保留名 `sql_catalog`、VECTOR 不可当 PK/默认值等；`INSERT/UPDATE/DELETE` 维护行键、二级索引（UNIQUE 冲突 `DuplicateKey`/`LockConflict`）、向量 posting（`build_vector_posting` 对 NULL 写入 `NULL_LIST`，非 NULL 用 `assign` 选最近质心）；`UPDATE` 兼顾主键搬迁与索引旧键删除。
- **查询规划与聚合**：`select.rs` 的 `exec_select` 调 `bind_table`；`select/plan.rs` 的 `plan_table_use` 只处理单表 WHERE 的等值合取，把常量转成目标列类型（`normalize_seek_value` 把整数/实数互转、REAL `-0.0→+0.0`，类型不匹配则阻断 seek 强制全扫），选最长前缀索引；`scan_table` 用 `index_prefix` 前缀扫命中的 rowkey 再取行，**命中 0 行时回退全扫**以防残余谓词的类型错误/除零被空索引路径吞掉。`plan_vector_use` 要求单表、无 distinct/group/having/for_update、ORDER BY 首项为匹配列与字面量 probe 的距离函数且升序、存在 LIMIT、索引 metric/列匹配；`scan_table` 加载质心、`nearest_lists` 取 nprobe 列表、扫描 `NULL_LIST` 与这些列表的 posting、解码行并 `db.note_vector_scan(out.len())` 记录候选数；之后仍走完整 WHERE/投影/ORDER BY/LIMIT，所以候选结果会被精确重排，IVF 只窄化候选、不改变 NULL 行语义。聚合在 `select/aggregate.rs:aggregate`（5 种聚合、`GROUP BY/HAVING`、无 GROUP BY 的裸列报 `NotGrouped`、空表仍出一行）；`select/project.rs:finish` 处理 DISTINCT、ORDER BY（当 `w_end <= n/4` 用 `top_k_select` 堆，否则全排序）、OFFSET/LIMIT 与结果列 `OutType` 推断；`select/project.rs:subst_expr` 在替换 GROUP BY/HAVING/ORDER BY 别名时限制别名链深度 64 与总展开节点 4096（防止指数级 AST 复制）；`select/explain.rs:exec_explain` 生成计划行，`analyze=true` 时先真跑再追加 `Execution: N rows in Mus` 与（若有向量扫描）`Vector: C candidates in S scans`。
- **向量 crate**：`crates/furnacedb-vec/src/codec.rs` `MAX_DIMS=4096`、`encode`/`decode_view`/`decode`、`parse_text`（严格括号/逗号/有限值/维度匹配）、`Metric::{L2,Cosine,InnerProduct}`（tag 0/1/2）与 `distance`（L2 用平方距离避免 sqrt、Cosine 零范数 `ZeroNorm`、IP 取负内积）、`Quant::{None,SQ8}`、`sq8_encode`/`sq8_decode_view`/`sq8_decode`（布局 `dims u16LE ++ min f32 ++ span f32 ++ dims×u8`，误差半格，span 溢出/非有限拒绝）；`index.rs` `VEC_PFX`、`NULL_LIST=u32::MAX`、`TRAIN_SEED=0x56454354_4F524156`、`MAX_LISTS=4096`、`SplitMix64`、`centroids_key`/`posting_family`/`posting_prefix`/`posting_key`、`encode_centroids`/`decode_centroids`（校验 nlists/dims/quant 与负载长度，SQ8 逐行 `10+dims` 切片解码）、`assign`（平局确定性取小 list）、`nearest_lists`、`train`（确定性 k-means++ 种子 + 最多 25 轮 Lloyd；空输入生成确定性伪质心）。`exec/ddl.rs:train_vector_index` 先编码质心镜像再解码成 `effective_cents` 用于回填 posting，确保 SQ8 舍入后 CREATE 与 INSERT/UPDATE 的列表归属一致；`REINDEX` 删除旧 posting family 后同参数重训重写；`CLI` 的 `vecbench` 用固定 `GoRand(0xBE4C4)` 生成 8 维簇、比较精确 KNN 与 IVF 的 recall/延迟并输出 CSV。
- **CLI 与错误**：`crates/furnacedb-cli/src/commands/sql.rs:run` 的 `sql` 动词（参数解析在 `command.rs`，输出格式化在 `format.rs`）把参数用空格拼接，先 `sqldb.query(&stmt)`：成功则打印 `col|col` 表头与行（NULL 打 `NULL`、BLOB 大写十六进制、VECTOR 渲染 `[f, f]`、REAL 用 `format_g`）；若错误满足 `is_query_fallback_error`（`NotAQuery` 或 `Error::is_bad_sql()` 的解析/词法错误），则回退 `sqldb.exec_script(&stmt)` 支持分号多语句/显式事务并输出 `ok: <affected>`。退出码：用法错 2、`get` 未找到 1、其他错误 1；`put/delete` 等成功输出在 `DbSession::finish` 完成 `sync_all + close` 之后打印，close 错误也会传播。`error.rs` 用 exact `Error` 变体替代 Go sentinel 包装，`is_bad_sql()` 汇总词法/解析类错误（含 `NestingTooDeep`），`translate_txn_err` 把 `furnacedb_txn::Error` 映射为 SQL 错误；所有 SQL/向量解码失败均为 `Corruption`/`TypeMismatch`/`BadVector` 等，不 panic。

## 5 在本仓库的演进

- 历史 Zig 阶段：`496680d` 落地 `sql_lex/sql_parse/sql_exec/sql_value` 雏形与 CLI、hostile；`ab7f6f0` 接快照事务；`8b69c1e` 补 savepoint/FOR UPDATE/schema 冲突；`9308f35` 加 UNIQUE 二级索引、前缀 planner、`EXPLAIN`、pending claims；`489cb5d` 把值编码拆成 `sql_value` 叶子；`1277582` 拆出 `sql_eval`/`sql_scope`；`d3e9d10` 向量规范编码与距离；`55a3dbe` `VECTOR` 类型/强制转换/精确 KNN；`9b26bae` IVF 训练/维护/规划；`779f1ce` Top-K 堆与向量指标；`53bc324` REINDEX 与 SQ8 质心；`58cf3b0` EXPLAIN ANALYZE；`506addb` 修 IVF 丢 NULL 行并加 `null_list` 与扫描指标。注意这些提交在历史分支/手记中，行号已不代表当前 Rust 代码。
- Rust 完整移植 `fbaf754`（当前分支祖先）：按 `lex/parse/value/scope/eval/select/exec` 拆到 `furnacedb-sql`，把 `Value` 改为枚举、错误改为 exact `Error`、执行器改持 `kv::DB` + `Option<txn::Txn>`，`Txn::commit(self)` 消费式提交并走 `DB::commit_txn` 在单次 DB 锁内完成写/范围/读/schema/DDL 栅栏检查；带入 Go 移植复查修复过的 SQL 正确性项：REAL 保序编码 `-0.0→+0.0`（索引/UNIQUE 一致）、索引 seek 零命中回退顺序扫描、SQ8 质心解码与 posting 归属一致、DDL 行栅栏与原子提交、CLI 多语句脚本回退 `exec_script`；保持与历史 SQL/向量键字节编码兼容（`testdata/sql-db` 夹具可读可查）。
- 严格可串行化 `1474731`：新增 `Stmt::BeginSerializable`、`SQL.serializable`、`s_get`/`s_scan` 读键与读前缀登记、`Txn::note_read_prefix` / `TxnCommitRequest.read_prefixes` 单锁校验；默认 `BEGIN` 仍为 SI。详见 [strict-serializability.md](strict-serializability.md) 与 [设计手记](../.commit/1474731-sql-strict-serializability.md)。
- 后续 `c2c5a15`：补齐懒迭代器与旧表删除后的 reopen 行为，不改变 SQL 语义；`6a0ad94` 稳定回环 TCP 墙钟测试；`807fb27` 修复被移除 Raft 节点竞选与 crash-loop 进程组等待问题，使包含 SQL/crash 断言的端到端回归稳定。详见 `../.commit/fbaf754-rust-port.md`、`../.commit/c2c5a15-pr1-rust-parity.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。

- SQL 锁子句 `84e7d5c`：`Select` 新增 `SelectLock { strength: Update|Share, wait }` 与 `SelectLockStrength/SelectLockWait`，解析 `FOR UPDATE|SHARE [NOWAIT|SKIP LOCKED|WAIT n|WAIT FOREVER]`；执行时按行调用 `Txn::lock_mode`，`SKIP LOCKED` 跳过冲突行，共享锁写入升级 X；SQL 错误增加 `LockTimeout`/`Deadlock`。详见 `../.commit/84e7d5c-sql-lock-clauses.md`。
- 表/意向/元数据锁 `8f91474`：新增 `Stmt::LockTable`/`LOCK TABLE`、`TableRow` 资源、DML 自动表 IX、DDL 表 X+Metadata X；并发显式 DDL/DML 冲突改为语句时 `LockConflict`。详见 `../.commit/8f91474-table-metadata-locks.md`。
- SQL 分层与递归上限 `06bab90`：AST 留在 `parse.rs`、解析器移入 `parse/parser.rs`；执行器拆为 `exec/{session,table,row,ddl,dml}.rs`，`TxnSession` 收口事务/毒化/严格标志；SELECT 拆为 `select/{model,plan,project,aggregate,explain,views}.rs`。同时新增解析嵌套上限 32、求值深度上限 128、别名替换深度 64/节点 4096 与 `Error::NestingTooDeep`（6 个安全回归测试）。详见 `../.commit/06bab90-sql-layering-and-nesting-limits.md`。
- 范围/间隙锁 `4bc87dc`：`LockResource::TableRange`、`Txn::lock_table_range/lock_table_prefix`、跨资源点↔范围与范围↔范围冲突；SQL 二级索引等值锁查询自动锁前缀，DML 写索引键检查范围冲突阻止幻影；新增 `sql_index_prefix_range_lock_blocks_phantom_inserts`。详见 `../.commit/4bc87dc-gap-range-locks.md`。

## 6 动手玩

1. SQL 基础、三值逻辑、JOIN/GROUP BY 与索引/符号零：

```sh
cargo test -p furnacedb-sql --lib sql_crud_basics
cargo test -p furnacedb-sql --lib sql_three_valued_logic
cargo test -p furnacedb-sql --lib sql_join_and_group_by
cargo test -p furnacedb-sql --lib sql_unique_index_enforcement
cargo test -p furnacedb-sql --lib sql_signed_zero_index_seek_matches_both_zeros
cargo test -p furnacedb-sql --lib sql_hostile_garbage_fragments_no_panic
cargo test -p furnacedb-sql --lib parser_rejects_deeply_nested_expressions
cargo test -p furnacedb-sql --lib evaluator_rejects_deep_programmatic_expression
cargo test -p furnacedb-sql --lib alias_substitution_rejects_exponential_expansion
# 事务隔离：默认 SI 与显式严格可串行化
cargo test -p furnacedb-sql --lib sql_serializable_prevents_write_skew_and_phantoms
cargo test -p furnacedb-sql --lib sql_default_begin_still_allows_write_skew
cargo test -p furnacedb-sql --lib sql_serializable_read_key_and_missing_reads_conflict
```

2. 向量 IVF / SQ8 / NULL 对齐 / EXPLAIN ANALYZE：

```sh
cargo test -p furnacedb-sql --lib vector_ivf_recall_on_clustered_data
cargo test -p furnacedb-sql --lib vector_quantize_sq8_end_to_end
cargo test -p furnacedb-sql --lib vector_index_matches_exact_path_with_nulls_present
cargo test -p furnacedb-sql --lib vector_reindex_rebuilds_over_drifted_data
cargo test -p furnacedb-sql --lib explain_analyze_reports_actuals
cargo test -p furnacedb-vec --lib train_separates_obvious_clusters_deterministically
```

3. CLI 一条龙（含多语句事务与 EXPLAIN）：

```sh
cargo build --release --workspace
BIN=./target/release/furnacedb
$BIN sql /tmp/s1 "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
$BIN sql /tmp/s1 "INSERT INTO t VALUES (1,7),(2,14);"
$BIN sql /tmp/s1 "SELECT * FROM t ORDER BY id;"
$BIN sql /tmp/s1 "BEGIN; UPDATE t SET v = 21 WHERE id = 1; COMMIT;"
$BIN sql /tmp/s1 "EXPLAIN SELECT * FROM t WHERE id = 1;"
```

4. CLI 向量 KNN + IVF + SQ8 + REINDEX：

```sh
$BIN sql /tmp/v1 "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
$BIN sql /tmp/v1 "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');"
$BIN sql /tmp/v1 "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
$BIN sql /tmp/v1 "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1 METRIC l2 QUANTIZE sq8;"
$BIN sql /tmp/v1 "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
$BIN sql /tmp/v1 "REINDEX INDEX iv;"
```

5. 小 Rust 实验（直接调 `SQL::new`，演示事务与向量距离）：

```rust
use furnacedb_sql::SQL;
use furnacedb_kv::{Options, DB};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = DB::open("/tmp/sql-demo", Options::for_tests())?;
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);")?;
    s.exec_script("BEGIN; INSERT INTO t VALUES (1, 7), (2, NULL); COMMIT;")?;
    let rs = s.query("SELECT id, v FROM t WHERE v IS NULL;")?;
    assert_eq!(rs.rows.len(), 1);
    s.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));")?;
    s.exec("INSERT INTO docs VALUES (1, '[0,0]'), (2, '[3,0]');")?;
    // 单条 SELECT 走 query；多语句/显式事务脚本走 exec_script
    let rs = s.query("SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;")?;
    println!("nearest id = {:?}", rs.rows[0][0]);
    Ok(())
}
```

6. CLI 回归测试（旧夹具与多语句脚本）可另跑 `cargo test -p furnacedb-cli --test cli cli_sql_verb_queries_and_script_transactions` 与 `cargo test --workspace`。

## 7 自测 7 问

1. **问：`WHERE v = NULL` 为什么查不到行？**
   <details><summary>答案</summary>三值逻辑下 `NULL = anything` 结果是 `UNKNOWN`，不是 `TRUE`；`eval_where` 调 `to_bool` 得到 `None` 后按 false 处理，只保留 TRUE 行。要判断空值必须用 `IS NULL` / `IS NOT NULL`；`and3/or3` 也遵守 Kleene 表（`false AND UNKNOWN = false`，但 WHERE 最终仍要求真）。</details>

2. **问：索引/向量 planner 会改变查询结果吗？**
   <details><summary>答案</summary>普通二级索引 planner 只是缩小候选（前缀 seek），之后仍逐行执行完整 WHERE，且零命中时会回退全表扫以保留残余谓词的类型错误/除零；所以 planner 最多让查询变慢或变快，不应改变结果。IVF 则是明确的有损召回：只扫 `nprobe` 个最近质心列表 + `NULL_LIST`，候选少于精确 KNN 是预期行为，但 NULL 行必须两条路径一致（`506addb` 历史修复的正是 IVF 静默丢 NULL），候选随后仍用完整距离函数精确排序并应用 `LIMIT`。</details>

3. **问：`INSERT` 多行一半崩溃会留下半张表吗？**
   <details><summary>答案</summary>不会。SQL 的 `Sink::apply` 把所有点写/索引/向量 posting 汇总进一个 `Batch`（或当前 `Transaction` 的缓冲批次），`DB::apply` 以单个 WAL 记录写入并整体重放；`scripts/crash-loop.sh` 每批 50 行 INSERT 后随机 kill-9，再断言批次只有“整批在”或“整批不在”，出现 `PARTIAL` 即失败。注意在显式 `BEGIN...COMMIT` 脚本中未 COMMIT 的事务在 crash 后自然没有落盘。</details>

4. **问：`SQL` 事务的隔离级别是什么？`SQL` 对象 Drop 会怎样？**
   <details><summary>答案</summary>默认是快照隔离（SI）：`BEGIN` 固定 `begin_seq` 快照，写先进入镜像和操作缓冲；`COMMIT` 通过 `DB::commit_txn` 在单次 DB 锁内完成写键、范围、读依赖、DDL 行栅栏与 schema 检查并原子应用批次，默认写偏斜仍可能发生。需要严格可串行化时显式使用 `BEGIN [TRANSACTION] SERIALIZABLE`：`s_get`/`s_scan` 自动登记读键与读前缀，提交时验证并发点写、前缀幻影与区间删除，冲突返回 `WriteConflict` 并回滚（应用重试）；前缀/范围校验是保守 OCC。`SQL` 的 `Drop` 会自动回滚未提交事务；事务内首个语句错误毒化事务并回滚，后续仅控制语句可恢复。</details>

5. **问：`FOR UPDATE SKIP LOCKED` 是跳过“锁”还是跳过“整行结果”？**
   <details><summary>答案</summary>当前实现跳过整行：锁申请遇到 `LockConflict` 时该行不进入结果集，因此可以用它实现多 worker 争抢队列（每个 worker 拿到不同未锁行）。注意仍是 pre-LIMIT 超集加锁：在投影阶段按行加锁，`LIMIT` 之后还会裁剪，可能锁到最终不返回的行。</details>

6. **问：`LOCK TABLE t IN SHARE MODE` 为什么不会阻塞普通 `SELECT`，却会阻塞 `UPDATE`？**
   <details><summary>答案</summary>普通 `SELECT` 走 MVCC 快照读，不申请表意向锁；`UPDATE/INSERT/DELETE` 在显式事务中先申请表 IX，表 S 与 IX 冲突；`FOR UPDATE` 也申请 IX，`FOR SHARE` 只申请 IS（与表 S 相容）。</details>

7. **问：索引前缀范围锁为什么会挡住 INSERT，却不是表锁？**
   <details><summary>答案</summary>二级索引等值查询前缀被转换成同表半开 `TableRange` 共享锁；插入同组新行要写同前缀的新索引键（X 锁），与范围 S 冲突；插入其他组的键在范围外因此不受影响。它不锁整表，也不阻塞普通 MVCC 读快照。</details>

## 8 误区与扩展

- **误解“SQL 层默认保证可串行化”。** 纠正：默认 `BEGIN` 只提供快照隔离与 first-committer-wins，写偏斜仍可能发生。需要严格可串行化时显式使用 `BEGIN [TRANSACTION] SERIALIZABLE`（冲突在 `COMMIT` 返回 `WriteConflict` 并回滚，应用重试），或用 `SELECT ... FOR UPDATE` 显式占锁（NOWAIT，拿不到即 `LockConflict`）；严格模式的前缀/范围校验保守，可能对无关并发写误报。
- **误解“`EXPLAIN` 会执行查询”。** 纠正：普通 `EXPLAIN` 只基于 schema/where/order 做计划文案，不读取数据行；`EXPLAIN ANALYZE` 才会先真实执行 `exec_select`（`FOR UPDATE` 照常加锁，DDL 回填不参与本次计数差值），有错误直接穿透不返回半截计划，成功后才追加实际行数/耗时与向量候选统计。
- **误解“IVF 结果必须和精确 KNN 一模一样”。** 纠正：IVF 是近似索引，召回由 `nprobe`/`lists`/数据分布与是否 REINDEX 决定；默认 `nprobe=min(lists,4)`，可显式调到 `lists` 使候选全量从而对齐精确结果（测试 `vector_ivf_with_full_nprobe_equals_exact_search`）。但 NULL 行因排序最前，必须通过 `NULL_LIST` 始终进入候选，不能因近似而缺失。
- **误解“`-0.0` 与 `+0.0` 是两个不同键，索引可以区分”。** 纠正：SQL 数值语义中两者相等；`encode_ordered` 把 REAL 的 `-0.0` 规范化为 `+0.0`，`normalize_seek_value` 对查询常量同样处理，并查索引时同时匹配；UNIQUE 索引也把两者视为同一值（`sql_signed_zero_index_seek_matches_both_zeros`）。
- **误解“`CLI sql` 只支持单条语句”。** 纠正：`query` 失败且错误属于 `NotAQuery` 或 `is_bad_sql()` 时回退 `exec_script`，可分号执行多语句和显式事务，输出 `ok: <affected>`；普通 `SELECT`/`EXPLAIN` 走表格输出。用法错误退出码 2，运行错误退出码 1。

延伸阅读：[SQL 迷你数据库](../docs/21-SQL-迷你数据库.md)、[事务与快照隔离](../docs/22-事务-快照隔离.md)、[向量检索 IVF](../docs/24-向量检索-IVF索引.md)、[MVCC 事务](../.data-structures/mvcc-txn.md)、[向量索引](../.data-structures/vector-index.md)、[二级索引](../.data-structures/secondary-index.md)、[SQL 层手记](../.commit/496680d-sql-layer.md)、[唯一索引手记](../.commit/9308f35-unique-index.md)、[REINDEX 与 SQ8 手记](../.commit/53bc324-reindex-sq8.md)、[复查硬化手记](../.commit/506addb-review-hardening.md)、[Rust 移植手记](../.commit/fbaf754-rust-port.md)、[向量检索算法](vector-search.md)、[严格可串行化](strict-serializability.md)、[严格可串行化手记](../.commit/1474731-sql-strict-serializability.md)。
