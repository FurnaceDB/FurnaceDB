# 给 SQL 翻译官分科：解析/执行/查询分层与递归预算

> 提交：`06bab90` —— 把 `parse.rs`、`exec.rs`、`select.rs` 三个千行级文件按职责拆为 `parse/parser.rs`、`exec/{session,table,row,ddl,dml}.rs`、`select/{model,plan,project,aggregate,explain,views}.rs`；抽出 `TxnSession`；为解析、求值、别名替换加上硬性递归/展开预算与 `Error::NestingTooDeep`。

## 为什么做

`furnacedb-sql` 在移植初期按 Go/Zig 的“大文件”形状落地：`parse.rs` 同时放 AST 与 1200 行递归下降；`exec.rs` 把会话事务/毒化、DDL、DML、catalog 读取、行编码和 `Sink` 混在一起；`select.rs` 把绑定、规划、投影、聚合、排序、EXPLAIN 与视图全放在一个 2000 行文件里。后果有两个：

1. **职责与状态没有边界**：`SQL` 直接暴露 `txn`/`txn_err`/`serializable` 三个字段，`commit`、`rollback`、`close`、中毒恢复、savepoint 各写一遍标志清理；新增路径只要漏清一个布尔值就会让后续查询误登记读集或丢失毒化错误。
2. **不可信 SQL 可把进程打崩**：递归下降解析器、表达式求值、别名替换都在输入派生的 AST/别名图上递归，且没有深度或展开预算。一个 `SELECT ((((...))))` 或指数级别名定义就能触发栈溢出或内存放大——Rust 栈溢出是进程 abort，不能被 `Result` 捕获。

这次同时修“结构”和“安全边界”：让每个模块只拥有一类状态/算法，并把所有递归入口变成有预算的纯函数。

## 方案是怎么选出来的

- **AST 留在 `parse.rs`，递归下降搬进 `parse/parser.rs`**
  - 采用原因：公开 AST 类型与 `parse`/`parse_one` 入口路径不变，现有文档锚点 `parse.rs:Stmt` 继续有效；parser 通过 `super::*` 使用 AST，且 `Parser` 不再污染 AST 文件。`parse.rs` 从 1715 行降到 472 行。
  - 备选一：把 AST 搬到 `ast.rs`。否决：会改变模块可见路径与文档锚点，收益只是“parse.rs 更短”；parser 单独成模块已经达到目的。
  - 备选二：保留单文件只加递归参数。否决：解析器状态与 AST 仍混在一起，且文件大改时 review 噪音高。

- **执行器按“会话 / 目录与锁 / 行编解码与写入 / DDL / DML”拆五个子模块**
  - `exec/session.rs`：新增 `TxnSession`。`SQL { db, session }` 只保留数据库句柄与会话状态机；`begin/commit/rollback/close/savepoint/rollback_to/note_read_key/note_read_prefix` 集中在一个 `impl`。`SQL` 的 `Drop` 只调 `session.close()`。
  - `exec/table.rs`：只读桥（`load_schema`、`find_index_table`、`scan_table`、`load_vector_centroids`）与表/元数据锁包装（`lock_ddl_table`、`lock_ddl_metadata`、`begin_table_write`、`fence_table_rows`、`exec_lock_table`）。
  - `exec/row.rs`：SQL `Value`/`Scope` ↔ KV 字节（`encode_row`、`coerce_for_store`、`build_row_from_values`、`decode_scope`、`scope_row`、`build_vector_posting`）与 `Sink`（事务缓冲或单 `Batch` 自动提交）。
  - `exec/ddl.rs` / `exec/dml.rs`：只编排对应语句；DDL 不再知道行锁内部结构，DML 不再知道索引建表流程。
  - 备选：把 `TxnSession` 的内容直接做成 `SQL` 的公开字段但加注释。否决：调用点（尤其 `select.rs`）仍可绕过状态迁移直接改字段；私有字段 + `txn_mut()` 访问器把生命周期锁在方法里。

- **SELECT 管线拆为模型 / 规划 / 投影 / 聚合 / EXPLAIN / 视图**
  - `select/model.rs`：`BoundTable`、`WorkRow`、`WorkOut`、`OrderKey`、`ExpItem`、`AliasDef` 等共享中间结构，字段 `pub(super)` 仅供 `select` 子树使用。
  - `select/plan.rs`：`IndexUse`/`VectorUse`、`plan_table_use`、`plan_vector_use`、`conjuncts`、`normalize_seek_value`。
  - `select/project.rs`：SELECT 列表、星号展开、别名替换、ORDER BY/DISTINCT/LIMIT 与 Top-K。
  - `select/aggregate.rs`：`GROUP BY`/`HAVING`、`AggState`/`Group` 与 5 种聚合、分组表达式求值。
  - `select/explain.rs` / `select/views.rs`：EXPLAIN 与 `sql_catalog`/`sql_indexes` 视图渲染。
  - 备选：只拆 `exec.rs`，保留 2000 行 `select.rs`。否决：查询管线仍有“规划/投影/聚合/别名替换”四种改动理由挤在一起，且别名展开预算应属于投影模块。

- **安全上限选择“显式预算 + 解析错误”而不是线程栈调大**
  - 解析：`MAX_EXPR_DEPTH = 32`，在括号、函数调用、一元 `+/-`、`NOT` 的递归入口用 `Parser::with_nesting` 递增/递减；超限返回 `Error::NestingTooDeep`。
  - 求值：`MAX_EVAL_DEPTH = 128`，`eval_expr`/`eval_binary`/`eval_in`/`eval_func` 递归时传 `depth`；直接 API 构造深 AST 也受保护。
  - 别名替换：`MAX_ALIAS_DEPTH = 64` 与 `MAX_SUBST_NODES = 4096`；`subst_inner` 每次进入扣 1 个节点预算，循环别名仍优先报 `CyclicAlias`。
  - `Error::NestingTooDeep` 纳入 `is_bad_sql()`，CLI/调用方与既有解析错误一样处理；不新增 panic 或线程。

## 关键机制

- **会话状态机**（`exec/session.rs:TxnSession`）：
  - `begin`：已有事务返回 `AlreadyInTransaction`；`Txn::begin` 失败不污染旧状态。
  - `commit`：无事务 `NoTransaction`；有 `poison` 时取走事务并 `rollback`，清 `serializable`，返回根错误；否则 `take` 事务提交并清标志。
  - `rollback`/`close`/`rollback_to`：`rollback_to` 在回滚 savepoint 后同时清 `poison`（局部回滚已撤销出错语句的写入）；`close` 幂等供 `Drop` 调用。
  - `note_read_key`/`note_read_prefix`：仅在 `serializable && txn.is_some()` 时登记；标志与事务同生命周期，避免“事务已结束但标志还在”的悬挂读依赖。
- **写入缓冲**（`exec/row.rs:Sink`）：保持原语义——有事务逐条 `set_in_table`/`delete_in_table`（自动检查表行锁/范围锁并升级本事务的 S/U 行锁）；无事务时把同一条语句的全部 `Set`/`Delete` 合并成一个 `kv::Batch`，经 `DB::apply` 原子落盘。
- **规划与执行分离**：`select/plan.rs` 只读 `TableSchema`/WHERE/ORDER/LIMIT 产出 `IndexUse`/`VectorUse`，不访问 DB；`exec/table.rs:scan_table` 消费计划并负责“索引零命中回退全扫”、IVF 候选扫描与 `note_vector_scan`。`select/explain.rs` 复用同一 planner，因此 EXPLAIN 与实际执行不会漂移。
- **别名替换预算**（`select/project.rs:subst_inner`）：别名只在 GROUP BY/HAVING/ORDER BY 中替换；`a1 = a0+a0, a2=a1+a1, ...` 每次展开会复制子树，节点预算在构造前阻断指数暴涨；链式别名 `a0 -> a1 -> ... -> a199` 在深度 64 处返回 `NestingTooDeep`。

## 过程中抓到的 bug

1. **128 层解析上限仍会在 2 MiB 线程栈上溢出**
   - 现象：新增 `parser_rejects_deeply_nested_expressions` 后，测试进程报 `thread ... has overflowed its stack` 并 SIGABRT；当时解析上限是 128。
   - 根因：一个逻辑括号层要穿过 `parse_or → parse_and → parse_not → parse_predicate → parse_concat → parse_add → parse_mul → parse_unary → parse_primary` 九层调用；`parse_predicate` 等函数栈帧较大，128 层约 1152 个栈帧就超过 libtest 线程默认栈（2 MiB）。只靠“看起来不大”的 128 不可靠。
   - 修法：把 `MAX_EXPR_DEPTH` 降到 32（极端恶意输入仍会被拒，正常 SQL 远低于 32 层），并用 300 层括号/一元/NOT/函数调用与 32 层合法输入成对回归；求值的 `MAX_EVAL_DEPTH` 保持 128（单帧小，且与解析的逻辑层不是同一量纲）。
2. **别名展开可在求值前造成指数级 AST / 深递归**
   - 现象：`SELECT 1 AS a0, a0 + a0 AS a1, a1 + a1 AS a2, ... ORDER BY a24` 在 `subst_expr` 递归展开时会把 AST 节点数放大到 2^24 级别；链式别名 `... ORDER BY a199` 会产生 199 层递归。两者都发生在 `eval_expr` 的深度守卫之前，能直接耗尽内存或栈。
   - 根因：`subst_inner` 只检查环（`stack` 重名）但没有深度上限，也没有统计复制出的节点数；规划/投影阶段默认“用户表达式不会太坏”。
   - 修法：`subst_expr` 初始化 `budget = MAX_SUBST_NODES (4096)`，`subst_inner` 每次进入先扣减；同时 `stack.len() >= MAX_ALIAS_DEPTH (64)` 返回 `NestingTooDeep`。测试 `alias_substitution_rejects_exponential_expansion` 与 `alias_substitution_rejects_deep_alias_chains` 分别覆盖两种攻击；`CyclicAlias` 仍由既有环检测返回。
3. **会话字段散落导致的维护风险（顺手收口）**
   - 旧 `SQL` 的 `txn`/`txn_err`/`serializable` 在 `exec.rs` 与 `select.rs` 中直接读写，`rollback_to` 手工清 `txn_err`、`commit` 手工清 `serializable`；拆模块时若照搬字段访问，任何新分支漏清都会留下悬挂状态。抽出 `TxnSession` 后，状态转换只在 `exec/session.rs` 发生，`select.rs` 只能通过 `in_transaction()`/`txn_mut()` 查询或借用事务。全部事务/毒化/savepoint/锁测试保持通过。

## 验证矩阵

- `cargo fmt --all -- --check`：通过。
- `cargo clippy --workspace --all-targets -- -D warnings`：通过（拆模块后的未使用导入与私有接口告警已清理）。
- `cargo test --workspace --quiet`（debug）：**470 passed / 0 failed / 0 ignored**（SQL 93 个，较上一基线 464/87 增加 6 个安全回归：4 个解析/求值嵌套边界 + 2 个别名替换预算）。
- `cargo test --workspace --release --quiet`：**470 passed / 0 failed / 0 ignored**。
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`：通过。
- 定向测试：
  - `parser_rejects_deeply_nested_expressions`、`parser_accepts_moderately_nested_expressions`
  - `evaluator_rejects_deep_programmatic_expression`、`evaluator_accepts_moderately_nested_programmatic_expression`
  - `alias_substitution_rejects_exponential_expansion`、`alias_substitution_rejects_deep_alias_chains`
  - 既有 `sql_hostile_garbage_fragments_no_panic`、事务隔离/严格可串行化/锁/SQL 向量索引测试全部通过。
- 文档：更新 `docs/26-架构分层与职责边界.md` §4（SQL 模块地图 + 上限表）、`.algorithms/sql.md`、`.algorithms/hostile.md`、`strict-serializability.md`、`mvcc-txn.md`、`secondary-index.md`、`vector-index.md`、`topk-select.md`、各地图与测试计数。

## 诚实声明

- 本次不改变 SQL 语法/AST 公共路径、不改变键/行/向量字节格式、不改变默认 SI 或严格可串行化语义、不改变锁协议；`parse.rs`、`exec.rs`、`select.rs` 仍是从 crate 外导入的入口（`lex`/`parse`/表达式求值相关公开项继续由 `lib.rs` 重导出）。
- 解析深度上限 32 是安全检查而非完整 SQL 标准限制；极深但合法的嵌套（>32 层）会被拒绝并提示 `NestingTooDeep`，如需支持更高深度应把表达式解析改为显式栈迭代而不是调大递归上限。
- 别名预算只覆盖 `subst_inner` 的替换阶段；解析器产出的原始 AST 深度已由 32 层上限约束，`eval.rs` 的 128 节点预算保护直接 API 构造的 AST。向量/聚合等其它递归遍历依赖同一 AST 深度前提，本次未为每个遍历函数单独复制一套预算。
- 文件拆分是行为保持型重构 + 显式安全上限，不引入新依赖或新线程；SQL 以外的 crate（Txn/Raft/Replication）内部布局不在本 PR 范围。
