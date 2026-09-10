# 索引即契约：UNIQUE 二级索引全链路

> 提交：`9308f35` —— 1526 行：`sql_exec` 增 DDL/维护/前缀 planner/EXPLAIN（1218 行），`sql_parse/lex` 增语法，`db/txn` 增 pending 声明，schema 编码向后兼容。
> 对应需求：SQL 从“全表扫”走向“有索引可用+UNIQUE 可信”，不做则等值查询永远全量、唯一性只剩 PK 一根独苗。

## 为什么做

此前表只有 PK 前缀扫：`WHERE v=1` 也要把全表行解出来逐行过滤；唯一性只有 PK，业务唯一键（邮箱、单号）只能靠“先查后插”的竞态窗口保证。1526 行做三件事：CREATE/DROP INDEX 落盘可用、DML 自动维护索引、UNIQUE 在并发下仍可信（单机可信，不是分布式可信）。 planner 只是前缀 seek 的“咨询意见”，正确性永远由行过滤兜底——快错不如慢对。

## 方案是怎么选出来的

1. **非 UNIQUE 也全做（毙）**——非唯一索引无契约压力却要付同样的维护与 planner 复杂度；本轮只做 UNIQUE（+退化为普通索引的存储形态），把“契约最硬的”先立住，普通索引是后续加法。
2. **异步/后台建索引（毙）**——backfill 与并发写交织要水位、追补、可见性三件套；本轮建索引是事务内同步回填：扫表、逐行 `buildIndexEntry`、UNIQUE 预检全过才写 schema+条目，违例即零副作用 abort。
3. **planner 改写语义（毙）**——让索引直接决定结果集，planner bug 即错结果。采用“advisory seek+行过滤”：索引只缩小扫描前缀，WHERE 仍逐行验，注释写死“planner bug 只能变慢不能变错”。
4. **并发唯一靠提交时扫前缀（毙为主力）** vs **pending 声明快败（采用）**——两事务插同唯一值不同 PK，key 级 FCW 看不见彼此（键不同），提交扫也可能同时通过。采用 `pending_unique` 声明制：写前先 claim 同值前缀，他人活着即 `LockConflict` 快败；savepoint 回滚按 batch 游标准确 retract。

## 关键机制

- **比喻**：剧院对号入座。每个 UNIQUE 值是一把椅子（colenc 前缀），入场先举牌占座（`claimUnique`），两个人举同一把椅子后来者立刻被请出（NOWAIT），中场退票只退自己之后买的（savepoint cursor retract），散场牌子全收（commit/rollback 清 owner 项）。
- **键格式**：`x/<table>/<iname>/<tagged col vals>/<pkenc>`（`src/sql_exec.zig:420` 的 `buildIndexEntry`，insert/delete 同源，同一行同 def 永得同键，NULL 唯一行按 Postgres 规则直接无条目）。前缀 seek 用前导列编码（`indexPrefix`），NULL 无等值匹配 planner 侧永不为 NULL。
- **UNIQUE 双保险**：语句内 `seen` 去重+`sScan` 前缀扫（含己未提交）+`checkUniquePending` 跨事务快败（`src/sql_exec.zig:452` 的 `checkUnique`，`me` 为 0 即 autocommit 无声明）；建索引回填同套检查+失败零副作用。
- **pending 声明**：`src/db.zig:1362` 的 `claimUnique`（首胜：重 claim 保留最早 cursor，savepoint 截断才不 strand）、`src/db.zig:1379` 按游标 retract、`removePendsOf` 随 `unregisterTxn` 全清（两阶段，OOM 宁可多挡不少挡）；`src/txn.zig:480` 的 `registerUnique` 以当前 batch 长为 cursor。
- **planner+EXPLAIN**：单表无连接才 seek，其余回全扫（`src/sql_exec.zig:1965` 的 `execExplain` 与真实 planner 同源，描述不可能漂移）；poison 事务语义（首错毒化、仅 ROLLBACK/ROLLBACK TO 可愈，`src/sql_exec.zig:721` 的 `txn_err`+`:778` 的 `recoversTxn`）保证索引维护失败不半吊子。

## 过程中抓到的 bug

1. **UPDATE 搬键自撞**：行键/索引值搬家时，新前缀扫到“自己正要搬走的旧条目”即误报 `DuplicateKey`。修法：`checkUnique` 带 `ignore_key` 豁免正被搬走的自家旧键；复现：UPDATE 把唯一列从 A 改到 B（B 无人用），修前自撞、修后通过，真冲突（B 有人）仍报。
2. **savepoint 幽灵占座**：回滚后已撤行的 pending 前缀不收，后续他人插同值被 ghost-block。修法：`rollbackTo` 截 batch 尾同时 `truncateUniquePending(id, sp.batch_len)`（`src/txn.zig:490`），`>=` 语义因“savepoint 长处的首语句恰注册于该长”；复现：sp 后插唯一值→回滚→他事务插同值，修前 `LockConflict`、修后过。
3. **hostile schema 塞脏索引**：旧库无索引段须解出零索引（向后兼容），脏数据则列空/超 32 列/重列/重名/坏 unique tag 全须 `Corruption`。修法：`decodeSchema` 尾段严格校验（`src/sql_exec.zig` 解码段），`parseCreateIndex` 拒重列（`src/sql_parse.zig`），各有单测锁死。

## 验证矩阵

- 解析：`CREATE [UNIQUE] INDEX IF NOT EXISTS/DROP IF EXISTS/EXPLAIN/重列拒绝` 单测；执行：建索引回填违例 abort 零副作用、DML 维护（insert/update/delete 搬键）、前缀 planner 等值命中与回退全扫一致性、`EXPLAIN` 与真实 planner 同源。
- 并发：同值异 PK 双事务快败（`LockConflict`）、savepoint retract 后他人可插、索引 DDL 并发由 schema 字节比对兜底（见 `8b69c1e`）。
- 全量：1526 行增减下 `zig build test` 双链绿、`fmt` 绿；schema 编码新库老读（尾段缺席=零索引）正反向兼容断言。

## 诚实声明

- 只有 UNIQUE，没有普通索引的 planner 红利全餐：非唯一前缀 seek 只是形态就绪，优化器代价模型、范围/多列最左匹配、多索引合并全没做。
- pending 是内存声明：进程崩即失，重启后靠已提交条目重建唯一性；跨进程并发靠 FCW+提交扫，不靠 pending（pending 只防“同进程活事务互盲”）。
- `NULL` 唯一行无条目是 Postgres 语义：要“单 NULL 也唯一”请用 NOT NULL+UNIQUE，本轮不提供开关。
