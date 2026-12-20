# SQL/事务复审补丁：把“检查完再写”合成一把锁

> 提交：`17995da` —— `kv/db.go`（新增原子 `CommitTxn`）、`txn/txn.go`
> （提交改走原子钩子，新增 row fence / read-key 依赖）、
> `sql/sql_exec.go`、`sql/sql_value.go`、新增 `sql/review_fix_test.go` 与
> 并发提交测试。

## 为什么做

第一轮 Go 移植全绿后，独立复审在 SQL/事务层又抓到五个真实边界问题：REAL 的
`-0.0`/`+0.0` 在 SQL 比较里相等，但索引/PK 编码把它们当两个值；索引 seek 返回
零行时根本不执行残余 `WHERE`，类型错误/除零被吞；SQ8 质心回填用训练后的原始
f32，而查询与后续维护用解码后的质心；DROP TABLE / CREATE INDEX / REINDEX 等
读全表的 DDL 没有行栅栏，并发提交会留下孤儿行或漏索引；`txn.Commit` 的冲突
检查与 `db.Apply` 分属多次加锁，并发事务可能同时通过 first-committer-wins。

## 方案是怎么选出来的

1. **只在 seek 侧补 `-0.0` 特判（毙）**——索引条目本身仍按两种零编码，唯一索引
   与 PK 也会把它们当不同行；在 `EncodeOrdered` 统一规范化才能让比较/排序/唯一
   约束/索引查找共用一个语义。
2. **给所有残余谓词写静态类型检查器（弃）**——引擎是动态类型+短表达式，静态
   检查器会复制一套求值规则；采用“seek 零命中时回退顺序扫描”：空集时才多付一次
   扫描，保证残余谓词仍被求值。
3. **DDL 只调用 `NoteRowWrite` 走 schema 冲突（不够）**——并发 INSERT 不改
   catalog，schema 字节不变，DROP TABLE 仍看不到新行；因此加表行前缀栅栏
   （`FenceRows`：提交时扫描 `recentWrites` 中 beginSeq 之后写过该前缀的键），
   同时记录 DDL 的 schema 观测。REINDEX 不改 catalog，另有 DML 读质心的依赖：
   新增 `NoteReadKey`，DML 在事务里读 `CentroidsKey` 时登记，并发 REINDEX 写
   该键即冲突。
4. **在 txn 包加全局提交锁（半采用）**——能串行 txn 提交，但挡不住直接
   `db.Set/Apply` 与 txn 检查交错；最终在 `kv` 增加窄接口
   `CommitTxn(TxnCommitRequest)`，在单次 `db.mu` 持有期内完成写键/读键/范围/
   前缀栅栏/schema 字节检查并调用 `applyLocked`，所有写入路径天然共享同一把锁。

## 关键机制

- **Signed zero**：`EncodeOrdered` 对 REAL 在取 bits 前把 `x == 0` 归成 `+0.0`；
  `normalizeSeekValue` 同样规范化，于是 `WHERE r = 0` / `= -0.0` 生成同一个
  前缀，唯一索引也会把两者视为重复。
- **零命中回退**：`scanTable` 的普通索引分支若解码出 0 行，调用
  `scanTable(schema, nil, nil)` 顺序扫，外层 `WHERE` 对每行照常求值。
- **SQ8 一致**：`trainVectorIndex` 先 `EncodeCentroids` 成镜像，再用
  `DecodeCentroids` 解出的 `effectiveCents` 生成回填 posting；这与
  `loadVectorCentroids` 的查询/维护路径完全一致。
- **原子提交**：`Txn.Commit` 汇总 `WriteKeys`、`ReadKeys`、`FencePrefixes`、
  `Schemas` 交给 `DB.CommitTxn`；冲突返回 `kv.ErrTxnConflict`（映射为
  `txn.ErrWriteConflict`）并计 `WriteConflicts`，成功则在同锁内 `applyLocked`。
- **DDL 栅栏**：`execDrop`/`execCreateIndex`/`execDropIndex`/`trainVectorIndex`
  调用 `fenceTableRows`；`loadVectorCentroids` 在显式事务中登记质心键读依赖。

## 过程中抓到的 bug

- **重复补丁丢修改**：一次脚本重开 `sql_exec.go` 覆盖了前面内存里的
  fence/train/readKey 修改，回归测试立即红；改为单次写入并全量复跑。
- **唯一索引测试反被规范化抓错**：建表时已有 `0.0` 与 `-0.0` 两行，随后建
  UNIQUE 索引按新语义应报重复；测试改为新表验证插入 `-0.0` 触发冲突。
- **`SELECT` 用 `Exec` 测表不存在**：`Exec` 先返回 `ErrIsQuery`；测试改用
  `Query` 断言 `ErrTableNotFound`。

## 验证矩阵

- `gofmt -l .`、`go vet ./...`、`go test ./... -count=1`、`go test -race
  ./... -count=1` 全绿；新增 5 个 SQL 回归测试 + 并发提交原子性测试
  （25 轮双 goroutine 同键提交恰好一个成功）。
- `TestSQ8QuantizedVectorIndexBackfillMatchesDecodedCentroids` 固化了 28 条
  5 维向量、3 lists 的夹具，并先断言该数据集确实能区分原始质心与 SQ8 解码
  质心的分配，再检查每个 posting 与解码质心计算一致、DELETE 精确清理。
- DDL 冲突测试覆盖 DROP TABLE 两种提交顺序、CREATE INDEX 并发插入、
  REINDEX 与事务内向量写入（质心读依赖）。

## 诚实声明

- 回退顺序扫描只在索引 seek 零命中时发生；若 seek 命中若干行，残余谓词只对
  命中行求值（数据库常见行为，但不会报告被索引过滤掉的行上的运行时错误）。
- `FenceRows`/读依赖不随 savepoint 回滚，是保守超集（多报冲突而不漏报），
  与既有行锁/schema 备注策略一致。
