# IVF 向量索引端到端：训练、维护、规划器

> 对应分支 `feat/vector` 提交 `9b26bae`（P2）。向量栈三部曲之三，
> 也是最大的一块：索引真正干活。

## 1. 为什么做

P1 的精确 KNN 全表扫描，大表不可用。P2 加 IVF：训练质心、事务化维护帖子、
KNN 形查询只扫 nprobe 个 list。设计钉子只有一颗——**索引只做候选集窄化**，
WHERE/ORDER BY/DISTINCT/LIMIT 全走原管线：近似只丢召回，不丢正确性；
`nprobe == lists` 时与精确路径逐行一致（单测钉死）。

## 2. 方案是怎么选出来的

- **IVF vs HNSW**：图要随机读写 + 原地更新，气质不合 LSM；posting list 就是
  前缀扫描，和 `scanTable` 的 seek 同构。
- **算子 vs 函数**：新算子 `<->` 要动 lexer 优先级；标量函数 + 现有
  ORDER BY/LIMIT，parser 零改动。
- **空表建索引**：禁建最省事，但 create-then-fill 最常见。确定性伪质心 +
  文档写明 bulk-load 优先 + 无 REINDEX（诚实）。
- **质心放哪**：独立 `\x00__vec__/` 前缀（目录/帖子分离），不与 SQL 数据/
  索引扫描共享前缀——互相看不见，删表重建不串味。
- **质心 immutable**：删/改可逐字重算同一 key；换来的是无 REINDEX（声明在先）。

## 3. 关键机制

- 键：`c/<tbl>/<idx>` 质心像；`p/<tbl>/<idx>/<list BE>/<pkenc>` 帖子（值=完整
  rowkey，沿用“帖子没行即 Corruption”）。
- 训练：SplitMix64 固定种子 k-means++ + Lloyd（≤25 轮）；cosine 零范数在
  训练/分配/选单内部按 +inf 路由（SQL 函数值保持 loud，两层各取所需）。
- 规划器（`planVectorUse`）：单表、无 DISTINCT/GROUP BY/HAVING/FOR UPDATE、
  首 ORDER 键 ASC 距离函数（列+常量）、LIMIT 非负、metric 一致，才窄化；
  其余回退精确路径（结果一致）。EXPLAIN 走同一 planner，所见即所得。
- DDL/DML 全原子：同一 Sink；DROP INDEX/TABLE 连带清向量前缀（否则同名重建
  复活陈旧帖子——预判并写了回归单测）；目录尾段式 catalog（老行字节一致、
  老二进制走严格尾检查）。

## 4. 过程中抓到的 bug

1. **悬垂切片**：训练收集借了迭代末释放的 row 字节——用 CLI `dump` 看到落盘
   字节正确才锁定是内存问题。修 owned 收集。
2. **planner 泄漏**：limit 门控写在 def 循环内、probe 分配之后，无 LIMIT 查询
   次次漏。修：门控提到入口。
3. **root 重复 import、自摆乌龙与测试笔误**：check/单测全拦下（详见 P0/P1 手记，
   不赘）。
4. **cosine 零质心**：含 `[0,0]` 的表建 cosine 索引会整查询 ZeroNorm——内部路由
   改 +inf，SQL 函数保持 loud，精确/近似行为一致。

## 5. 验证矩阵

- `zig build check` / `test`（288）/ `FURNACE_SEED=1/2/3` / `fmt` / CLI 全链路。
- 不变量：nprobe=lists ⟺ 精确一致（随机数据）；召回（分离簇 nprobe=1 全中，
  确定性）；维护（增删改 + NULL 迁移 + 事务提交回滚 + FOR UPDATE 回退）；
  DROP 语义（索引/表重建无陈旧帖子）；目录 hostile（截断/坏 tag）。

## 6. 诚实声明

- **没做的**：REINDEX、量化、HNSW、多向量列、`sql_indexes` 展示向量参数、
  `docs/` 文档（随轮扫补）。
- **caveat**：WHERE/DISTINCT 联用保正确不保召回；cosine 表零向量整查询 loud；
  posting 值存完整 rowkey（空间换一致性）；尚无 bench 数据。
