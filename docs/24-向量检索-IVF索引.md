# 24-向量检索-IVF 索引

> 源码：`src/vec/vec_codec.zig`（规范字节+距离），`src/vec/vec_index.zig`
> （IVF 布局+训练+选单），类型 `src/sql/sql_parse.zig: ColType.vector`，
> 值 `src/sql/sql_value.zig: Value.vec`，执行 `src/sql/sql_exec.zig`
> （距离函数/规划器/维护），测试 `src/sql/sql_test.zig`（向量 8 用例）+
> `src/hostile_test.zig`（向量脏水 2 用例）。学习目标：讲清 embedding 怎么存、
> Top-K 怎么查、IVF 为什么只丢召回不丢正确性。

## 开场：图书馆的新部门——以图搜书

> 以前找书靠门牌号（PK）和目录卡（二级索引）：精确，但只认字面相等。
> 现在读者举着一张照片问“有气质相近的吗”——embedding 就是这张照片的数字
> 指纹（1536 个 float），向量检索就是“指纹相近的书摆一起”。
>
> 人话一句话：**向量列存指纹，距离函数量远近，IVF 索引把指纹先分堆、查询
> 只翻最近的几堆——翻少了可能漏（召回），但翻到的排序永远是对的。**

## 类型与字面量（P1）

- DDL：`emb VECTOR(2)`——维度必填，parser 当场卡死 `1..4096`
  （`src/sql/sql_parse.zig: parseColType`）。向量列三不许：当 PK（字节序对
  相似度无意义）、非空 DEFAULT（字面量得到 DDL 时再解析是坑）、进普通有序
  索引（`VectorPlainIndex`，出路是向量索引）。
- 存储：`Value.vec` 存规范字节（dims u16 LE ++ f32 LE，
  `src/vec/vec_codec.zig: encode`）。只收有限 float（NaN/Inf 在 parse 与
  encode 两处都拒——索引的有序性就靠它）。字节级读写：`u8` 缓冲不保对齐，
  reinterpret-cast 会 panic（真崩过，见 `.commit/` 向量手记）。
- 写入：`'[1, 0]'` 文本字面量在 `coerceForStore` 里解析 + 按列维度核对
  （含跨表 `INSERT..SELECT` 的二次核对）；已编码的 vec 重验 dims。
- 目录兼容：schema tag 5 + 内联 dims（老行字节一致）；`Value` tag 5
  （decode 重验布局，脏行变 `Corruption`）。

## 距离函数与精确 KNN（P1）

- `l2_distance(a, b)`（真欧氏，codec 内部用平方值省 sqrt）、
  `cosine_distance`（零范数 loud，不撒谎返回 0）、`inner_product`
  （取负变距离，三者统一 `ORDER BY ASC`）。
- 操作数可以是列，也可以是 `'[..]'` 文本探针（查询里直接内联待查向量）；
  `NULL` 传播；维度 mismatch/脏字节全 loud。
- 精确 Top-K 不需要索引：`ORDER BY l2_distance(emb, '[0,0]') LIMIT 2`
  就是全表求距 + 排序（`Top-K` 堆优化：`LIMIT k ≤ n/4` 时 O(n log k)，
  与全排序逐字节一致，无 tie 时——`src/sql/sql_exec.zig: topKSelect`）。
- 这条精确路径是后继一切近似的正确性基线：`nprobe == lists` 时 IVF 必须
  与它逐行一致（有单测钉死）。

## IVF 索引（P2）：分堆、训练、维护、规划

- 建：`CREATE VECTOR INDEX iv ON docs (emb) LISTS 8 METRIC l2 NPROBE 1
  QUANTIZE sq8;`（三选项全有默认：8/`l2`/min(lists,4)/none；重复/未知全 loud）。
- 键布局（独立 `\x00__vec__/` 前缀，和 SQL 数据/索引互相看不见）：
  `c/<表>/<索引>` 质心像，`p/<表>/<索引>/<list BE>/<pk编码>` 帖子
  （值=完整 rowkey——沿用普通索引“帖子没行即 Corruption”的不变量）。
- 训练：固定种子 k-means++ + Lloyd（≤25 轮），同数据同参数处处同质心；
  空表建索引得确定性伪质心（先灌数据再建索引召回最好；无 REINDEX 之前
  是诚实声明，现在有了——见下）。
- 维护：insert/update/delete/drop 全走同一原子 Sink（帖子键可逐字重算，
  删改同步删建）；`DROP INDEX/TABLE` 连带清向量前缀（否则同名重建复活
  陈旧帖子——有回归单测）；事务内建索引读写回滚原子（Sink + sScan/sGet
  天然 overlay 感知）。
- 运维：`REINDEX INDEX iv`（同参数 свеже训练，原子替换）；
  `QUANTIZE sq8`（质心像 4x，行存储仍 f32，误差半 bin，目录+像自描述
  tag 交叉校验）；`sql_indexes` 视图多 `kind/vmetric/vlists/vnprobe/vquant`
  五列（老查询显式列名不受影响）。
- 规划器（`planVectorUse`）：单表、无 DISTINCT/GROUP BY/HAVING/FOR UPDATE、
  首 ORDER 键 ASC 距离函数（列+常量）、LIMIT 非负、metric 一致——才走
  nprobe 帖子做**候选集**；WHERE/排序/去重/LIMIT 原管线重跑一遍。
  所以近似只丢召回：`EXPLAIN` 显示 `Vector IVF ...`，其余形状回退精确路径
  （结果一致）。`EXPLAIN ANALYZE` 再给实际行数/耗时/候选数。

## 诚实边界（背下来，面试会问）

1. WHERE/DISTINCT 联用保正确不保召回（候选先窄化、后过滤）。
2. 质心 immutable：数据漂移后 `REINDEX`，没有在线增量更新。
3. 行向量无量化（只有质心像 SQ8）：1536 维大表仍是 f32 全量。
4. cosine 表里出现零向量整查询 loud（精确/近似行为一致）。
5. 单列索引；多向量列、HNSW、PQ 都是未来工作。
6. 性能基线（`furnacedb vecbench`，400×8 维，nprobe=4/8）：recall 1.0，
   IVF 只比精确快一丁点——逐行 sGet 是主导开销，posting 预取/批量行解码
   是下一个优化点（profile 说了算，数字先记在这里）。

## 自测

1. 为什么 `l2_distance` 返回真欧氏而 codec 存平方值？（展示诚实 vs 内部性能）
2. 空表建索引再灌数据，查询可能发生什么？拿什么修？（伪质心→召回差→REINDEX）
3. `DROP TABLE` 后同名重建，为什么必须清向量前缀？（陈旧帖子复活）
4. 构造一个 WHERE+IVF 结果正确但召回打折的例子。（候选窄化在过滤前）

手册对照：`.data-structures/vector-index.md`（键布局与训练）、`.algorithms/vector-search.md`（精确 vs 近似的规划器决策）。
