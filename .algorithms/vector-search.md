# 向量检索：精确打底、近似加速（IVF 规划）

> 一句话：输入“表 + 距离 ORDER BY + LIMIT”，输出 Top-K 行——精确路径全表求距（正确性基线），IVF 路径只扫 `nprobe` 堆做候选（丢召回不丢正确）；源码在 `src/sql/sql_exec.zig`（`planVectorUse/topKSelect`）+ `src/vec/`，落地见 `55a3dbe`（精确）与 `9b26bae`（近似）。

## 1 生活比喻（故事化开场）

读者要“气质最像这张照片的 2 本书”。笨办法：把全馆照片挨张比一遍、排个名——这就是精确 KNN，又准又慢。聪明办法：照片早按气质分了堆，先看读者像哪个堆的代表，只翻最近的 1–2 个堆——这就是 IVF，又快、偶尔漏一本。馆里的规矩是：**聪明办法翻到的书，名次必须和笨办法一字不差**；翻不到的，认（召回打折）。规划器就是那个决定“这次用笨办法还是聪明办法”的值班员。

## 2 为什么需要它（不做会怎样，对应 commit）

没有精确基线，近似的正确性无从谈起（`55a3dbe` 先立：排序分页即精确）；没有规划器门控，IVF 会在 `DISTINCT/GROUP BY/FOR UPDATE` 等形状下给出看似正确实则语义变了的答案（`9b26bae` 立门：形状不对就回退精确路径）。不做会怎样：要么永远全表扫（慢），要么近似乱用（错）。

## 3 怎么做（步骤 + 图 + 代价表）

精确路径三步：全表求距 → 全排序（或 `LIMIT k ≤ n/4` 时有界堆 O(n log k)，`topKSelect`）→ 取前 k。

IVF 路径五步：

```
1. 门控 planVectorUse：单表、无 DISTINCT/GROUP BY/HAVING/FOR UPDATE、
   首 ORDER 键为 ASC 距离函数（列+常量）、有 LIMIT、metric 一致
2. 选堆 nearestLists：探针向量比质心，取最近 nprobe 个 list
3. 前缀扫帖子：nprobe 个 postingPrefix 扫出 rowkey 候选集
4. 回表取行：rowkey → 行（沿用普通索引回表）
5. 原管线重跑：WHERE/排序/去重/LIMIT 再走一遍 → 最终 Top-K
```

| 路径 | 代价 | 正确性 |
|---|---|---|
| 精确 | O(n×dims + n log n)，堆优化 O(n log k) | 全对（基线） |
| IVF | O(lists×dims + 候选×dims) | 排序对、可能漏（召回<1） |
| 门控失败 | 回退精确 | 全对 |

伪代码：`if planVectorUse(...) |vu| → 候选=scan(nprobe帖子); rows=回表(候选); return 管线(rows) else → 精确全表`。

## 4 源码实现（以符号名为准）

- `src/sql/sql_exec.zig: planVectorUse`：门控（注释写明“只选候选，WHERE/排序/LIMIT 后跑，所以只丢召回”）；`Vector IVF … (metric, nprobe/lists)` 行进 `EXPLAIN`；`EXPLAIN ANALYZE` 追加实际行数/耗时/候选数（`58cf3b0`）。
- `src/sql/sql_exec.zig: topKSelect`：有界 max-heap（`779f1ce`），`sift-down` 保持堆顶为“排最后者”；全排序保留历史路径（tie 语义一致）。
- `src/vec/vec_index.zig: nearestLists/assign/train`：探针选堆与种子训练；`sql_parse.zig` 负责 `LISTS/METRIC/NPROBE` 解析与默认（8/`l2`/min(lists,4)）。
- 距离：`vec_codec.Metric.distance`（l2 真欧氏返回、内部平方省 sqrt；cosine 零范数 loud；inner 取负统一 ASC）。

## 5 在本仓库的演进（git show 核实）

- `d3e9d10` 距离叶子先行：无统一字节就没有“求距”可言。
- `55a3dbe` 精确 KNN：类型 + 函数 + 排序分页，三件套即基线。
- `9b26bae` IVF 贯通：训练/维护/规划 + `nprobe==lists` 逐行一致单测。
- `779f1ce` 精确侧不摆烂：有界堆 + IVF 计数器，两边同时优化。
- `9633121` 基线可跑：`vecbench` 固定种子 recall@k/延迟矩阵，防“自以为快”。
- `53bc324` 运维：`REINDEX` + SQ8；`58cf3b0` 可观测：ANALYZE 行。
- `46b5dbf` 脏水：向量字节/文本/metric/镜像/SQL 五路 hostile，只能 loud 不崩。

## 6 动手玩（3 个实验）

1. 对比实验：同一查询先 `DROP INDEX` 看精确计划，再建索引看 `Vector IVF` 计划，两次结果逐行 diff（`nprobe==lists` 时必须一致）。
2. 召回实验：`furnacedb vecbench` 跑默认矩阵，记 recall 与延迟 Regressions 基线。
3. 脏水实验：`zig test src/hostile_test.zig` 看向量 2 用例（坏字节/坏维度 loud 不 panic）。

## 7 自测 3 问（含答案）

<details><summary>1. 为什么规划器形状不对时回退精确，而不是报错？</summary>保正确优先：回退结果永远对，只是慢；报错会把本可服务的查询拒之门外。`EXPLAIN` 无 `Vector IVF` 行即走了精确。</details>
<details><summary>2. WHERE+IVF 联用，结果正确但召回打折，为什么？</summary>候选窄化发生在过滤前：先按向量取 nprobe 堆，再用 WHERE 筛——符合 WHERE 的行若在堆外就漏了，但留下的一定对。</details>
<details><summary>3. `nprobe==lists` 的一致单测钉的是什么？</summary>钉“近似实现没把管线跑错”：全堆候选 = 全表，之后管线必须与精确逐字节一致；不一致说明回表/重跑逻辑有 bug，不是召回问题。</details>

## 8 误区与扩展（3 误解纠正 + 读什么）

- **误解“nprobe 越大越准所以越大越好”**：召回单调不减没错，但代价线性涨；`vecbench` profile 说了算，posting 预取/批量解码才是下一个优化点（`docs/24` 第 6 条边界）。
- **误解“cosine 零向量返回 0 距离就行”**：不行。本库选择 loud——撒谎的 0 会污染排序，精确/近似行为必须一致。
- **误解“有索引查询一定走索引”**：门控任一条件不满足（`DESC`、无 `LIMIT`、metric 不一致、`DISTINCT`/`GROUP BY`/`FOR UPDATE`）都回退精确，结果一致只是计划不同。
- 下一步读什么：结构侧见 `.data-structures/vector-index.md`（键布局与训练）；故事版见 `docs/24`；手记见 `.commit/55a3dbe-vec-type-knn.md`、`.commit/9b26bae-vector-ivf.md`。
