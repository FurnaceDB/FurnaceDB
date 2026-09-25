# 向量索引：给指纹分堆的图书馆新部门

> 一句话：它是存 embedding 指纹、按堆做近似查找的 IVF 索引，像图书馆里“以图搜书”的新部门——照片（向量）先按气质分堆，查询只翻最近的几堆；源码在 `src/vec/vec_codec.zig`（规范字节+距离）与 `src/vec/vec_index.zig`（布局+训练+选堆），最早见 `d3e9d10`，索引端到端见 `9b26bae`。（行号漂移，以符号名为准）

## 1 生活比喻

以前找书靠门牌号（主键）和目录卡（二级索引）：精确，但只认字面相等。现在读者举着一张照片问“有气质相近的吗”——embedding 就是这张照片的数字指纹（比如 1536 个 float）。新部门的做法是：先把全馆照片按气质分进 `LISTS` 个堆（训练），每堆立一个代表（质心）；读者来问时，先看他的照片像哪个代表，只翻最近的 `NPROBE` 个堆。人话一句话：**翻少了可能漏（召回），但翻到的排序永远是对的**——近似只丢召回，不丢正确性。

## 2 为什么需要它

精确 KNN 是全表求距 + 排序，数据量一大查询就 linear 爬走。不做会怎样：每个 `ORDER BY l2_distance LIMIT k` 都扫全表，向量列只能当摆设。对应 commit：`d3e9d10` 先立规范字节与距离叶子（没有统一字节就没有索引可建），`55a3dbe` 给类型与精确基线，`9b26bae` 才端到端建成 IVF——顺序不能反。

## 3 长什么样

| 部位 | 布局 | 说明 |
|---|---|---|
| 规范字节 | `dims u16 LE ++ dims×f32 LE` | `encode` 只收有限 float（NaN/Inf 拒收），`max_dims=4096` |
| 解码视图 | `Decoded{dims, payload}` | 字节级 `at` 读数，不做对齐假设（reinterpret 会 panic，真崩过） |
| 质心像 | `c/<表>/<索引>` | `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`，自描述 tag |
| 帖子键 | `p/<表>/<索引>/<list BE u32>/<pk编码>` | 值=完整 rowkey，沿用“帖子没行即 Corruption”不变量 |
| 隔离前缀 | `\x00__vec__/`（`vec_pfx`） | 与 SQL 数据/索引键空间互相看不见 |

ASCII 示意：

```
查询向量 ──► 比质心（assign）──► 最近 nprobe 堆 ──► 前缀扫帖子 ──► rowkey 回表
                堆内全扫              候选集（窄）        原管线重跑（排序/过滤/LIMIT）
```

复杂度：训练 O(轮×n×lists×dims)；查询 O(lists×dims + 候选×dims)，候选远小于全表。

## 4 源码实现

- `src/vec/vec_codec.zig: encode/decode/parseText`：规范字节的编解码 + `'[1, 0]'` 文本解析；`l2sq/cosine/negInner` 三距离（l2 存平方值省 sqrt，cosine 零范数 loud）；`Metric{parse/name/distance}` 统一入口；`Quant/sq8Encode/sq8Decode` 给质心像 4x 量化。
- `src/vec/vec_index.zig: centroidsKey/postingFamily/postingPrefix/postingKey`：四层键构造，全 owned（调用方拥有）；`encodeCentroids/decodeCentroids` 编解码质心像，与目录定义交叉校验（分歧即 `Corruption`）；`assign/nearestLists/train` 选堆与训练；`train_seed` 固定（SplitMix64，`"VECTORAV"`），`max_lists=4096` 封顶。
- SQL 侧：`ColType.vector`（`sql_parse.zig`，维度必填 `1..4096`）、`Value.vec`（`sql_value.zig`，tag 5）、建/维护/规划器在 `sql_exec.zig`（`VectorDef/planVectorUse`）。

## 5 在本仓库的演进

- `d3e9d10` codec 叶子：规范字节 + 三距离 + 严格校验，向量栈地基。
- `55a3dbe` 类型与精确 KNN：`VECTOR(n)` 入库 + 距离函数 + 排序分页即基线。
- `9b26bae` IVF 端到端：训练/维护/规划器一次贯通，`nprobe==lists` 与精确逐行一致（单测钉死）。
- `53bc324` 运维补齐：`REINDEX` + SQ8 质心量化（行仍 f32，只有像量化）。
- `58cf3b0` 可观测：`EXPLAIN ANALYZE` 给实际行数/耗时/候选数，向量行按指标追加。
- `779f1ce` 精确侧加速：`topKSelect` 有界堆（`LIMIT k ≤ n/4` 时 O(n log k)）+ IVF 计数器。
- `da814e8` 追文档：`docs/24` 向量章 + `sql_indexes` 五列，路径同步 60 文件。

## 6 动手玩

1. 建表灌数再建索引，看 `EXPLAIN` 出现 `Vector IVF`：
   `CREATE TABLE docs(id INTEGER PRIMARY KEY, emb VECTOR(2));` → `INSERT` 两行 → `CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC l2 NPROBE 1;` → `EXPLAIN SELECT ... ORDER BY l2_distance LIMIT 2;`
2. 跑向量单测：`zig test src/sql/sql_test.zig`（向量 8 用例）+ `zig test src/hostile_test.zig`（向量脏水）。
3. 跑召回基线：`furnacedb vecbench`（固定种子 recall@k/延迟矩阵，看 IVF 相对精确的加速与召回）。

## 7 自测3问

<details><summary>1. 质心像为什么要自描述 quant tag？</summary>读像的人不能猜精度：tag 与目录定义交叉校验，分歧即 Corruption loud，而不是静默读错——“宁可大声报错，绝不吐脏数据”。</details>
<details><summary>2. 空表建索引再灌数据会怎样？拿什么修？</summary>训练时没见过数据，得确定性伪质心，召回差。修法：先灌数据再建索引；已建的用 `REINDEX INDEX iv` 同参数重训、原子替换。</details>
<details><summary>3. `DROP TABLE` 后同名重建为什么必须清向量前缀？</summary>否则陈旧帖子复活——新表读到旧表的堆，有回归单测钉死连带清理。</details>

## 8 误区与扩展

- **误解“IVF 结果可能排错序”**：错。IVF 只选候选集，WHERE/排序/去重/LIMIT 原管线重跑一遍——候选窄化在过滤前，所以只丢召回（见 `sql_exec.zig: planVectorUse` 注释）。
- **误解“SQ8 把行也压了”**：错。只有质心像量化 4x，行向量仍 f32 全量；1536 维大表仍是 f32。
- **误解“质心会自己跟上数据”**：错。质心 immutable，数据漂移后手动 `REINDEX`，无在线增量更新。
- 下一步读什么：算法侧见 `.algorithms/vector-search.md`（精确 vs 近似的规划器决策）；故事版见 `docs/24-向量检索-IVF索引.md`（六条边界背下来）；手记见 `.commit/9b26bae-vector-ivf.md`。
