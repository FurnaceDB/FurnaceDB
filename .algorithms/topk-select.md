# Top-K 选择：只摆 k 个座位的决赛

> 一句话：输入 n 行 + 排序键 + LIMIT k，输出前 k 有序——像决赛只摆 k 把椅子，来了更强的才换座，源码在 `src/sql/sql_exec.zig`（`topKSelect/siftDownIdx/OrderCtx.lessIdx`），落地见 `779f1ce`，向量精确/IVF 两路共用。（行号漂移，以符号名为准）

## 1 生活比喻（故事化开场）

全校 n 人海选前 k 名：笨办法是全排个名再取前 k（O(n log n)）；聪明办法是台上只摆 k 把椅子，先坐满前 k 人并让最弱的坐 C 位（max-heap 根=当前最差），后面每来一人只跟 C 位比——更强则换座重排（sift-down），更弱直接回家。结束把 k 把椅子按强弱排好（升序），其余人保持原队形（确定性尾部）。椅子数 k 越小，省得越多。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 全排序取前 k | `ORDER BY 距离 LIMIT 2` 也付全排序，n 大即崩 | `779f1ce` 有界堆：`LIMIT k ≤ n/4` 时 O(n log k) |
| 堆与排序语义分叉 | tie 顺序两路不一致，精确/IVF 对不上 | `779f1ce` 全排序保留历史路径，堆路径 tie 一致 |
| 无计数器 | 向量加速黑盒，不知堆省了多少 | `779f1ce` IVF 计数器 + `58cf3b0` ANALYZE 行 |

## 3 怎么做（步骤 + 图 + 代价表）

```
建堆：前 k 行建 max-heap（根=最差），O(k)
流式：j=k..n-1，若 rows[j] < heap[0] 则替换根 + sift-down，O((n-k) log k)
收尾：堆内升序 + 尾部保原序（确定），O(k log k + n)
门控：仅 0<k<n 走堆，否则全排序（调用方 gating）
```

| 路径 | 时间 | 空间 |
|---|---|---|
| 全排序 | O(n log n) | O(n) |
| 有界堆 | O(n log k) | O(k) 堆 + O(n) 暂存 |
| k≥n/4 或 k==0/n | 回退全排序（常数不划算） | — |

伪代码：`heap=k席; heapify; for j in k..n: if j<heap[0]: heap[0]=j; siftDown; sort(heap); 稳定拼接`。

## 4 源码实现（以符号名为准）

- `src/sql/sql_exec.zig: topKSelect`：断言 `0<k<n`；`heap` 存下标（非整行搬）；`k/2` 下滤建堆；流式替换；胜者升序 + `taken` 标记 + `tmp` 稳定拼接（`@memcpy` 回填）。
- `src/sql/sql_exec.zig: siftDownIdx`：标准下滤（左 `2i+1` 右 `2i+2`，`lessIdx` 定“谁更差”），`swap` 冒泡至叶。
- `src/sql/sql_exec.zig: OrderCtx.lessIdx`：排序键比较（含距离函数语义：l2 平方省 sqrt、cosine 零范数 loud、inner 取负统一 ASC）。
- 调用方 gating（`2302` 行附近）：`LIMIT k ≤ n/4` 才走堆，否则全排序——小堆才省，大堆不如全排。
- 以符号名为准：搜 `topKSelect`、`siftDownIdx` 即到。

## 5 在本仓库的演进（git show 核实）

- `55a3dbe` 精确 KNN 出生：排序分页即基线（全排序）。
- `779f1ce` 有界堆：`topKSelect` + `sift-down` + IVF 计数器，两边同时优化。
- `58cf3b0` 可观测：`EXPLAIN ANALYZE` 追加实际行数/候选数，堆省没省看得见。
- `506addb` 诚实修正：NULL 桶对齐 + 指标诚实化，堆与全排逐行一致。
- 以 git 为准：`git show 779f1ce --stat` 看堆落点。

## 6 动手玩（3 个实验）

1. 阈值实验：n=1000，k=10 走堆，k=500 走全排，看 `EXPLAIN ANALYZE` 行数一致、耗时差。
2. 一致实验：同查询堆路径 vs 全排路径逐行 diff（含 tie 行），必须一字不差。
3. 向量实验：`furnacedb vecbench` 跑 recall@k 矩阵，堆只加速精确侧，不碰召回（召回是 IVF 的事）。

## 7 自测 3 问（含答案）

<details><summary>1. 为什么堆存下标不存整行？</summary>整行搬 O(行宽)，下标搬 O(8B)。堆内比较走 `lessIdx` 间接取行，swap 只换 8 字节。</details>
<details><summary>2. 为什么 k>n/4 回退全排序？</summary>堆常数在 k 大时不划算（`n log k ≈ n log n` 还多一次拼接），调用方 gating 保“只赚不亏”。</details>
<details><summary>3. 尾部为什么保原序？</summary>确定性：`LIMIT k` 后面的行虽不输出，但 `ANALYZE`/调试可见；保原序让两次运行 diff 稳定。</details>

## 8 误区与扩展（3 误解纠正 + 读什么）

- **误解“堆总比全排快”**：错。k 接近 n 时堆更慢，门控 `k≤n/4` 即防此。
- **误解“堆会打乱 tie 序”**：错。胜者最后统一升序 + 全排序同比较器，tie 语义一致（单测钉死）。
- **误解“Top-K 提升召回”**：错。它只加速精确排序，不碰候选集；召回是 `nprobe/lists` 的事（见 `vector-search.md`）。
- 下一步读什么：结构侧见 `.data-structures/secondary-index.md`（索引剪 n）→ 算法侧见 `.algorithms/vector-search.md`（候选窄化）→ 手记见 `.commit/779f1ce-topk-metrics.md`。
