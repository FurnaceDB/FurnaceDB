# 流式 Top-K + IVF 计数器：先量后优

> 对应分支 `feat/vector` 提交 `779f1ce`。一句话：排序从 O(n log n) 降到
> O(n log k)（KNN 形状），外加 profiling 用的两个计数器。

## 1. 为什么做

vecbench 实测（后一提交）：nprobe=4/8 时 IVF 只比精确快一丁点——候选集要
全排序。`ORDER BY dist LIMIT k` 是 KNN 的唯一形状，堆选是标准解法；
同时 IVF 开销一直没数可看（扫了多少候选？），先加计数器。

## 2. 方案是怎么选出来的

- **堆 vs 快选 vs 不动**：快选 + 全排候选同样 O(n)，省得少；堆 O(n log k)，
  k 越小赢越多。备选“不动”（全排序正确性零风险）被数据否决：bench 摆着。
- **tie 怎么办**：任何子排序都复现不了 pdqsort 的 tie 序（它本身 unspecified）。
  采用输入位置决胜（确定性，且可解释），gate 限 `k ≤ n/4`（否则堆更贵），
  无 tie 数据逐字节一致（单测钉死：heap-LIMIT-5 vs 全排-LIMIT-40 前 5 行，
  另加 OFFSET 窗口）。
- **比较器漂移防范**：抽 `OrderCtx`（全排与堆选共用 `compareValues`），
  两条路不可能各说各话。

## 3. 关键机制

`src/sql/sql_exec.zig: OrderCtx/lessIdx/topKSelect/siftDownIdx`；
LIMIT 窗口计算上提复用（与切片器逐行核对过公式一致，负值/超界全回退全排）；
`Metrics.vec_index_scans/vec_candidates` + `DB.noteVectorScan`（IVF 分支唯一
调用点，DDL 回填不计数）。

## 4. 过程中抓到的 bug

无（设计时把 tie  caveat 想在前面，测试一次过）。唯一插曲：`var cents`→
`const` 的 lint（顺手）。

## 5. 验证矩阵

- `check` / `test`（含新 Top-K 等价单测）/ `fmt` 全过。

## 6. 诚实声明

- tie 序与全排路径**不一致**（都是 unspecified，但不一样）——注释写明，
  有序输出测试一律避 tie（本库已有惯例）。
- 计数器是进程内存态：跨 handle 不可见（vecbench 测试里亲手踩过，
  改断言为 EXPLAIN + 行数）。
