# vecbench：确定性 recall 矩阵（第 13 动词）

> 对应分支 `feat/vector` 提交 `9633121`。一句话：`lists/nprobe` 再怎么调，
> 没有数字全是玄学——这个动词就是数字的来源。

## 1. 为什么做

P1 路线图点的名：recall@k/latency/体积的交叉点未知，REINDEX/量化/HNSW 的
取舍没法做。固定种子（跨机器跨提交可比）+ CSV（直接贴表格/画图）。

## 2. 方案要点

- 簇状合成数据（8 轴心，uniform 抖动）→ 精确基线（存 id 集）→ 建索引 →
  重查算 recall；同 probe 字面量两轮复用（解析误差被抵消）。
- **防自欺**：`vec_index_scans < queries` 直接报错（planner 没加速时
  recall 恒 1，报出来才是真 1）。
- 2000 行默认，测试用 120 行走同一 harness。

## 3. 过程中抓到的 bug

- Metrics 跨 handle 不可见（见 Top-K 手记）——断言改 EXPLAIN + 行数。
- `var t0` lint 两处。

## 4. 验证矩阵与基线数字

- `test` / `fmt` 全过；CLI 实测 400×8 维：recall 1.0，
  exact 118ms/q vs IVF 106ms/q——nprobe=4/8 只快一丁点，
  主导开销是逐行 sGet + 行解码（下一个优化点已定位，profile 说了算）。

## 5. 诚实声明

- 合成簇数据偏向 IVF（真实 embedding 更弥散）；测相对变化可信，
  测绝对 recall 请灌真实数据。
