# vecbench：确定性 recall 矩阵（第 13 动词）

> 对应分支 `feat/vector` 提交 `9633121`。一句话：`lists/nprobe` 再怎么调，
> 没有数字全是玄学——这个动词就是数字的来源。

## 为什么做

P1 路线图点的名：recall@k/latency/体积的交叉点未知，REINDEX/量化/HNSW 的
取舍没法做。固定种子（跨机器跨提交可比）+ CSV（直接贴表格/画图）。

## 方案是怎么选出来的

- 簇状合成数据（8 轴心，uniform 抖动）→ 精确基线（存 id 集）→ 建索引 →
  重查算 recall；同 probe 字面量两轮复用（解析误差被抵消）。
- **防自欺**：`vec_index_scans < queries` 直接报错（planner 没加速时
  recall 恒 1，报出来才是真 1）。
- 2000 行默认，测试用 120 行走同一 harness。

## 关键机制

生活上像给调参发体检表：先在八个轴心周围撒簇状合成数据当固定考题，裸考一遍记下标准答案存成 id 集，再建好索引开卷重考，用重合率算召回、用秒表算单题耗时，最后打印一张可直接贴表的成绩单；还立一条防自欺校规——若规划器根本没加速就直接判卷无效，免得拿精确对精确谎称满分。

代码上全在新动词里：`src/main.zig:vecbench` 承接命令行与全流程，固定种子保证跨机器跨提交可比，同批探针字面量复用以抵消解析误差；两轮查询分别走精确与索引路径并记时，`src/kv/db.zig:getMetrics` 的扫描与候选计数做分母，`src/sql/sql_exec.zig:execExplain` 的向量计划行做复核，扫描数不足查询数即报索引未被使用，输出只有一行表头加一行数字。

## 过程中抓到的 bug

- Metrics 跨 handle 不可见（见 Top-K 手记）——断言改 EXPLAIN + 行数。
- `var t0` lint 两处。

## 验证矩阵

- `test` / `fmt` 全过；CLI 实测 400×8 维：recall 1.0，
  exact 118ms/q vs IVF 106ms/q——nprobe=4/8 只快一丁点，
  主导开销是逐行 sGet + 行解码（下一个优化点已定位，profile 说了算）。

## 诚实声明

- 合成簇数据偏向 IVF（真实 embedding 更弥散）；测相对变化可信，
  测绝对 recall 请灌真实数据。
