# 向量 codec 与距离叶子：规范字节、严格校验

> 对应分支 `feat/vector` 提交 `d3e9d10`（P0）。向量栈三部曲之一定位：
> P0 只做纯叶子，不碰 SQL。

## 为什么做

向量检索的第一步是“一个 float 数组到底怎么存、怎么比”。先把这层做成
std-only 叶子（`src/vec/vec_codec.zig`），上层（SQL 类型、IVF 索引）只消费
规范字节，不再各自解读 float，从根上杜绝“两处解析不一致”类 bug。

## 方案是怎么选出来的

- 布局：dims u16 LE ++ f32 LE；dims 上限 4096（单向量 ≤16KiB，封死异常分配）。
- 只存有限 float（NaN/Inf 在 parse 与 encode 两处都拒——索引有序性依赖它）。
- 距离：l2 平方（单调等价、省 sqrt，内部用）、cosine（零范数 loud）、
  负内积（ORDER BY ASC 统一口径）+ Metric 注册表（沿用 merger 的 resolve 哲学）。
- 文本探针 `'[1, 2.5]'` 严格解析（括号、逗号、有限性、尾赘全检），dims 可选预检。

## 关键机制

生活上像先统一度量衡：各家浮点数组进库先压成同一把尺——前两格写维度、后接定长刻度；坏尺当场折断喊废；量远近备三把尺，平方欧氏省开方、余弦遇零喊错、负内积翻面统一排序，文本写法逐项过检。

代码上全是无依赖叶子：`src/vec/vec_codec.zig:encode` 与 `src/vec/vec_codec.zig:decode` 定死布局并全量校验，`src/vec/vec_codec.zig:checkDims` 封死上限，`src/vec/vec_codec.zig:parseText` 做严格探针，`src/vec/vec_codec.zig:Decoded` 以字节级读数杜绝对齐假设，`src/vec/vec_codec.zig:l2sq`、`src/vec/vec_codec.zig:cosine` 承接距离与注册表。

## 过程中抓到的 bug

- **对齐 panic**：`gpa.alloc(u8)` 只保 1 字节对齐，`out[2..]` 转 `[]f32` 让 4 个
  单测全崩。修：布局不变、读写全改字节级（`writeInt`+`bitCast`/`readInt`）；
  之前写的“未对齐即 Corruption”分支一并删除（合法缓冲本就可能未对齐，
  那个分支本身就是错的）。
- **测试笔误**：`[3,0]` vs `[0,0]` 期望写成 25（正确是 9）——引擎对的，人错的。

## 验证矩阵

- fuzz 式垃圾输入 200 轮：只出 Corruption、不 panic；往返、已知值、
  metric 解析单测全过（后并入全量 288）。

## 诚实声明

- l2 存的是平方值；SQL 展示层转真欧氏（P1 轮决定，见 `55a3dbe` 对应手记）。
- 本提交零 SQL 改动，blast radius 为零。
