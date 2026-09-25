# 向量脏水 + 种子矩阵横扫

> 对应分支 `feat/vector` 提交 `46b5dbf`（battery）与种子矩阵 1..6（无提交，
> 属验证动作）。一句话：向量栈的“坏输入必 loud”补齐，随机性来源全扫一遍。

## 为什么做

P0 审计定的规矩：每个新解析面都要进 `hostile_test.zig`。向量新增了四个
解析面（规范字节、文本探针、距离对、质心像）+ 一整类 SQL 语句，
之前只有“好心”单测，没有脏水。

## 方案是怎么选出来的

- 沿用 `Mut` xorshift 流 + `mutSeed`（FURNACE_SEED 可扫）：字节级 400 轮
  （合法当且仅当长度吻合，否则必 Corruption，且 `at()` 全量可读）、
  文本级（合法或 BadVector 二选一）、距离对 200 轮（错误子集封闭）、
  质心像 100 轮、拼接式向量 SQL 400 轮（query/exec 双路径消费）。
- metamorphic 是 KV 字节级一致性——向量行对它就是 opaque bytes，覆盖天然
  适用；P0-3 的实质动作是把 CI 的种子矩阵 1..6 在新代码上重跑一遍。

## 关键机制

生活上像给新开四扇门泼脏水：规范字节、文本探针、距离对、质心像各一扇，另加拼接出的向量 SQL。脏水专灌墨汁塞石子，门要么放行自家人，要么大声喊坏，绝不闷倒或放错人；墨汁由同一搅拌机现打，出事可重放。

代码上：`src/hostile_test.zig:Mut` 产确定性随机流，字节四百轮喂 `src/vec/vec_codec.zig:decode` 与 `src/vec/vec_codec.zig:parseText`，合法当且仅当长度吻合；距离对两百轮喂 `src/vec/vec_codec.zig:Metric` 只许文档内错误；质心像一百轮喂 `src/vec/vec_index.zig:decodeCentroids`；拼接 SQL 四百轮走查询与执行双路径，种子拌入全程无泄漏。

## 过程中抓到的 bug

- `s.exec(...) catch {}` 编不过（u64 vs void）：`_ = ... catch {}`。
  小事，但说明 battery 代码也是被编译器全检的。

## 验证矩阵

- `test` 全过；`FURNACE_SEED=9` 抽查；种子矩阵 1..6 全绿（六轮）。

## 诚实声明

- 脏水证“坏输入不崩”，不证“好输入逻辑对”——后者是召回/一致单测的事，
  两类测试互补，不互相替代。
