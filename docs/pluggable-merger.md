# 可插拔 Merger：设计与编码手记

> 对应改动：`src/kv/merger.zig`（`Merger` vtable＋默认/分号实现）、
> `src/kv/options.zig`（`merger_name`＋`merger()`）、`src/kv/iterator.zig`
> （`IterOptions.merger`＋两处内联装配消除）、`src/kv/db.zig`
> （`foldLevelChain` 与三处 `newIter*` 走配置）、`src/kv/util.zig`
> （`assembleMergeChain` 收敛为默认实现的薄包装）。
> 验证：159/159（新增 merger 单测×2、options 选择、DB 端到端）。

## 设计者视角：装配点是“读时函数”，不是“写时数据”

此前 merge 语义以逗号拼接写死在 5 处：`db` 的跨层折叠两处、
`memtable`/`sstable` 各一处、`iterator` 两处内联。改其中一处、漏一处，
就是一次读放大事故——flush 前后读到不一样的值。

关键洞察来自 Pebble 本身：**compaction 从不装配**，它只保留操作数原样；
装配永远发生在读路径。于是接口可以收敛成一个纯函数：

```zig
assemble(gpa, base: ?[]const u8, merges_newest_first: []const []const u8) !?[]u8
```

`base` 为空表示纯 merge 链（返回 null 即“丢弃”，调用方当不存在处理）；
`merges` 按收集顺序（新→旧）传入，实现方自行决定正序还是逆序消费。
确定性是唯一的硬性契约——所有副本跑同一份输入，必须得到同一份输出，
否则节点间状态分叉。

另外两个刻意的设计取舍：

1. **`IterOptions` 里带 merger，而不是每个 `init` 加参。** 六个调用点零
   签名 churn，向后兼容；`db.newIter*` 进门就覆盖为配置值并写进文档，
   调用方自带的只在 `batch.iter` 这类无 DB 场景生效。
2. **metamorphic 的模型保持独立实现**，不调用共享函数。模型存在的意义
   是做“第二实现”交叉验证——和被测系统共享代码等于自己给自己判卷。
   代价是改语义要改两处，测试会逼你记得。

## 编码者视角：三处值得看的手法

**1. 收敛而不是扩散。** `util.assembleMergeChain` 没有删——它是 4 处旧
调用点的公共分母。把它变成默认实现的薄包装，旧调用点行为不变、
新代码走 `opts.merger()`，默认语义有且仅有一份实现（`appendComma`）。
`memtable.get`/`sstable.get` 这类单表便捷函数保留原签名，文档注明
“默认 merger；生产读走 `getChain`＋配置”，和 Pebble 区分
InternalIterator/MergingIterator 的思路一致。

**2. iterator 里删掉 `resolved` 双轨。** 原来的 set-case 分借用/自有两条
路（`resolved` 变量＋事后 `dupe`），是为了省一次拷贝。现在统一经
merger 拿到自有缓冲直接 append，分支少一半；merger 万一返回 null（自定义
算子允许丢弃）就回落为普通拷贝，保证全函数（total）。

**3. `semicolon_merger` 的写法。** 故意不手写第二遍拼接逻辑，而是复用
`appendComma` 再改分隔符——示例算子的价值在于演示“如何组合已有语义”，
而不是再秀一遍 `memcpy` 循环。测试断言 `b;m1;m2` 与默认的 `b,m1,m2`
可观测不同，DB 端到端用例覆盖 memtable 读 → flush → compact → 迭代器
全链路，证明操作数确实以原文持久化、装配确实全在读时。
