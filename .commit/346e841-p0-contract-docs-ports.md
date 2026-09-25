# P0 正确性三件套：契约、文档、死常量

> 提交：`346e841` ——`src/{skiplist,rbtree,memtable,batch}.zig`（`get`/`isShadowed`
> 改返回错误）、`docs/{04,07}`（BlockCache 纠偏）、`src/raft_net.zig`
> （端口派生）。
> 对应需求：P0 评审意见 1/2/3，一次收完。

## 为什么做

三件都是“现在不疼、以后要命”的类型：静默错答案（OOM 报查无此 key）、
撒谎文档（BlockCache 装的根本不是表数据）、死常量（`test_port_base`
定义了没人用）。评审时列出来了，就没有“下次再说”的道理。

## 方案是怎么选出来的

1. **OOM 吞掉 vs 错误上浮（选上浮）**：`userSeekKey` 的堆回退在两边都是
   `catch return 空`——>1016 字节 key 且恰好 OOM 时，`get` 回答“没有这个
   key”。修法是把 `get`/`isShadowed` 全改成 error union，两边一起改
   （只改一边就是制造分叉，union 契约的名声还要不要了）。代价是调用方
   加 `try`（memtable 两处 + 单测若干），编译器逐个点名，漏不掉。
2. **BlockCache 是改名还是改文档（选改文档）**：改名牵一发（Metrics 字段、
   选项、测试），而它实际只装 blob 镜像这件事本身没错——错的是两处中文
   注释。改两行字，不动一行码。
3. **`test_port_base` 用还是删（选用）**：字面量端口散在三个测试里，
   改成 `test_port_base + 偏移`，端口分配方案终于有名有姓。

## 关键机制

生活上像修三件小毛病：门锁没电时不该谎称“屋里没人”，该大声喊“锁坏了”（超长 key 恰遇内存不足即属此列）；说明书把客厅写成卧室，改两行字比砸墙改名便宜；三把钥匙原来各刻各的号，现在统一按基址加偏移编号，一眼看出是哪套房。都不动大梁，只把谎话换成实话。

代码上分三线：`src/skiplist.zig:get` 与 `src/rbtree.zig:get` 连同 `src/skiplist.zig:userSeekKey` 一并改为可错，长键堆回退由静默空结果改为向上传错，`src/memtable.zig:isShadowed` 与两后端 `isShadowed` 同步改签名，调用方逐处补 `try`；文档侧两处中文注释把块缓存纠偏为只装 blob 镜像；`src/raft/raft_net.zig:test_port_base` 由死常量变为三处测试的端口基址，分配方案有名有姓。

## 过程中抓到的 bug

本提交无运行时 bug，记流程观察如下：

- `get` 的 error 化只动了 memtable 两后端；`sstable` 的 `getChain` 早就是
  error union（解码本就会坏），`TableReader.get` 同理——三层语义对齐了，
  不是新开的口子。
- 本来想顺手把 `entry_count`（MemTable 级计数，replace 时也涨）和
  `list.len` 的口径统一了：查了调用方，`entry_count` 只用于展示/近似，
  无正确性影响——不碰，避免无收益 churn。

## 验证矩阵

- 双链 `fmt` + `build test` 全绿；0.16 裸跑 246 pass（×2 轮）+ chaos 种子 13
  + ReleaseSafe 全绿；调用方是编译器一个一个揪出来的（`try` 漏加即编译失败）。
- 行为变化只有一处：>1016 字节 key 且 OOM 时，以前静默 null，现在 loud
  error——触发条件本身需要内存先耗尽，正常路径零影响。

## 诚实声明

- 没做 OOM 注入测试（`checkAllAllocationFailures` 那套）：改的是错误签名，
  不是分配逻辑；真要钉死得给 `userSeekKey` 堆路径做 failpoint，单独立项。
- `isShadowed` 的 bool 语义没变（DEL 遮蔽即 true），变得只是 OOM 时的
  诚实度。
