# ring 第三轮：分页搬家、hint 暂存归还、按前缀 quorum

> 提交：`db978fd` —— 4 文件（`kv.zig` +`scanPage` 缝、`ring.zig` 分页/策略/
> 折叠、`hints.zig` 新文件、`root.zig` 导出）。对应需求：上一轮手记列的
> “下一步最值得做的三件事”中的两件半——流式 handoff、hinted handoff
> 闭环，外加搭车的按前缀 quorum 与覆盖折叠。

## 为什么做

第二轮交付后还剩三个真实缺口：① `HandoffBatch` 全物化内存——格子大了
（热格）一次搬家就爆内存，而 `collect` 的语义是“全量收集”，调用方连
“分几次搬”都表达不出来；② 主人出差时代收的写没有归还路径——
`alivePreferenceList` 能选出 fallback，但写完 fallback 就完了，主人回来
后的数据还在 fallback 手里，没有闭环；③ 不同 key 要不同 quorum
（riak bucket properties 的思想）只能靠调用方 if-else。

## 方案是怎么选出来的

1. **分页只做“返回 slice 有界”，transient 不管（毙一半）**——调查发现
   `DB.newIter` 自身会物化 retained 文件（注释写明 no lazy merge
   iterator yet），所以任何 `scanPage` 实现都界定不了 transient 内存。
   结论：分页 API 界定**返回 slice + apply batch + pacing/续搬粒度**，
   内存界定仍靠“命名空间分片 + 环分区数”（格子本身就是分片！），并把这
   个诚实结论写进 `VTable.scanPage` 文档。等迭代器 lazy 化那天，签名零
   改动即真有界。
2. **hint 放内存队列（毙）**——有界内存队列在长 outage 下要么爆（OOM）
   要么丢（静默丢数据）；落盘在保留前缀下，有上限（`HintsFull` 大声报）、
   可审计、可多轮重试（幂等内容）。
3. **hint 归还自动清理代际不对的（毙）**——归还会复活旧值，扔掉是静默丢
   数据。留置 + 计数 + `discardHints` 显式清理：数据还在，决策权在人。
4. **采用：分页收集（游标=最后拿走）+ 驱动循环 + 落盘 hint（代际作用域）
   + 前缀 quorum 表 + 覆盖折叠/全环指纹**——全是确定性纯逻辑 + 存储缝，
   零线程。

## 关键机制

- **`scanPage`**（`kv.zig` 缝，两后端 + 对等测试）：前缀 + 起始后（不含）
  + 条数；DB 走 `seekGE` 跳位（`limit==0` 即 `BadLimit`）；MemStore 切
  有序结果（行为一致，内存语义按各自后端文档）。
- **分页收集**：`collectHandoffKeysPaged` 按名收集到 `PageLimit{max_keys,
  max_bytes}`；游标是“上页最后**拿走**的 key”（整页没拿到则指页尾）——
  两者都只向前，必终止、不丢不重；`migrateHandoffPaged` 驱动整命名空间
  （每页拷贝→校验→删除，崩了续搬），返回 `MigrateStats{pages, keys,
  bytes}`。
- **hint**：键 `hint/ + dest + userkey`（同键覆盖 = 暂存内 LWW），值
  `epoch + tomb + body`；`stashHint` 校验 dest/epoch/保留键/上限；
  `handbackHints` 只还代际相等的（`expected_epoch` 由调用方传目标已采用
  代际），应用后原子删已还，stale 留置计数；`discardHints` 带数清理。
- **策略与折叠**：`QuorumPolicy` 前缀表（空前缀拒绝，最长匹配，否则
  默认）；`foldRing` 全环恰好一遍的泛型折叠；`ringFingerprint` 全环指纹
  （分歧预检，细查仍走 `divergentPartitions`）。

## 过程中抓到的 bug

- **分页游标跳 key（真 bug，测试抓到）**：初版游标指“上页最后**检查**
  的 key”，limit 在页中途截断收集后，同页剩下未收集的匹配 key 被永久
  跳过（测试：8 个应迁只迁了 3 个）。修法：游标指“最后拿走的”，整页
  没拿到才指页尾；另把收集改成拷贝语义（scan 壳 defer 整释），消灭逐
  条转移所有权的记账。
- **`gpa.free(&.{})` 会 corrupt**：查 `debug_allocator.zig` 确认 `free`
  对 len 0 下溢（`len-1`），三处 `after orelse &. {}` 改 `if (after)`；
  `StagedPlan.deinit` 的长度守卫同理（上一轮已做）。
- **`resume` 是 Zig 保留字**：编译错，改名 `resume_key`。
- **测试断言顺序假设**（沿用上一轮教训）：反熵测试改集合比较，不依赖
  格号顺序。
- **`collectHandoffKeys` 等三处 OOM 路径漏 `all` 壳与当前条**：统一改
  拷贝 + defer 整释（多一次 memcpy，搬家非常道，正确优先）。

## 验证矩阵

- `zig build check`、`zig fmt --check src/ build.zig` 全绿。
- `zig build test` 全绿（347 个单测；多轮退出码确认，上一轮误读管道
  退出码的教训已落实为 `echo EXIT=$?` 无管道）。
- 新增：`scanPage` 双后端对等测试、分页搬家（有界 + 游标 + hostile
  limit）、hint 暂存/归还/stale/清理/ hostile 全套、`QuorumPolicy` 最长
  匹配、`foldRing`/`ringFingerprint`。
- 未跑 crash-loop/种子矩阵：纯逻辑 + MemStore/小 DB 单测，无随机、
  无线程；Wyhash seed 0 与 sstable 同款。

## 诚实声明

- **分页不等於真流式**：`scanPage` 界定返回 slice 与 apply batch，不界定
  transient（`DB.newIter` 物化 retained 文件）；内存界定靠“窄前缀 × 多
  分区”（这正是环分区数多的另一个理由）。签名已为懒迭代器预留。
- **hint 有效性假设**：目标 down 期间没收过写（down = 不可达时成立；
  分区但仍服务的目标不在模型内，代际围栏是后盾）。
- **没做 gossip/AAE 后台/向量时钟/自动 claim**（延续边界）；`RingMetrics`
  全局表没建——统计随返回值走（`HandoffStats/MigrateStats/HandbackStats`），
  调用方聚合，不另起注册表。
- **CLI 集群动词仍无**（P0-2 手记遗留）：ring/hint 目前库 + 测试可达。
