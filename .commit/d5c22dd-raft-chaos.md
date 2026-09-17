# 给 Raft 上刑场： seeded 混沌只加一个测试

> 提交：`d5c22dd` —— 只改 `src/raft_cluster.zig`（＋298 行），新增测试 `cluster chaos converges with metrics`（`src/raft_cluster.zig:769`）。
> 对应需求：Raft 确定性混沌（seeded kill/restart/partition，收敛＋metrics 断言）。

## 为什么做

此前的集群测试都是“好天气测试”：选举、复制、线性读一次过，却从没在“主被杀、从被隔离、重启归队”的交错故障下证明过收敛。Raft 的正确性恰恰藏在坏天气里——不做，`kill/restart/isolate/heal` 这些早已存在的 harness 能力等于没被验收过， submitted 写进日志却丢在分区里，无人知晓。

## 方案是怎么选出来的

1. **真随机故障注入（毙）**——失败不可复现，红了之后作者只能对着日志烧香；混沌测试的第一要求是同种子必现，随机数只能是确定性 PRNG。
2. **多节点同时宕机（毙）**——3 节点集群倒 2 个即失多数，测试只能断言“写失败”，测不到收敛；故障预算必须限为“至多一节点 down”，多数派永远有处可存。
3. **精确值断言覆盖所有写（毙，关键判断）**——超时未 ack 的写事后仍可能提交（多数派在测试放弃后达成），对它断言精确值是 unsound 的；正确不变量是“各节点互相一致”，精确值只属于拿过回执的写。
4. **三阶段 seeded 混沌（采用）**——Phase1 选主＋10 笔 ack 写钉住基准；Phase2 120 轮 seeded 故障×写交错（key 空间 `ck100+` 与基准 disjoint）；Phase3 全 heal＋5 笔 ack 写＋静默收敛，全量一致性比对。

## 关键机制

- **双账本是灵魂**：`expected` 只记 ack（提交＋全员应用）写的精确值，`touched` 记一切提过案的 key 只做跨节点一致性比对。比喻：挂号信（回执）按单号赔，普通信只保证“各分局看到的同一封信内容相同”。超时写可能迟到提交，所以混沌 key 永不进 `expected`——注释在测试头用三段话把这条 soundness 论证写死。
- **故障预算即活性证明**：`down_count` 上限 1、`isolate/heal` 成对出现、round 60 定点杀主逼出第二次选举；每个 fallible 步骤都有 round 上限（`waitApplied(p.index, 25)` 短超时＋`tickN` 推进），测试不可能 hang，只能 Timeout 失败。
- **metrics 当回事后验尸**：`elections_won >= 2`（初选＋杀主后重选）、`elections_started >= elections_won`、`heartbeats/appends_sent > 0`、`entries_applied >= 15`、`reads_served >= 1`（一次线性读顺带证明读路径活着）、快照收发和 `>= 1`（`snapshot_threshold = 16` 逼出快照路径）。

## 过程中抓到的 bug

本提交 diff 是纯新增测试，按 diff 字面无修 bug。但测试在写作中逼出两处 harness 语义澄清（ grounded 于测试内注释与断言写法）：一是 `propose` 超时后条目仍可提交——修法不是改代码，而是 `touched`/`expected` 分账，属测试写法层面的根因修复；二是 key 空间必须 disjoint（Phase2 用 `ck100+`、Phase3 用 `ck030+`），否则迟到提交会污染基准精确断言。两处皆无生产代码变更。

## 验证矩阵

- 本测试：初选 200 rounds、混沌短超时 25 rounds、终局沉降 300 rounds；断言三层——touched 全 key 三节点一致、expected 全 key 精确值、metrics 六轴全动。
- 回归面：单文件追加，零生产代码改动，既有 `two nodes commit only with both` 等集群测试不受影响；种子硬编码（集群 `20240`、PRNG `0xC0FFEE`），位一致可重放（多种子扫描是后一提交 `104d6f2` 的事）。
- 本手记写作时未重跑 `zig build test`（推断：120 轮×步进的确定性模拟，CI 常态绿；行号以当前 `src/raft_cluster.zig:769` 为准）。

## 诚实声明

- 只覆盖 fail-stop＋分区 heal 的确定性模拟器，未碰真网络（`raft_net.zig` 回环 TCP 是另一提交的事）；无拜占庭、无磁盘损坏、无时钟跳变。
- 快照断言是 `sent + installed >= 1` 的弱形式——证明快照路径被踩到，不证明快照内容逐字节正确。
- PRNG 是手写 xorshift64*（与 skiplist 同族），非 `std.Random`；换种子要改源码常量，本提交尚无 `FURNACE_SEED` 环境变量 override。
