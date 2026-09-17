# 总店分店挂牌营业：Raft 之上的主从门面

> 提交：`680e19e` —— 新增 `src/replication.zig`（394 行）与 `docs/18-主从复制-一主多从.md`，`root.zig` 导出＋README 索引。
> 对应需求：primary-backup 复制（角色、分级读、lag、failover＋测试＋文档）。

## 为什么做

Raft 层只会投递日志条目，不会回答用户真正问的问题：“现在谁是主？从机读到的是不是最新？主挂了我的已确认写还在吗？”没有这层门面，每个调用方都要手写 `leader()` 查询＋`ReadIndex` 路由，手写三遍就会写出三种脑裂。`Replication` 把“借用 `*Cluster` 的主从把手”立成唯一入口——不做，Raft 能力等于没有用户界面。

## 方案是怎么选出来的

1. **角色缓存＋本地认主（毙）**——节点缓存“我曾是主”继续服务写，是脑裂写的第一凶手；`role()`/`primary()`（`src/replication.zig:58,64`）每次现查 live leader，多花一次查询买断整个 bug 类。
2. **单级读（全走主）（毙）**——正确但浪费：看板、缓存类读本可容忍落后；分两档（`read` 线性经主 ReadIndex，`readStale` 单节点本地读，见 `src/replication.zig:109,121`）让调用方按需付费，代价是必须配 `lag()` 标尺。
3. **failover 语义模糊处理（毙）**——“尽力转移不断言”是耍流氓；本提交把保证写死：凡拿过 `Receipt`（提交＋全员应用，`src/replication.zig:80` 的 `write` 返回条件）的写，failover 后新主全可读；没回执的提案允许丢（Raft commit rule 的直接推论，共识的规矩不是 bug）。
4. **借用把手＋有界等待（采用）**——`Replication.init` 只借 `*Cluster`（如 `FurnaceStateMachine` 借 DB）；所有 wait 带 round 上限，只报 `Timeout` 不卡死。

## 关键机制

- **总店分店比喻即 API**：写只找总店拿发票（`Receipt{index, primary}`），读分两档（赶时间看分店小黑板 `readStale`，较真打电话问总店 `read`），`lag(id) = commitIndex -| appliedIndex`（`src/replication.zig:136,144,154`）是小黑板滞后天数的官方读法——饱和减永不下溢，死节点回 `null`（死了不是从，是没了）。
- **stale 读守本分**：`readStale` 经 `readLocal`（`src/raft_cluster.zig:382`）从不经过 quorum；`decodeRead`（`src/replication.zig` 内）按 `raft_store` 编码（`0`=空、`1++len++value`）解码，首字节非法即 `Corruption`，buffer 每条路径都 free。
- **failover 三步**（`src/replication.zig:180`）：`kill(old)`→`runUntilLeader` 断言新主不同→沉降到全员最大 applied；老主 `restart` 回来是 secondary，追平后 `lag` 归零（failover 测试末段全覆盖）。

## 过程中抓到的 bug

按 diff 字面，本提交是新模块＋新测试，无对既有代码的修复；测试即 bug 猎手，四组测试各钉一个 bug 类：`basic` 钉“角色/收敛”（三节点 stale==linearizable 静止一致）；`stale` 钉“分区落后可观测”（隔离从 `lag>0` 且读旧值，heal 后归零）；`failover` 钉“已提交不丢＋死节点非 secondary”；`quorum` 钉“失多数时写拿不到回执且角色/lag 诚实（`UnknownNode`）”。均为先写断言、实现一次对齐——过程中无返工记录（推断：门面薄、harness 熟）。

## 验证矩阵

- 四测试：basic（5 写×3 节点读写比对）、stale（分区→heal→收敛）、failover（10 写→杀主→新主全读→老主回归）、quorum（杀 2/3 后读写行为）；快照阈值置 0 走纯日志路径，复制语义不受快照干扰。
- 文档自测 4 问（无主写报啥、Timeout 含义、分区旧值、分店回归角色）与实现互锁；`root.zig` 导出保证 `build test` 全量回归可达。
- 本手记未重跑，行号以当前 `src/replication.zig:58–180` 为准。

## 诚实声明

- 故障模型只有 fail-stop＋模拟器分区：真网络分区下的双主脑裂由 Raft 任期防，本门面不加 fencing；调用方若绕过门面直调 `Cluster`，一切保证作废。
- `write` 等待“全员应用”才回执，比 Raft 提交更严格——慢从机会拖慢写延迟；要吞吐请走后来的 majority 档（`primary_backup.zig`），本模块是 CP 角。
- `commitIndex()` 取存活节点最大 commit，分区愈合瞬间可能短暂回退语义上的“最大”口径——`lag` 只用于观测容忍，不做决策依据；要“从机见过 W”必须走 `waitSynced`（`src/replication.zig:162`）。
