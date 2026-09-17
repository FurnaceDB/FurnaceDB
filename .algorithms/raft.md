# Raft 选主与日志复制：三个图书馆选馆长抄书

> 一句话：解决“多机如何对同一日志达成一致”——像选馆长+抄书：多数派投票、心跳续约、日志多数复制才算数；源码 `src/raft/raft_node.zig:Node/tick/propose` + `src/raft/raft_cluster.zig:Cluster.tick` + `src/raft/raft_log.zig` + `src/raft/raft_store.zig:FurnaceStateMachine`，骨架源 toydb， hardening 见 `6dddbe5/dcdba66/f74f507`，混沌见 `d5c22dd`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

三个分馆要共用一套抄书目录：

- **选馆长**：谁先喊“选我”并拿到 2 票（3 节点多数派），谁当馆长（leader）。任期（term）只增不减，前馆长回来也得让位。
- **抄书**：馆长把新页编号（index）群发，大家抄完回执；过半回执才盖“已提交”章（commit），再各自誊到自家 Furnace（状态机 apply）。
- **心跳**：馆长每轮喊“还活着”，顺带把 commit 进度捎上；跟随者超时没听到就发起新选举。
- **借书不排队（ReadIndex）**：读可以问馆长“你现在还是馆长吗”，确认后读本地，不必走一遍抄书。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无多数派 | 脑裂双馆长，同 index 不同内容 | `6dddbe5` 建 Raft 地基 + `f74f507` 修 quorum |
| 无任期/投票防抖 | 旧馆长诈尸、重复投票 | `dcdba66` 防 spurious abdication + exact-once 回复路由 |
| 日志不持久 | 重启丢未 apply，状态机分叉 | `6dddbe5` Pebble 持久 + `raft_store/persist` |
| 无沙盘 | 真网 flaky，复现靠运气 | `6dddbe5` 确定性 `Cluster.tick` 沙盘 |

## 3 怎么做（步骤 + 图 + 代价表）

选举：

```
follower 超时 → candidate, term++ → 拉票
  → 得票 ≥ quorum(2/3) → leader（发心跳）
  → 否则退回 follower（见更大 term 即认）
```

复制：

```
client → leader.propose(cmd) → append 本地 log
  → 广播 AppendEntries → follower 落盘回 ack
  → leader commitIndex = 多数派已复制中位数 → 广播 commit
  → 各节点 apply → FurnaceStateMachine
```

```
term 3 | leader A ──heartbeat──► B,C
       | propose x=1 ──replicate──► B ack, C 丢包
       | quorum=2 → commit x=1 ──notify──► B apply, C 稍后补
```

| 操作 | 复杂度/代价 |
|---|---|
| 选主 | O(节点数) 消息，超时随机化防活锁 |
| 写复制 | 1 RTT（多数派），吞吐受最慢多数派拖累 |
| 读（ReadIndex） | 1 次 quorum 确认，无日志落盘 |
| 快照 | 日志 compact + 安装快照，防无限长 |

## 4 源码实现（以符号名为准）

- `src/raft/raft_node.zig`：`Node.open`（约 162）、`tick`（约 360）、`receive/takeOutbox/takeResponses`、`propose`（约 526）、`clientRead/clientStatus`、`roleTag/isLeader/leaderId`、`RaftMetrics`。
- `src/raft/raft_cluster.zig`：`Cluster`（约 22）、`open`（约 45）、`tick`（约 156，确定性一轮：收件→计时→投递）、`tickN`、`deliver`、`leader/runUntilLeader/propose`。
- `src/raft/raft_log.zig:RaftLog.get/compact/splice`、`src/raft/raft_store.zig:FurnaceStateMachine.open`、`src/raft/raft_persist.zig` commit 索引持久、`src/raft_types/message.zig` 任期/索引类型与包络。
- 快照/日志 GC：`compact(last_index,last_term)` 截头，落后者走快照重装（`dcdba66` 补重启覆盖）。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5` raft consensus (toydb-inspired)…：复制日志 + 节点状态机 + Pebble 持久 + 确定性 cluster。
- `dcdba66` harden raft extensions…：exact-once 回复路由 + 防误退位投票 + 快照重启覆盖。
- `f74f507` security hardening…：quorum 修 + 持久/解析加固。
- `723bf33` parallel subcompactions…：raft metrics 计数器（可观测）。
- `d5c22dd` raft chaos test…：seeded kill/restart/partition + 收敛断言。
- `104d6f2` seed sweep…：多种子矩阵回归 Raft。

## 6 动手玩（3 个实验）

1. 沙盘选主：
```sh
zig test src/raft/raft_cluster.zig -- --test-filter leader
zig test src/raft/raft_node.zig
```

2. 混沌收敛：
```sh
zig test src/replication/replication.zig
zig test src/raft/raft_cluster.zig -- --test-filter chaos
# 看 kill/restart/partition 后 tickN 收敛 + metrics 断言
```

3. 真网三节点（见 tcp-codec 篇）：
```sh
zig test src/raft/raft_net.zig
```

## 7 自测 3 问（含答案）

1. 问：为什么必须是多数派？
答：两多数派必交叠，保证“已提交”不会被后任推翻。3 节点 quorum=2。

2. 问：leader 挂了写会丢吗？
答：已提交（过半复制）不会丢，未过半的可能丢——客户端要按 reply id 去重重试（exact-once 路由）。

3. 问：ReadIndex 为什么比走日志快？
答：读不改状态机，只需确认“我仍是合法 leader”（quorum 心跳），然后读本地已 apply 进度，无需落盘新条目。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“Raft 保证所有节点实时一致”：错。只保证已提交一致 + 线性化，follower 可滞后。
- 误解“term 大的一定数据新”：错。term 大+投票约束才安全，还要比日志新旧（up-to-date 检查）。
- 误解“沙盘 tick 是玩具”：错。确定性 `tick` 把并发变串行剧本，是复现 partition/重选的唯一可靠法。
- 读什么：`docs/09-Raft-选馆长抄书.md`、`docs/13-Raft深水区-日志与沙盘.md`、Raft 论文（In Search of an Understandable Consensus）、`.commit/6dddbe5-raft-consensus.md`、`.commit/d5c22dd-raft-chaos.md`。
