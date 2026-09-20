# Raft 选主与日志复制：三个图书馆选馆长抄书

> 一句话：解决“多机如何对同一日志达成一致”——像选馆长+抄书：多数派投票、心跳续约、日志多数复制才算数；源码 `src/raft/raft_node.zig:Node/tick/propose/proposeConfChange/onClientRequest` + `src/raft/raft_cluster.zig:Cluster.tick` + `src/raft/raft_log.zig` + `src/raft/raft_store.zig:FurnaceStateMachine`，骨架源 toydb， hardening 见 `6dddbe5/dcdba66/f74f507`，混沌见 `d5c22dd`，P0 加固见 `fba38b9/62ab5c5/984b230/3b8f473/ca2d80d`（准入/墙钟/背压/成员/客户端协议）。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

三个分馆要共用一套抄书目录：

- **选馆长**：谁先喊“选我”并拿到 2 票（3 节点多数派），谁当馆长（leader）。任期（term）只增不减，前馆长回来也得让位。超时不再数“几拍”，而是看**墙上时钟毫秒**（`tick(now_ms)` + `election_timeout_ms`）。
- **抄书**：馆长把新页编号（index）群发，大家抄完回执；过半回执才盖“已提交”章（commit），再各自誊到自家 Furnace（状态机 apply）。
- **心跳与背压**：馆长每轮喊“还活着”，顺带把 commit 进度捎上；发送走每对端一条队列+发件线程（`SendQueue`），慢分馆只卡自己的队列，不拖全馆心跳。
- **借书不排队（ReadIndex）**：读可以问馆长“你现在还是馆长吗”，确认后读本地，不必走一遍抄书。
- **人事变动（成员变更）**：要加/减一个分馆，馆长把它当成一条“人事令”抄进目录（conf 条目），过半抄到即生效（`proposeConfChange`/`applyConfChange`）；任期与选民表都随快照整柜搬迁，落后者不会拿旧花名册上岗。
- **前台登记（客户端协议）**：读者不必认识馆长——任意分馆都收单（客户端端口），不是馆长就转交（转发）；单子有编号（RequestID），同一张单子重递只算一次（去重），应答丢了读者会拿原号再问。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无多数派 | 脑裂双馆长，同 index 不同内容 | `6dddbe5` 建 Raft 地基 + `f74f507` 修 quorum |
| 无任期/投票防抖 | 旧馆长诈尸、重复投票 | `dcdba66` 防 spurious abdication + exact-once 回复路由 |
| 日志不持久 | 重启丢未 apply，状态机分叉 | `6dddbe5` Pebble 持久 + `raft_store/persist` |
| 无沙盘 | 真网 flaky，复现靠运气 | `6dddbe5` 确定性 `Cluster.tick` 沙盘 |
| tick 计数当时间 | 慢机器“拍长”不均，选举/心跳漂移 | `62ab5c5` 墙钟毫秒死线 + 逻辑钟沙盘 |
| 超大写入无准入 | 单条巨包拖垮复制、批预算不可预测 | `fba38b9` 单条 cap + 批字节预算 + `0xFF` 保留字节 |
| pump 直接写 socket | 慢对端独占锁，全网心跳一起晚 → 误选连锁 | `984b230` 每对端发送队列 + sender 线程 |
| 成员静态 | 扩缩容只能停机改配置，重启即分叉 | `3b8f473` conf 日志 + 选民表 + 快照携带成员 |
| 应答可丢、重试会重复执行 | 客户端只能超时干等或 duplicately apply | `ca2d80d` 客户端端口 + 去重缓存 + 同号重试 |

## 3 怎么做（步骤 + 图 + 代价表）

选举（毫秒死线，非拍数）：

```
follower 计时到 election_deadline_ms → candidate, term++ → 拉票
  → 得票 ≥ quorum(2/3) → leader（立刻发心跳）
  → 否则退回 follower（见更大 term 即认）
```

复制与背压：

```
client → leader.onClientRequest → append 本地 log
  → 每对端队列（满则丢最老）+ sender 线程发 AppendEntries
  → follower 落盘回 ack → leader commitIndex = 多数派已复制中位数
  → 广播 commit → 各节点 apply → FurnaceStateMachine
```

```
term 3 | leader A ──heartbeat──► B,C
       | propose x=1 ──replicate──► B ack, C 丢包
       | quorum=2 → commit x=1 ──notify──► B apply, C 稍后补
```

成员变更（单步，一次一个人事令）：

```
proposeConfChange(.add|.remove, node, addr)   // leader only, 单飞
  → conf 条目进日志（命令与 conf 互斥；codec version=2 传输）
  → 过半复制 → 提交 → 每节点 applyConfChange：改选民表 + 落盘 voters
  → 快照镜像带 voters + voters_index：落后者整柜安装时同步换花名册
```

客户端（任意分馆接单）：

```
客户端端口(0xC1/0xC2 帧) → follower 转发(窗口内不重发) → leader
  → 去重缓存( RequestID → in-flight|done )：在途重试回可重试 abort，
    已完成直接重放结果；错误(abort)不缓存，重试可自由再执行
  → 应答经连接槽位回写；超时回 abort，客户端同号重试
```

| 操作 | 复杂度/代价 |
|---|---|
| 选主 | O(节点数) 消息，超时随机化防活锁 |
| 写复制 | 1 RTT（多数派），吞吐受最慢多数派拖累 |
| 读（ReadIndex） | 1 次 quorum 确认，无日志落盘 |
| 快照 | 日志 compact + 安装快照（含成员），防无限长 |
| 成员变更 | 一条日志条目；单步期间拒绝第二条 |
| 客户端重试 | 去重表 O(1) 查，内存有界（FIFO 淘汰） |

## 4 源码实现（以符号名为准）

- `src/raft/raft_node.zig`：`Node.open`（选民优先取持久化 `loadVoters`，否则静态 peer 参数）、`tick(now_ms)`（墙钟死线）、`receive/takeOutbox/takeResponses`、`propose`（去重 + pending 登记后才推进提交）、`proposeConfChange/applyConfChange/voters/isVoter/rebuildPeers`、`onClientRequest/localClientRequest/completeClient/dedupBegin`、`clientRead`、`RaftMetrics`（含 `requests_deduped`）。
- `Config`：`election_timeout_min/max_ms`、`heartbeat_interval_ms`、`tick_ms`、`snapshot_retry_ms`、`dedup_capacity`、`client_timeout_ms`、`max_command_bytes`、`max_append_bytes`、`send_queue_items/bytes`。
- `src/raft/raft_cluster.zig`：`Cluster`（确定性逻辑钟 `tick`）、`tickN`、`deliver`、`leader/runUntilLeader/propose/waitCommitted/waitApplied`（waitApplied 以 leader 当前配置的多数为准）、`proposeConfAdd/Remove`、`joinNode`、`currentVoters`。
- `src/raft/raft_net.zig`：`NetNode.start/stop/pump`（pump 前注入客户端请求、tick 后回写应答）、`syncMembership`（按 `voters_index` 变化增删传输 peer）、客户端端口 `clientListenLoop/clientConnection`、客户端 `Client.request`。
- `src/raft/raft_log.zig:RaftLog.get/compact/splice`（`splice` 深拷 command **和 conf**）、`src/raft/raft_store.zig:FurnaceStateMachine.open`、`src/raft/raft_persist.zig`（hard state/commit/日志/快照/`voters` 键）。
- `src/raft/raft_types.zig:ConfOp/ConfChange/Voter/Entry{command,conf}`、`reserved_cmd_byte=0xFF`。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5` raft consensus (toydb-inspired)…：复制日志 + 节点状态机 + Pebble 持久 + 确定性 cluster。
- `dcdba66` harden raft extensions…：exact-once 回复路由 + 防误退位投票 + 快照重启覆盖。
- `f74f507` security hardening…：quorum 修 + 持久/解析加固。
- `723bf33` parallel subcompactions…：raft metrics 计数器（可观测）。
- `d5c22dd` raft chaos test…：seeded kill/restart/partition + 收敛断言。
- `1caac21` real network transport…：wire codec + loopback TCP（真网三节点）。
- `fba38b9` admission control…：单条命令 cap + AppendEntries 字节预算 + 保留首字节。
- `62ab5c5` wall-clock timing…：`tick(now_ms)` 死线 + sim 逻辑钟 + `waitApplied` 多数修正。
- `984b230` send queues…：每 peer 队列 + sender 线程，慢对端只卡自己。
- `3b8f473` single-step membership…：conf 条目 + 选民表 + 快照携带成员 + 传输同步（顺带修 splice/重启重放丢 conf、快照 inflight 永卡、自移除访问死角色）。
- `ca2d80d` client protocol…：客户端端口 + 去重缓存 + 转发窗口 + 同号重试（修转发被任期门丢弃、转发者缓存毒化、abort 毒化）。

## 6 动手玩（3 个实验）

1. 沙盘选主与成员变更：
```sh
zig test src/root.zig --test-filter "cluster"
# 找 conf change / dedups / snapshot install carries membership 用例
```

2. 混沌收敛：
```sh
zig test src/replication/replication.zig
zig test src/raft/raft_cluster.zig --test-filter chaos
# 看 kill/restart/partition 后 tickN 收敛 + metrics 断言
```

3. 真网三节点 + 客户端端口（见 tcp-codec 篇）：
```sh
zig test src/raft/raft_net.zig
# 客户端端口用例：leader 直写、follower 转发、status、重试
```

## 7 自测 3 问（含答案）

1. 问：为什么必须是多数派？
答：两多数派必交叠，保证“已提交”不会被后任推翻。3 节点 quorum=2。

2. 问：leader 挂了写会丢吗？
答：已提交（过半复制）不会丢，未过半的可能丢——客户端用**同一个 RequestID**重试，leader 去重缓存重放结果（同一任期内 at-most-once；跨任期见误区）。

3. 问：成员变更为什么要“单步 + 快照携带选民表”？
答：单步保证连续变更的新旧多数必定交叠（等价于联合共识的安全面）；快照携带选民表让“日志前缀已被 compact 的落后者”也能拿到现行花名册，否则它会拿旧配置反复竞选。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“Raft 保证所有节点实时一致”：错。只保证已提交一致 + 线性化，follower 可滞后。
- 误解“term 大的一定数据新”：错。term 大+投票约束才安全，还要比日志新旧（up-to-date 检查）。
- 误解“客户端重试跨换主也绝对幂等”：错。去重表在 leader 内存里，换主即丢——P0-2 保证的是“同一 leader 任期内不重复”，跨任期精确一次需要把客户端会话复制进状态机（P1）。被移除的节点可能永远学不到自己被移除（提交信息只流向现任选民），运维必须下线它。
- 读什么：`docs/09-Raft-选馆长抄书.md`、`docs/13-Raft深水区-日志与沙盘.md`、Raft 论文（In Search of an Understandable Consensus）、`.commit/6dddbe5-raft-consensus.md`、`.commit/3b8f473-raft-membership.md`、`.commit/ca2d80d-raft-client-protocol.md`、`.commit/62ab5c5-wall-clock-timing.md`、`.commit/984b230-send-queue.md`。
