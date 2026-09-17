# Raft：三个图书馆选馆长抄书

> 源码：`src/raft/raft_types.zig:62` 行，`src/raft/raft_message.zig:229` 行，`src/raft/raft_log.zig:197` 行，
> `src/raft/raft_node.zig:981` 行（头注释 `src/raft/raft_node.zig:1-19` 必读），`src/raft/raft_persist.zig:306` 行，
> `src/raft/raft_store.zig:386` 行，`src/raft/raft_cluster.zig:1061` 行。README 总述 `README.md:42-57`
> 学习目标：手推选主→复制→提交→应用，讲清多数派与ReadIndex。

## 开场：三个分馆抄书

> 总馆让三个分馆藏书一字不差：先投票选馆长（任期term越大越新），一切新书先交馆长
> 编流水号（index），过半抄好才算数（commit），再各自上架（apply）。馆长失联就重选，
> 掉队太久直接复印整柜（snapshot）。
>
> 人话一句话：**选馆长、编序号、过半算数、掉队复印整柜。**

## 生动比喻

三个分馆要保证藏书完全一致：先**选馆长**（election），一切修改先交馆长记**流水号**
（log replication），过半分馆抄好才算数（commit），再各自上架（apply）。
馆长死了就重选，掉队了馆长把整柜复印给它（snapshot），读者问“最新版是什么”
走馆长特别通道（ReadIndex）保证线性一致。

```
Client put(k,v)
  │ (no leader? → forward + reply_to改写,  exact-once本地完成)
  ▼ Leader.append Entry{term,index,cmd}
  │── AppendEntries ──→ Follower ──┐ heartbeat每4 tick (src/raft/raft_node.zig Config)
  │◀── Ack(match_index) ──────────┘ 选举 10..20 tick 超时
  ▼ 过半(含自己) → commit → apply到furnace状态机 → 回复客户端
  ▼ Follower.learn commit → apply (可能滞后, 最终一致)
```

## 七个文件各管啥

| 文件 | 角色 | 一句话 |
|---|---|---|
| `src/raft/raft_types.zig` | 户口本 | `NodeID/Term/Index/Entry{term,index,cmd}` |
| `src/raft/raft_message.zig` | 信封 | `Envelope/Message{RequestVote/AppendEntries/Heartbeat...}` + `Request{reply_to}` + `Response/ClientResponse{ok/abort}` |
| `src/raft/raft_log.zig` | 流水账本 | `entries[next..]` + `commit/applied` 水位，`snapshot` 截断 |
| `src/raft/raft_node.zig` | 馆员大脑 | Follower/Candidate/Leader 三态机，tick 驱动，无网络（inbox/outbox 给 harness 抽） |
| `src/raft/raft_persist.zig` | 保险柜 | term/vote/log 存进 **furnace 自家**的保留前缀，崩溃重启不失忆 |
| `src/raft/raft_store.zig` | 书架 | KV 状态机：`apply Entry → furnace put/del`，`read` 供 ReadIndex，`takeSnapshot/installSnapshot` 整柜复印 |
| `src/raft/raft_cluster.zig` | 沙盘 | 确定性 3 节点 harness：tick 步进、kill/restart、隔离/愈合、快照追赶，全是单测 |

`Config`（`src/raft/raft_node.zig:42-49`）：`election 10..20 tick`、`heartbeat 4 tick`、
`max_append 100`、`snapshot_threshold=1024（0=关）`。tick 制时间是**确定性**的根：单测无睡眠、无网络。

## 与 toydb 的四个故意不同（README 原话展开）

1. **`RequestID` 是计数器不是 UUID**：沙盘里够用，省依赖、可重现。
2. **转发改写 `reply_to`**：Follower 把客人的信转给馆长时改成“回我、我回客”，
   馆长只认改写后的地址，答案恰好一次回到客人手里；没登记的回信直接丢（untracked drop）。
3. **同 term 馆长 claim 让路不断言崩**：toydb 遇到同 term leader 心跳会 panic，
   我们选择老馆长默默退位（step down）；同 term 拉票 fast-deny（都给自己投过票了，不可能再许别人）。
4. **有快照，toydb 没有**：log 长到阈值就截断 + 复印整柜，掉队太多直接收整柜，不用一页页补。

Out of scope（和 toydb 一样不做）：成员变更、租约/pre-vote、真网络、快照分片。

## 状态机契约（`src/raft/raft_node.zig:55-62`）

```zig
pub const StateMachine = struct {
    apply: fn(ctx, *const Entry) ![]u8,  // 必须确定性!
    read: fn(ctx, []const u8) ![]u8,
    takeSnapshot / installSnapshot,
};
// apply炸了也算 applied 前进 (toydb语义), 客人收到 abort 而不是悬着。
```

确定性是铁律：三馆跑同一 log 必须长出同一书架，否则分叉。`assemble` 的 merger 同理。

## 沙盘剧本（`src/raft/raft_cluster.zig` 单测即文档）

- 选举 + 复制 + 提交 + 应用；
- kill 馆长 → 重选 → 重启老馆长追 log；
- 少数派分区不提交（quorum 活锁保护）；
- 快照追赶：掉队太久收整柜 + 截断 log；
- ReadIndex 线性读；client 转发 abort 路径。

```zig
// 伪代码: 沙盘三步
var c = try Cluster.open(gpa, io, base, 3, cfg, seed);
const lid = try c.runUntilLeader(100);
const p = try c.propose(op); // 发给馆长
try c.waitCommitted(p.index, 200);
try c.waitApplied(p.index, 200);
```

## 坑

- 信封在谁手里谁拥有，handler 只借，看完要留必须 dupe（`src/raft/raft_node.zig:17-19`）。
- `responses` 攒着等 harness 抽，别指望自动投递。
- 真网替换 transport 时，先把 tick 换成时钟 + 重试，再谈 snapshot chunking。

## 记忆口诀 + 自测

> 口诀：**先选馆长再编号，过半抄好才算数；掉队复印整柜走，读要先问还是你。**
>
> 想象抄书组：馆长喊“第7页抄‘hello’”，两馆回“抄好”，过半即commit各自上架；
> 读者问最新版，馆长先确认“我还是馆长”（ReadIndex）再答，不然读到旧馆长的过期书。

- [ ] 提交要几票？（答：过半含自己）
- [ ] 少数派分区能提交吗？（答：不能，活锁保护）
- [ ] 转发为啥改reply_to？（答：答案直达恰好一次，没登记的丢弃）
