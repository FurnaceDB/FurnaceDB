# Raft 日志与状态机：三个图书馆抄书选馆长

> 一句话：它是“多数派说了算”的复制日志 + 节点状态机，像三个分馆选馆长抄书，源码在 `src/raft/raft_log.zig`（`RaftLog`）+ `src/raft/raft_node.zig`（`Node/Config/StateMachine`）+ `src/raft/raft_types.zig`（`Term/Index/Entry`），最早见 `6dddbe5`，exact-once/quorum 见 `dcdba66/f74f507`。（行号漂移，以符号名为准）

## 1 生活比喻

三家图书馆要共用一套藏书目录，约好：先选馆长（leader election，心跳 4 tick 一次、选举超时 10~20 tick 随机，谁先超时谁发起投票）；馆长说“第 7 页改成 X”（`append(term, command)` 得 index=7），抄给两家分馆，**过半**（2/3）说“抄好了”才算数（commit），再各自把第 7 页贴进正式目录（apply）。老馆长掉线，分馆们重选，新馆长上任先写一条空白页（noop）确立任期。掉队太久的馆直接收“整柜快照”（snapshot），不用一页页补。读者问“最新目录”（线性读）不能随手抓分馆的看，得走 ReadIndex 问馆长“你这页过半了吗”，防 stale 读。任期（term）只增不减，旧馆长听到新任期心跳立刻让位（step down，不 panic——本仓库对 toydb 的 delta 之一）。

## 2 为什么需要它

单机 LSM 再强，一台机器挂了就是挂了。Raft 给三个保证：选主（总有至多一个馆长 tím）、复制（过半即提交，少数派掉线不丢确认）、一致（已提交永不改写，`splice` 对账只截未提交尾）。对应 commit：`6dddbe5` 一次建约 2800 行（log/node/message/cluster/persist/store）；`dcdba66` 加 exact-once 回复路由 + 防误退票 + 快照重启覆盖；`f74f507` 修 quorum（多数派计算）。

## 3 长什么样

```
Entry{ index(1-based), term, command(owned, null=noop) }
RaftLog{ entries（entries[0].index==base_index+1）, base_index/base_term（快照前缀）, commit_index }
Node 角色：Follower{leader, election_timeout} / Candidate{votes} / Leader{Progress(match/next)}
Config：election 10..20 tick，heartbeat 4 tick，max_append 100，snapshot_threshold 1024
```

| 操作 | 语义 | 代价 |
|---|---|---|
| `append(term, cmd)` | 尾加一条，得 index | O(1) |
| `commit(i)` | 提交水位只进不退 | O(1) |
| `splice(first, entries)` | 跳相同前缀、截分叉尾、接新后缀；已提交永不换 | O(分叉长) |
| `has/get/lastIndex/lastTerm` | 一致性检查/查询 | O(1) |
| 选主/复制/读 | 过半投票/过半提交/ReadIndex | O(节点数) 消息 |

提交 vs 应用：commit=过半落 log（ durability），apply=贴进状态机（可见性），两步走。

## 4 源码实现

- `src/raft/raft_types.zig: NodeID/Term/Index/ReadSequence/RequestID/Entry`：ID 类型与 `Entry{index,term,command}`（`clone/deinit` 深拷贝语义）。
- `src/raft/raft_log.zig: RaftLog`：`init/deinit/lastIndex/lastTerm/has/get/append/commit/splice/compact`；文件头注释四不变量（contiguous、term 非减、不超当前 term、已提交不截不换）；`splice` 三断言（touch log、不回退 base、不换已提交）。
- `src/raft/raft_node.zig: Node/Config/StateMachine`：`Config` 默认值即上表；`StateMachine` vtable（`apply/read/takeSnapshot/installSnapshot`，apply 错也计 applied + 回 abort，确定性要求）；`propose(command, reply_to, id)` 客户端入口；角色结构体 `Follower/Candidate/Progress`。
- `src/raft/raft_node.zig` 头注释 delta（必读）：同 term leader claim 让位不 panic、同 term 拉票 fast-deny、`reply_to` 直接路由、快照三件套。
- 持久化 `src/raft/raft_persist.zig` + 落盘 `src/raft/raft_store.zig`（furnace 存 log），沙盘 `src/raft/raft_cluster.zig`（`propose/waitCommitted/waitApplied/kill/restart`）。
- 以符号名为准：搜 `RaftLog.splice`、`Node.propose`、`StateMachine.apply` 即到。

## 5 在本仓库的演进

- `6dddbe5` raft consensus：log/node/message/cluster/persist/store 一次落齐，toydb-inspired，确定性 cluster 沙盘。
- `dcdba66` harden：exact-once reply routing（`reply_to` 防重放）+ no-spurious-abdication voting（同 term 不误退）+ snapshot restart 覆盖。
- `f74f507`：quorum fix（`raft_cluster` 65 行 + node/store 配合）——多数派算错是灾难级 bug。
- `723bf33`：raft metrics counters（可观测）。
- `d5c22dd`：raft chaos（kill/restart/partition + 收敛断言）。
- `1caac21`：真网络传输（wire codec + loopback TCP，逻辑不变、传输落地）。
- 以 git 为准：`git show 6dddbe5 --stat` 看 9 文件清单；`git show dcdba66` 看 exact-once diff。

## 6 动手玩

实验 1——沙盘选主（`docs/17 Lab4` 原剧本）：

```sh
zig test src/root.zig --test-filter "raft_cluster" -v
```

照 `src/raft/raft_cluster.zig` 单测念：`runUntilLeader→propose→waitCommitted/waitApplied→kill(leader)→tickN 重选→restart 追 log（splice）`。

实验 2——少数派写不提交：隔离少数派后 propose，看提交停住；愈合后再提交（quorum 保护眼见为实）。

实验 3——splice 对账：follower 尾部分叉，leader 发 append 后看分叉尾被截、已提交一条不少（读 `splice` 三断言对照）。

## 7 自测3问

1. commit 与 apply 差在哪？谁要过半？
   <details><summary>答案</summary>commit 是 log 过半（ durability，水位只进不退）；apply 是状态机执行（可见性）。过半的是 commit，apply 本地即做。</details>

2. 同 term 老 leader 收到新 leader 心跳为什么 step down 而不是 panic？
   <details><summary>答案</summary>本仓库 delta：claim 即让位，保证单 term 至多一 leader 的活性；panic 会把可恢复的分裂变成崩溃。</details>

3. 为什么读要走 ReadIndex 而不能直接读 follower？
   <details><summary>答案</summary>直接读可能 stale（follower 不知自己已掉队）。ReadIndex 让 leader 确认“我仍是过半承认的 leader 且该 index 已提交”再读。</details>

## 8 误区与扩展

- 误区 1：“过半在线就能写”→ 纠正：还要有 leader；无主选举期写报 `NoLeader`，属正常态。
- 误区 2：“新 leader 会改旧已提交”→ 纠正：已提交永不改写是第一不变量，splice 只动未提交尾。
- 误区 3：“term 大的一定数据新”→ 纠正：选主还要 log 新旧比较（lastTerm/lastIndex），term 只是任期号。
- 下一步：读 `docs/09-Raft.md` + `docs/13-Raft深水区.md`（splice/compact/沙盘）→ `.commit/6dddbe5-raft-consensus.md` → `.commit/dcdba66-raft-harden.md`。
