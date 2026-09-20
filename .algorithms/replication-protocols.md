# 复制协议选型：主备 / 链式 / 同步主备 + 共享 journal

> 一句话：解决“Raft 之外还有什么复制可选”——像选送货方式：专车直送（主备）、接力（链式）、双人签字（同步主备），外加“工牌代际”防僵尸主管送货；源码 `src/replication/repl_core.zig:Journal/Op/Receipt/bumpEpoch/writeEpoch` + `src/replication/replication.zig:Cluster/Replication` + `src/replication/chain.zig:ChainCluster.reconfigure` + `src/replication/primary_backup.zig:PBCluster.failover`，协议见 `680e19e/998307f`，混沌见 `aab5739`，代际围栏见 `dd23013`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

同城送蛋糕三选一：

- **主备**：店长（primary）接单做蛋糕，骑手抄送分店（backup）。读分两档：要最新问店长（线性化经 ReadIndex），能忍旧问分店（可滞后，带 `lag(id)` 刻度）。
- **链式**：蛋糕从头店传到尾店，每家都经手，尾店盖章才算数。写要走完全链，读问尾店就行——顺序天然保。
- **同步主备 over 共享 journal**：先记公账本（shared journal，先验活再记账），再两边认领。账本在，店倒了也能接着送。

铁律两条：先验活（成员/任期）再记账；failover 只保已确认写，未确认的认丢。第三条（`dd23013` 起）：**每单都盖工牌代际（epoch）章**——旧代际的僵尸主管/僵尸骑手送来的单子一律拒收（`StaleEpoch`），新一代际随单原子采用。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 只有 Raft | 小集群/弱一致场景付过高代价 | `680e19e` 主备 + 分级读 + 故障转移 |
| 无链式 | 顺序写场景无更简选项 | `998307f` 链式 + 同步主备 over 共享 journal |
| receipts 撒谎 | 故障后客户端以为写成功 | `aab5739` receipts survive faults |
| 无代际围栏 | 僵尸 ex-primary 的同 seq 分叉写静默合并 | `dd23013` Op.epoch + `StaleEpoch/EpochRegression` |
| 无选型文档 | 乱选协议，上线背锅 | `docs/18-主从复制-一主多从.md`、`docs/19-多种复制算法-怎么选.md` |

## 3 怎么做（步骤 + 图 + 代价表）

主备：

```
write → primary 验活 → 记 journal → 复制 backup → 回 Receipt(已确认)
read-newest → primary ReadIndex → 读主
read-stale → 任一 backup → 带 lag 声明
failover → 选新 primary → 只保已确认（committed），未确认丢
```

链式：

```
head 写 → 逐跳 propagate → tail 确认 → Receipt
读问 tail（天然有序），杀头则重配链（reconfigure/rejoin）
```

共享 journal：

```
先 append journal（验活后）→ 各副本认领 apply → 双确认才回执
```

代际围栏（所有协议共用，`repl_core`）：

```
append 时盖章: Op.epoch = journal.epoch   // 在途不改，只进不退
apply 时校验:  op.epoch < store.epoch → StaleEpoch（拒，不 fork）
              op.epoch > store.epoch → 同批原子采用新代际（rejoin 收敛）
              两边相等 → 正常 apply
failover:    reconfigure/failover(new_epoch)，必须显式且严格更大
              重复/回退 → EpochRegression（操作员 bug，大声报）
```

| 协议 | 写代价 | 读 | 故障转移 | 适用 |
|---|---|---|---|---|
| 主备 | 1 主+异步备 | 分级（新/旧） | 快，只保确认 | 读多写少 |
| 链式 | O(链长) | 问尾 | 重配链 + 新代际 | 顺序流水线 |
| 同步主备 | 2 确认 | 问主 | 靠账本接力 + 新代际 | 强一致小集群 |
| Raft | 多数派 RTT | ReadIndex/日志读 | 自动选主 | 通用强一致 |

## 4 源码实现（以符号名为准）

- `src/replication/repl_core.zig`：`Journal/Op/Seq/Receipt`、`Journal.get`、代际原语 `bumpEpoch/writeEpoch/readEpoch`（`epoch` 键在保留前缀下），共享账本抽象。
- `src/replication/replication.zig`：`Cluster`（复用 raft Cluster）、`Replication.init`、分级读（`readOnLeader`/stale）、`tick/tickN` 驱动、`lag(id)`、`failover`。
- `src/replication/chain.zig:ChainCluster.open/head/tail/write/delete/read/readStale/kill/reconfigure(new_epoch)/rejoin/propagate`。
- `src/replication/primary_backup.zig`：`open/journal`、主备角色、同步变体、`appliedIndex`、`failover(new_epoch)`。
- 不变量：`isMember/checkLive` 先验活；`Receipt` 只对 committed 签发；`Op.epoch` 在 append 时盖章、永不改；`applyOp` 拒旧代际（`StaleEpoch`）、原子采用新代际；`reconfigure/failover` 的代际必须严格递增，否则 `EpochRegression`。

## 5 在本仓库的演进（git show 核实）

- `680e19e` primary-backup replication…：角色/分级读/延迟/故障转移 + 测试 + docs/18。
- `aab5739` replication chaos test…：receipts 在故障后诚实 + 角色/lag 诚实。
- `998307f` multiple replication protocols…：链式 + 同步主备 over 共享 journal + docs/19。
- `104d6f2` seed sweep…：多种子回归复制层。
- `1caac21` real network transport…：复制可跑真 TCP（`NetCluster`）。
- `dd23013` generation fencing…：Op.epoch 盖章 + 落盘代际 + `StaleEpoch/EpochRegression` + 多故障转移/跨代 rejoin 测试。
- `3b8f473` raft membership…：Raft 侧成员变更（复制协议仍假设成员视图稳定，文档已声明边界）。
- `c6d50a5` ring placement…：key 级归属层（`Ring/preflist/Quorum/HandoffBatch`），消费 Raft 已确认选民，不管成员发现；见算法篇 `ring-vnode.md` + 结构篇 `ring.md`。
- `fb06d06` ring round two…：稳定认领 + 两阶段成员变更 + 反熵摘要与按格修复。
- `db978fd` ring round three…：分页搬家（`scanPage` + 游标 + 预算）+ hinted handoff 暂存归还（`hints.zig`）+ 按前缀 quorum + 覆盖折叠。

## 6 动手玩（3 个实验）

1. 主备读写分级：
```sh
zig test src/replication/replication.zig
zig test src/replication/primary_backup.zig
```

2. 链式杀头重配：
```sh
zig test src/replication/chain.zig
# 找 kill/reconfigure/rejoin 用例，看尾读仍有序
```

3. 读选型文档做选择题：
```sh
# 打开 docs/19-多种复制算法-怎么选.md，按“写多/读多/能忍旧吗”走一遍决策树
```

## 7 自测 4 问（含答案）

1. 问： stale 读能保证读到最新吗？
答：不能。只保证“曾经确认过的某个版本”，延迟由 `lag(id)` 度量。要最新必须走 primary/ReadIndex。

2. 问： failover 会丢已确认写吗？
答：不会（这是铁律）。只丢未确认的；客户端对未确认用 id 重试，服务端去重。

3. 问：链式为什么读问尾就行？
答：写按头→尾顺序流过，尾看到即全链看到，天然全序。代价是写延迟 O(链长)。

4. 问：代际围栏能阻止僵尸 primary 本地服务旧读写吗？
答：不能。它只阻止僵尸**污染别人**（别的副本拒收旧代际 op，不静默分叉合并）；要阻止僵尸本地对外服务只能杀掉它或用 lease——分区仍不在本层模型内（用 Raft）。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“主备=最终一致所以可丢确认”：错。确认过的必须保，丢确认就是撒谎。
- 误解“链越长越可靠”：错。链长增加写延迟与任一节点故障面，可靠性靠重配不是靠长。
- 误解“共享 journal 是银弹”：错。账本本身的高可用还得另解（本仓用文件+复制兜底）。
- 误解“epoch 就是 Raft term”：错。term 由共识层自动推进并驱动选举；epoch 是复制层“操作员显式决定”的代际（每次 failover 唯一），用于围栏僵尸主而不参与选主。
- 读什么：`docs/18-主从复制-一主多从.md`、`docs/19-多种复制算法-怎么选.md`、Chain Replication 论文、`.commit/680e19e-primary-backup.md`、`.commit/998307f-multi-protocols.md`、`.commit/dd23013-repl-epoch-fencing.md`。
