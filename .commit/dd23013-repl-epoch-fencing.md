# P0-6 代际围栏：僵尸 ex-primary 的单子一律拒收

> 提交：`dd23013` —— 3 文件，+299 −19（`repl_core.zig` +158、`chain.zig` +95、
> `primary_backup.zig` +65）。对应分布式 P0 第 6 项：复制层从"角色靠验活、
> 回执靠确认"升级到"操作**带代际、持久化代际**"——前五项里唯一一项
> 动复制层数据模型与持久格式的改动。
> 前序：`fba38b9`（准入）、`62ab5c5`（墙钟）、`984b230`（发送背压）、
> `680e19e/998307f/aab5739`（三协议 + 复制混沌）。

## 为什么做

三种复制协议都靠"先验活（成员/任期）再记账"防脑裂，但验活是**即时判断**：
一个被分区的 ex-primary 在它自己的世界里仍然"活着"，它照样 append、照样
给客户端回执。当分区愈合，它把自己 seq=7 的分叉写（另有一个 seq=7 的正常写）
交回来时，旧代码会按 seq 静默合并/覆盖——**已经确认给客户端的写被悄悄改写**，
这是复制层最重的一类事故（receipts 撒谎的终极形态）。

Raft 用 term 围栏解决同类问题，但复制层没有共识层：链式/主备没有自动任期。
所以需要一个复制层自己的"代际"：每个写入操作盖当前代际章，每个副本持久化
自己已采用的代际；低代际 op 一律拒收。它不阻止僵尸主在本地对外服务（那要靠
杀掉/lease），但**阻止它污染别人**——分区愈合后僵尸的单子进不了正常账本。

## 方案是怎么选出来的

1. **沿用 role/成员检查，不做代际（毙）**——验活是瞬时的，分区期间看不见的
   角色变化正是事故来源；没有持久化标记，"谁老谁新"无从判定，只能静默合并。
2. **照搬 Raft term（毙）**——term 由共识层自动推进、驱动选举、与投票绑定；
   复制层没有选主，硬塞 term 会制造"谁来推进"的空洞。代际语义也不同：term
   是任期，epoch 是**操作员每次 failover 显式指定**的世代号（每次唯一）。
3. **Op 盖代际章 + 每节点持久化代际 + 严格递增的显式换代（采用）**——
   最小侵入：`Op.epoch` 只是多一个 u64 字段（append 时盖章、在途永不改）；
   `writeEpoch/readEpoch` 落在保留前缀下；`applyOp` 一处校验就拦住所有协议的
   分叉合并。显式换代把"选新代际"从隐式状态变成操作员决定，重复/回退立刻
   `EpochRegression` 大声报。

## 关键机制

- **盖章**：`Journal.appendSet/appendDel` 把 `self.epoch` 写进 `Op.epoch`
  （无默认值：漏盖章编译不过），此后任何路径不改它。
- **校验**：`applyOp` 读 store 已采用代际 `ce`：`op.epoch < ce` →
  `StaleEpoch`（拒绝，绝不合并）；`op.epoch > ce` → 同一批内原子采用新代际
  （这正是跨代 rejoin 重放能收敛的关键）；相等 → 正常应用。
- **换代**：`Journal.bumpEpoch(next)` 只进不退（`next <= epoch` →
  `EpochRegression`）；`writeEpoch` 落盘同样只进不退（`epoch==0` →
  `InvalidEpoch`，0 只表示"从未初始化"）。
- **入口显式**：`ChainCluster.reconfigure(new_epoch)` 与
  `PBCluster.failover(new_epoch)` 把新代际当参数；多故障转移测试用递增代际，
  先 fence 活跃成员再切换。
- **rejoin**：拒"未来代际盘"（磁盘代际高于当前预期直接报错），也**不预置**
  代际——预置会让旧代际前缀 op 在重放时被判 stale，破坏跨代重放。

## 过程中抓到的 bug（全是自己的）

- 初版想在 rejoin 时"先把当前代际写进新盘"省事，立刻发现它会拒绝自己日志里
  旧代际的前缀 op（重放不收敛）；改为不预置、由重放自然推进。
- 初版 `bumpEpoch(0)` 被当成"回到未初始化"接受，等于开后门回退；补
  `EpochRegression`/`InvalidEpoch` 两条测试钉死。

## 验证矩阵

- 新增单测：`stale generation ops are rejected, never merged`（同 seq 分叉
  不合并）、`epoch generations only move forward`（回退/零值全拒）、
  `chain rejoin converges across generations`、`chain rejoin rejects
  future-generation disks`、`pb failover fences the generation forward`。
- `zig build test` 全绿；`FURNACE_SEED=1..6` 矩阵全绿（复制层混沌用例带
  递增代际）。

## 诚实声明

- **不防僵尸本地服务**：分区中的 ex-primary 仍能给客户端回执（它自己认为
  member 活着）。代际只保证它回来时污染不了别人；要阻止本地服务只有杀掉
  或 lease，分区仍不在本层模型内（文档已声明，用 Raft 覆盖该场景）。
- **代际唯一性是操作员责任**：重复代际会被 `EpochRegression` 拒绝（同代际
  的第二次 failover 必须显式取新号），但"取哪个号"没有自动分配器。
- **测试规模**：journal 内存态有界（生产需 checkpoint，与 Raft 快照同角色），
  代际字段已持久化但大规模 replay 性能未压测。
