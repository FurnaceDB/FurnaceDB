# 一致性哈希环与 vnode 归属：谁家的钥匙归谁管

> 一句话：解决“key 该找哪台机器”——像小区信箱墙：key 先哈希落到某个格子（partition），格子有且仅有一个主人（vnode）；要 N 份就顺墙往下数 N 个不同的主人（preflist）；搬家只搬易主格子的信（handoff），先看房再搬（stage/commit），定期查水表发现 Zen 偏（反熵摘要）。源码 `src/replication/ring.zig:Ring/StagedPlan/planHandoff/Quorum/Coverage/HandoffBatch/partitionDigest`，思想源 riak_core（ring + vnode + preflist + handoff + coordinator），控制面实现见本仓库。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

小区有 64 个信箱格，每户认领若干格（vnode 就是“某格子的管家”）：

- **投信**：信上写收件人（key），门卫按固定规则算出格号（`partitionForKey`），只投给格主，不管谁值班。
- **重要信要 N 份**：从格主开始顺墙往下，找 N 个**不同**的主人（preflist）；写要 W 家签收、读要 R 家点头，且 R+W>N，保证读 quorum 与写 quorum 必有交集。
- **搬家（handoff）**：小区加了一户，格子重分——只搬“换了主人”的格子：先复印过去（copy），对一遍（verify），再撕掉原件（delete），三步缺一不可；而且**老住户的格子能不动就不动**（稳定认领），新户只从最挤的几家匀。
- **先看房再搬（stage/commit）**：重分方案先算出来给大家看（plan：新花名册 + 搬家单），没问题再签字生效（commit）——看房不搬家，签字才动手。
- **查水表（反熵）**：定期给每格算个指纹（digest），两家一对就知道哪格对不上，只修对不上的格（repair = 复印 + 对账，不撕原件）。
- **有人出差（down）**：信先放顺墙下一位活着的邻居那（fallback），人回来再把信还回去（hinted handoff 的思想：暂存 + 归还，不丢信）。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无 placement 层 | key 路由靠“全发一遍”或写死映射，加节点就全量搬家 | 本提交 `Ring/planHandoff`：确定性映射 + 只列易主格 |
| 无 preflist | 副本选谁靠拍脑袋，主挂了不知道找谁 | `requireAliveTargets`：跳过 down 节点，不够就大声报 `NotEnoughReplicas` |
| 无 quorum 参数校验 | R+W≤N 的弱配置上线，读到旧值还以为是最新的 | `Quorum.init`：弱 quorum 构造期即 `WeakQuorum` |
| 搬家一步到位 | 拷贝中途崩了，信两边都有或两边都没 | copy→verify→delete 三段式，verify 前不删源 |
| 控制键跟着搬 | Raft 任期/复制 applied 序号被当用户数据搬走 | 收集时跳过 `0x00` 前缀并计数（`skipped_reserved`），不是静默跳过 |

## 3 怎么做（步骤 + 图 + 代价表）

```
key ──Wyhash──► partition = hash % P ──owners[p]──► 格主 vnode
                                            │
preflist: 从 p 出发顺环找 N 个不同主人（跳过 down 即 fallback）
                                            │
quorum:   W 家签收算写成，R 家应答算读成，要求 R+W > N
                                            │
搬家:     planHandoff(旧环, 新环) → 每个易主格 collect→apply→verify→delete
                                            │
全量巡检: Coverage 从任意格出发恰好走完 P 格（repair/coverage 查询）
```

```
P=8, voters={1,2} → owners=[2,1,1,2,1,2,2,1]（示意，实际由哈希定）
key "u/k07" → partition 5 → owner 2
preflist(N=3, down={}) → [2, 再往下两个不同主人...]
加 node 3 → planHandoff 列出所有 owner 变了的格子 → 只迁那些 key
```

| 操作 | 复杂度/代价 |
|---|---|
| 建环 | O(P log n)（选民排序一次） |
| 查格主/preflist | O(P) 最坏（顺环找不同主人），P≤4096 有界 |
| quorum 校验/计数 | O(1) |
| handoff 计划 | O(P) |
| 搬一批 key | 一次 scan + 一次原子 apply + 一次 verify |

成员从哪来：`buildFromVoters` 吃 Raft 确认后的选民表（`Node.voters()` 的 id 部分，地址对放置层透明——和共识层一样 opaque）；`syncMembership`（= 先 `stageMembership` 再 `commitPlan`）换选民集、剪掉离场节点的 down 标记、返回搬家计划。Raft 管“谁是成员”，ring 只管“成员定下来后 key 归谁”。

```
成员变 → stageMembership(不碰活环) → 看 moves → commitPlan( pointer 交换 + 剪 down )
认领规则：留存老主人 → 孤儿格按“最闲优先”分配 → 超/欠目标的 donor/recipient 对倒
         （每步总偏差 -2，必终止；平局一律按 id/格号升序，全网算出同一张表）
```

## 4 源码实现（以符号名为准）

- `src/replication/ring.zig:Ring.build/buildFromVoters/syncMembership/stageMembership/commitPlan`：建环、两阶段换成员（`StagedPlan` 预览 + 指针交换生效）；`owners` 长度恒等于 `partitions`；`down` 是显式标记（`markDown/markUp/isUp`，未知节点大声报错）。
- `claimOwners`（稳定认领，`syncMembership` 内部用）：留存 + 孤儿分配 + 再均衡三步，全平局确定性。
- `partitionDigest/divergentPartitions/collectPartitionKeys`：反熵摘要与按格修复（复用 handoff 的拷贝 + 校验，不删源）。
- `partitionForKey/ownerForKey/preferenceList/alivePreferenceList/requirePreferenceList/requireAliveTargets/distinctOwners/partitionsOwnedBy/containsOwner`：查格主与 preflist 全家桶（严格版缺人就报错，宽松版返回实际个数由调用方决定）。
- `planHandoff`：同形环之间列易主格（`from != to` 才列，按格号升序）；异形直接 `RingMismatch`（改环大小是显式操作，不许误比）。
- `Quorum.init/acksMet`：N/R/W 构造校验（`r+w>n` 否则 `WeakQuorum`）+ 应答计数。
- `Ring.Coverage.init/next`：全环恰好一遍的游标。
- `collectHandoffKeys/applyHandoffKeys/verifyHandoffKeys/deleteHandoffKeys/HandoffBatch/HandoffStats`：命名空间前缀内收集→整批原子写入→逐键验等→整批原子删除；`0x00` 键计数跳过。

## 5 在本仓库的演进（git show 核实）

- `680e19e/aab5739/998307f` 三协议与混沌：复制层只有“整库复制”，没有 key 级归属。
- `dd23013` 代际围栏：`Op.epoch` 防僵尸写污染——handoff 搬的是已确认数据，围栏语义不受影响（搬运工不碰代际判断，只搬字节）。
- `3b8f473` 成员变更：Raft 选民可变——ring 的 `buildFromVoters/syncMembership` 正是消费它的入口（ conf 提交后调一次，拿回搬家计划）。
- `c6d50a5` ring placement…：`src/replication/ring.zig` + 单测（非法形状/确定性映射/preflist 前走/成员同步完备性/存活 preflist/参数校验/全覆盖/命名空间搬家端到端）。
- `fb06d06` stable claim + stage/commit + 反熵…：认领只动必须动的格子并均衡；成员变更两阶段（预览/生效）；分格摘要找分歧、按格修复（复用拷贝校验）。

## 6 动手玩（5 个实验）

1. 建环看归属：
```sh
zig test src/root.zig --test-filter "placement is deterministic"
# 改 voters/partition 数，看同一 key 的 owner 变化与 preflist 前走
```

2. 加节点看搬家计划：
```sh
zig test src/root.zig --test-filter "stable, balanced"
# 断言：只列易主格、每格恰一次、均衡精确、离场 down 标记被剪
```

3. 命名空间搬家端到端：
```sh
zig test src/root.zig --test-filter "ownership handoff copies"
# 看 u/ 命名空间迁移、`0x00` 控制键与 other/ 原地不动
```

4. 稳定认领与两阶段提交：
```sh
zig test src/root.zig --test-filter "stable, balanced"
zig test src/root.zig --test-filter "stage previews"
# 看加节点只从超载者匀格、预览不碰活环、生效即采用
```

5. 反熵找分歧并修复：
```sh
zig test src/root.zig --test-filter "anti-entropy"
# 篡改/删除各一键，看恰好列出它们所在的格，修复后归零
```

## 7 自测 5 问（含答案）

1. 问：preflist 为什么要“不同主人”？
答：同一主人的两份不是两份——挂一台丢两份。N 份必须落在 N 个不同节点，quorum 计数才有意义。

2. 问：为什么要求 R+W>N？
答：读集合与写集合必须相交，否则读可能错过最新写。构造期校验比上线后读到旧值再查强。

3. 问：搬家为什么不能“拷完就删”？
答：拷贝和删除之间可能崩溃/数据对不上。verify（逐键等值）是删除的前提；删本身走一次原子 batch。

4. 问：down 标记和 Raft 的 down/isolated 是什么关系？
答：Raft 的是传输层故障注入，ring 的是调用方显式输入的运维状态。ring 不猜谁挂了——谁挂了由调用方（人或健康检查）告诉它，未知节点标记直接报错。

5. 问：稳定认领和“重建一张环”有什么区别？stage 有什么用？
答：重建按哈希重分，加一个节点可能搬动大半格子；稳定认领保留所有留存主人的格子，只动孤儿格和均衡必须动的格子，搬家量最小。stage 把“算出来”和“生效”拆开：运维先看搬家单（影响面）再签字，签字只是指针交换，不可失败。

## 8 误区与扩展（4 误解纠正 + 读什么）

- 误解“一致性哈希 = 哈希取模就行”：错。取模只是“key→格”；一致性还包括“格→主人确定、preflist 前走、成员变只动易主格”。取模是第一步，不是全部。
- 误解“搬家越快越好，可以边拷边删”：错。先 verify 后 delete 是铁序；删早了就是丢数据。
- 误解“quorum 只是配个数字”：错。R+W≤N 的配置在数学上就不保证读到最新写，必须在构造时拦下。
- 误解“ring 该自己发现成员变化”：错。本仓库里成员的权威是 Raft（conf 日志提交），ring 只消费确认后的选民集；自己 gossip 另起一套成员视图会和 Raft 打架——这正是 riak_core 里 gossip/claim 最复杂的部分，本仓库刻意不做。
- 读什么：`docs/19-多种复制算法-怎么选.md`、`.commit/dd23013-repl-epoch-fencing.md`、riak_core 的 handoff/coordinator 文档（对照看：本仓库取了 ring/preflist/handoff/quorum，没取 gossip/AAE/后台线程）。
