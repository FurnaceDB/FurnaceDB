# 一致性哈希环：格子墙与花名册

> 一句话：它是一张“格号→主人”的定长表，外加一张“谁出差了”的小纸条和一本“代收账”，像小区的信箱墙 + 值班表 + 前台小本本，源码在 `src/replication/ring.zig`（`Ring/owners/down/Move/HandoffBatch/PageLimit`） + `src/replication/hints.zig`（`Hint/handbackHints`），最早见 `c6d50a5`。（行号漂移，以符号名为准）

## 1 生活比喻

小区信箱墙有 P 个格子（`owners[P]`，下标即格号），每个格子写着主人房号；门口另贴一张小纸条写着“谁出差了”（`down` 集合）。vnode 就是“某格子的管家身份”——格子不动，管家（主人）随花名册换；搬家单（`Move{partition, from, to}`）只列换了管家的格子；搬家包裹（`HandoffBatch`）是一组键值对的 owned 拷贝，附一张点货单（`HandoffStats{scanned, collected, skipped_reserved}`）。

## 2 为什么需要它

没有这张表，key 路由要么全广播（O(n) 流量），要么写死映射（加节点全量搬家）。有了它：查格 O(1) 下标、`preflist` 顺墙走、搬家计划 O(P) 一次算清。对应 commit：本次 ring 融入（`Ring/planHandoff/HandoffBatch` 落地 + 单测全覆盖）。

## 3 长什么样

```
Ring{ partitions: u32, owners: []NodeID(len==P), down: {id} }
Move{ partition, from, to }              // 只列易主格，格号升序
HandoffBatch{ keys: []KV(owned), stats } // 一次命名空间收集的结果
PagedBatch{ batch, next?: resume }       // 一页 + 游标（指上页最后拿走的 key）
Quorum{ n, r, w }                        // r+w>n，构造期校验
QuorumPolicy{ default, overrides[] }     // 前缀→quorum，最长匹配
Coverage{ partitions, cursor, remaining } // 全环恰好一遍的游标
Hint{ key, value?, dest, epoch }         // 落盘在 \x00__ring__/hint/ 下
```

| 字段 | 不变量 | 违反会怎样 |
|---|---|---|
| `owners.len == partitions` | 构造/同步/生效时一次性换好 | 越界查格 → `BadPartition` 大声报错 |
| `down ⊆ 当前选民` | `commitPlan` 剪掉离场者 | 幽灵 down 标记污染存活 preflist |
| `Move.from != Move.to` | 只列真易主 | 空搬家浪费一次全量拷贝 |
| `HandoffBatch.keys` 全 owned | 收集时转移所有权 | 重复释放/泄漏（单测分配器盯着） |
| `Quorum: r+w>n` | 构造期校验 | 上线后读到旧值（数学上必然） |
| `StagedPlan` 生效后两空 | `commitPlan` 交出 moves 并清空 | 双重释放（`deinit` 有长度守卫兜底） |
| `PagedBatch.next` 指拿走非看过 | 游标只向前 | 同页未收集 key 被永久跳过（静默漏迁） |
| hint `(dest,key)` 唯一 | 后写覆盖 | 同 key 多 hint 分叉（暂存期内复写语义） |
| hint 代际必须匹配才还 | `handbackHints` 留置 stale | 旧值盖过新值（复活） |

复杂度：建环 O(P log n)（选民排序）；查格 O(1)；preflist 最坏 O(P)（P≤4096 有界）；搬家计划 O(P)；收集一次 scan + 整批原子写。

## 4 源码实现

- `src/replication/ring.zig: Ring.build/buildFromVoters/syncMembership/stageMembership/commitPlan`：建环（选民排序 + 每格哈希定主人）；换成员走稳定认领（`claimOwners`：留存 + 孤儿分配 + 再均衡），两阶段生效；`deinit` 释放。
- `StagedPlan{partitions, owners, moves}`：预览产物，生效后两字段清空（`deinit` 长度守卫防双重释放）。
- `partitionDigest/divergentPartitions/collectPartitionKeys/ringFingerprint/foldRing`：分格 XOR 摘要（键唯一故每对 (key,value) 恰贡献一次）+ 分歧格列表 + 按格收集（复用搬家拷贝校验）+ 全环指纹 + 覆盖折叠。
- `collectHandoffKeysPaged/migrateHandoffPaged/PageLimit/MigrateStats`：`scanPage` 之上的分页收集与驱动（游标语义见算法篇 Q6）。
- `hints.zig:Hint/stashHint/hintCount/handbackHints/discardHints`：hint 键 `hint/ + dest + key`（同键覆盖），值 `epoch + tomb + body`；归还只认代际相等，stale 留置计数，满 `HintsFull`，清理显式。
- `QuorumPolicy.set/forKey`：前缀表（空前缀拒绝），最长匹配，否则默认。
- `kv.zig:scanPage`：前缀 + 起始后 + 条数（`limit==0` 即 `BadLimit`；返回 slice 有界，transient 以 `DB.newIter` 注释为准）。
- `partitionForKey/ownerForKey`：Wyhash（seed 0，与 sstable 同款）取模；空 key 合法。
- `preferenceList/alivePreferenceList/requirePreferenceList/requireAliveTargets`：宽松版返回实际个数，严格版缺人就报错（`NotEnoughOwners/NotEnoughReplicas/SmallBuffer`）。
- `distinctOwners/partitionsOwnedBy/containsOwner/owner`：花名册查询全家桶（未知一律报错，不返回“空得像没事人”）。
- `markDown/markUp/isUp`：显式 liveness；未知节点标记/清除都报错。
- `planHandoff`：同形比 owner、异形 `RingMismatch`。
- `Quorum.init/acksMet`：参数校验 + 应答计数（`need==0` 视为未满足）。
- `collectHandoffKeys/applyHandoffKeys/verifyHandoffKeys/deleteHandoffKeys`：收集（转移所有权）→ 整批原子写 → 逐键验等 → 整批原子删；`0x00` 键计数跳过。
- 以符号名为准：搜 `Ring.build`、`planHandoff`、`HandoffBatch` 即到。

## 5 在本仓库的演进

- `c6d50a5` ring placement：`src/replication/ring.zig` 新文件（放置 + preflist + quorum + coverage + handoff 迁移），`src/root.zig` 导出 + 进单测树；消费 Raft 已确认选民（`buildFromVoters` 吃 `Voter.id`，地址 opaque 不碰）。
- `fb06d06` round two：稳定认领（最小搬迁 + 规范均衡）+ `StagedPlan` 两阶段 + 反熵摘要与按格修复。
- `db978fd` round three：分页搬家（游标 + 预算 + 驱动）+ hint 暂存归还 + 按前缀 quorum + 覆盖折叠/全环指纹 + `scanPage` 存储缝。
- 刻意没做的（见算法篇 §8）：gossip 成员发现、后台反熵线程、向量时钟——成员权威仍是 Raft conf 日志。
- 以 git 为准：`git show c6d50a5 --stat` 看 `ring.zig` + 两篇手册。

## 6 动手玩

实验 1——查格与 preflist（`placement is deterministic` 用例延伸）：

```sh
zig test src/root.zig --test-filter "placement is deterministic"
```

改 voters 与 partitions，看同一 key 的 owner 与 preflist 变化。

实验 2——搬家三段式（`ownership handoff copies` 用例）：

```sh
zig test src/root.zig --test-filter "ownership handoff copies"
```

把 `u/` 换成别的命名空间、往源里塞 `0x00` 键，看 `skipped_reserved` 计数。

实验 3——存活 preflist（`alive preflists skip down` 用例）：

```sh
zig test src/root.zig --test-filter "alive preflists"
```

`markDown` 掉两个节点，看 `requireAliveTargets` 何时报 `NotEnoughReplicas`。

实验 4——稳定认领 + 两阶段 + 反熵：

```sh
zig test src/root.zig --test-filter "stable, balanced"
zig test src/root.zig --test-filter "stage previews"
zig test src/root.zig --test-filter "anti-entropy"
```

实验 5——分页搬家 + hint 归还 + quorum 表：

```sh
zig test src/root.zig --test-filter "paged migration"
zig test src/root.zig --test-filter "hint stash"
zig test src/root.zig --test-filter "scanPage pages"
```

## 7 自测6问

1. `owners` 和 `down` 是什么关系？为什么分开存？
   <details><summary>答案</summary>`owners` 是放置真相（谁拥有哪格），`down` 是运维输入（谁暂时不可用）。分开是因为“归属”和“死活”变化节奏不同：换成员重建前者，故障标记只改后者；`syncMembership` 会剪掉离场者的 down，防止幽灵标记。</details>

2. 为什么 `HandoffBatch` 要整批原子写、整批原子删？
   <details><summary>答案</summary>搬家中途崩溃时，“收了一半”比“全收/全没收”难推理得多。原子 batch 把中间态压到最小；删除前还有 verify 挡着。</details>

3. `requireAliveTargets` 报 `NotEnoughReplicas` 时调用方该干嘛？
   <details><summary>答案</summary>大声失败或降级（读旧值并声明、写排队），绝不能静默按少数派提交——quorum 数不够时的“成功”全是撒谎。</details>

4. 预览（stage）和直接同步（sync）什么关系？
   <details><summary>答案</summary>`syncMembership` 就是 stage + commit 一步到位；需要人工确认影响面时先 stage 看 moves，再 commit。stage 不碰活环，commit 不可失败（指针交换 + 剪标记），所以预览与生效之间没有“半截子”状态。</details>

5. 分页搬家崩在半路会丢 key 吗？游标怎么保证不重不漏？
   <details><summary>答案</summary>不会。每页都是“拷贝→校验→删除”闭环：崩了，已完成的页是 verified 副本，未完成的页源端原样保留；游标指上页最后拿走的 key（整页没拿到则指页尾），重启从游标续扫——向前单调，既不回头（不重）也不跳步（不漏）。</details>

6. hint 代际对不上时，归还、保留、丢弃到底选哪个？
   <details><summary>答案</summary>三都不选，选“留置 + 计数”：归还会复活旧值，丢弃是静默丢数据。`stale` 计数就是给运维看的账，`discardHints` 是签字动作（带数返回，可审计）。</details>

## 8 误区与扩展

- 误区 1：“哈希取模就是一致性哈希”→ 纠正：取模只解决 key→格；一致性还要格→主人确定、preflist、易主计划三件套。
- 误区 2：“down 标记可以顺手猜”→ 纠正：本模块不做故障检测，只接受显式标记；猜错的代价是流量错配，报错的代价是一次人工确认。
- 误区 3：“搬家把控制键也搬走更彻底”→ 纠正：`0x00` 键是 Raft/复制层的控制面（任期、applied 序号、代际），搬到别家就是污染；它们跟着自己的协议走，不跟 key 走。
- 下一步：读算法篇 `ring-vnode.md`（§3 流程图 + §8 取舍）→ riak_core handoff/coordinator 文档对照。
