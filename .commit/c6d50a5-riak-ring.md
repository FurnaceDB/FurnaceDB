# riak_core 融入：ring 放置 + preflist + quorum + handoff（不要 gossip）

> 提交：`c6d50a5` —— 2 文件，`src/replication/ring.zig` 新文件 + `src/root.zig`
> 导出进单测树。对应需求：把 riak_core 的思想合理融入 FurnaceDB 的复制层，
> 不引入 Erlang/OTP、不复制 gossip 与后台线程、不碰热路径。

## 为什么做

复制层有三种“整库复制”协议（主备/链式/同步主备），但没有 key 级归属：
key 该找哪台机器、副本选谁、成员变了搬哪些 key，全是空白。riak_core 正好是
这块的参考实现（ring + vnode + preflist + handoff + coordinator），但它是
Erlang 生态的完整框架——照搬等于把 gossip/AAE/后台进程全部请进来，和本仓库
“Raft 管成员、确定性单测”的架构打架。所以只取它的**放置与协调思想**，
控制面（成员发现、故障检测、后台修复）全部留在现有机制里。

## 方案是怎么选出来的

1. **完整移植 riak_core（含 gossip/AAE/vnode 进程）（毙）**——成员权威会和
   Raft conf 日志打架（两套“谁是成员”）；后台线程破坏确定性单测的
   pump-only 纪律；Erlang 进程模型在 Zig 里没有对应物，硬仿只会造出四不像。
2. **只做哈希取模函数（毙）**——取模只是 key→格，缺 preflist/quorum/搬家
   三件套等于没解决问题；调用方还是会各写一套，静默分叉。
3. **放置控制面模块（采用）**——`Ring`（确定性映射 + 显式 down 标记）+
   preflist（严格/存活两档）+ `Quorum` 参数校验 + `Coverage` 全环游标 +
   copy/verify/delete 搬家三段式。Raft 负责“谁是成员”（conf 提交后调
   `syncMembership`），ring 负责“成员定下来后 key 归谁”；数据面复用现有
   `KvStore`（MemStore 测，`fromDb` 生产）。

## 关键机制

- **建环**：选民排序 + 每格 `Wyhash(partition)` 定主人（seed 0，与 sstable
  同款），`owners.len == partitions` 是不变量；`buildFromVoters` 吃
  `Voter.id`，地址对放置层 opaque（和共识层一致）。
- **成员同步**：`syncMembership` 重建 owners、剪掉离场者的 down 标记、返回
  `[]Move`（只列易主格，格号升序）；失败时 `self` 不动（先算计划后替换）。
- **preflist**：从 key 的格出发顺环找 N 个不同主人；存活版跳过 down 节点
  （即 fallback 副本）；严格版缺人就 `NotEnoughOwners/NotEnoughReplicas`，
  不返回“短得像没事人”的列表。
- **quorum**：`Quorum.init` 强制 `r+w>n`（读集合与写集合必交，否则读到旧值
  是数学必然）；`acksMet` 里 `need==0` 视为未满足（调用方 bug 不当成功）。
- **搬家**：`collectHandoffKeys` 按命名空间前缀收集新主人名下的 key（所有权
  转移进 batch，`0x00` 控制键计数跳过）；`apply` 整批原子写；
  `verify` 逐键等值（`NotReplicated/Mismatch`）；`delete` 整批原子删。
  顺序写死在 API 形状里：verify 前没有 delete 可调。

## 过程中抓到的 bug

- 测试先写错：`requirePreferenceList(k, 4, &buf)` 用 3 长 buffer，触发的是
  `SmallBuffer` 而不是预期的 `NotEnoughOwners`——实现分两层报错是对的，
  测试改用 4 长 buffer（分层错误码的意义正在于此）。
- 测试写了重复的 `at_dst` 断言块（编辑残留，重声明编译失败），删后保留
  “源剩 + 目标 == 24 全量”这一更强的守恒断言。
- `partitionsOwnedBy` 的参数名撞了 `owner` 方法（Zig 报 shadowing），改名
  `id`；`var sorted` 改 `const`（内容变、绑定不变）。

## 验证矩阵

- `zig build check`、`zig fmt --check` 全绿。
- `zig build test` 全绿（339 个单测，含 ring 8 个新用例：非法形状/选民耦合/
  确定性映射/同步完备性/存活 preflist/参数校验/全覆盖/命名空间搬家端到端）。
- 单测分配器盯着：`collectHandoffKeys` 的转移所有权、`syncMembership` 的
  失败不动、`HandoffBatch.deinit` 全有覆盖（泄漏即 fail）。
- 未跑 crash-loop：本提交只加复制层纯逻辑 + MemStore 单测，`furnacedb sql`
  单机路径零触及。

## 诚实声明

- **没有 gossip/AAE/后台线程**：成员与存活全是显式输入；运维面（健康检查、
  自动 claim）不在本提交。
- **重建式映射，非最小搬迁**：成员变即按哈希重分，靠 `planHandoff` 保证
  “只搬易主格、每格恰一次”，不保证搬迁量最小（riak 的 claim 算法另议）。
- **quorum 是参数与计数，不是存储合并**：值冲突归并仍归 journal/Raft；
  本模块不做向量时钟，不伪造“最新值”。
- **handoff 按命名空间**：全库搬家需要调用方按前缀分批（scan 物化注意内存）；
  `verify` 发现目标值更新（并发写）会 `Mismatch`——这是对的：先停写再搬，
  和 riak 要求 handoff 期间 quiesce 一致。
