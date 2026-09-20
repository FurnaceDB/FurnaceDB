# 复制状态：主从、链式与回执的三套队形

> 一句话：它是 Raft 之上的“谁对外负责、读走哪档、写到什么算数”的队形层，像连锁店的值班表+签收单+工牌代际，源码在 `src/replication/replication.zig`（`Replication/Role/Receipt`）+ `src/replication/repl_core.zig`（`Op.epoch`）+ `src/replication/chain.zig`（`ChainCluster`）+ `src/replication/primary_backup.zig`，最早见 `680e19e`，混沌与多协议见 `aab5739/998307f`，代际围栏见 `dd23013`。（行号漂移，以符号名为准）

## 1 生活比喻

连锁咖啡店三家分店约好队形。**主从版**：每天只认一个值班店长（primary=leader，live 查、不缓存——缓存“我曾是店长”是脑裂之源）；点单只找店长下（写路由），查菜单分两档：赶时间的看自家小黑板（stale 读），较真的等店长点头（线性读）；每单有签收条（Receipt{index, primary}：该 index 已在所有**可达**店贴出）；店长失联就重选（failover），账本 journal 共享。**链式版**：三店排成纵队，写从头进、顺链爬、尾店确认才算数，读尾店即读全链；坏一环就摘环重排。**同步主备版**：店长写完不等“大家都贴好”不回条，最慢但最齐。三种队形没有最优，只有取舍（`docs/19` 双铁律）。**共同的防僵尸装置（代际围栏）**：每张单子盖“工牌代际”章（`Op.epoch`），分店只收不低于自家印章的单子——前店长复活后拿着旧工牌送来的单子会被拒（`StaleEpoch`），不会静默和现行账本分叉合并。

## 2 为什么需要它

Raft 只保证 log 过半一致，不解决用户问题：写该发给谁？读要多新？延迟多高看哪？挂了谁顶上？`Timeout` 算没算提交？复制层回答这五问。对应 commit：`680e19e` 建 primary-backup（roles/tiered reads/lag/failover）；`aab5739` 做复制混沌（fault 下 receipts/roles/lag 仍诚实）；`998307f` 加 chain + sync primary-backup over shared journal（三协议并存）；`dd23013` 加代际围栏（`Op.epoch`、`StaleEpoch/EpochRegression`、跨代 rejoin 收敛）。

## 3 长什么样

```
Role：primary（==单 leader）/ secondary（活着但非 leader）/ null（未知或挂了≠secondary）
Receipt{ index, primary }：已提交+所有可达节点已 apply 才给条
读档：linearizable（过半/主确认）vs stale（本地即读，快但旧）
观测：lag（落后多少）、leader()（live，无主时 null）、journal（共享账本）
代际：Op.epoch（append 盖章，在途不改）/ 落盘 epoch 键 / applyOp 拒旧采新
```

| 协议 | 写路径 | 读 | 取舍 |
|---|---|---|---|
| primary-backup | 发 primary→commit→等可达 apply→Receipt | 分级（线性/stale） | 通用，Raft 天然对 |
| chain | 头→…→尾，尾确认 | 读尾即新 | 吞吐顺、头尾压力不均、重排复杂 |
| sync primary-backup | 主备全同步才回 | 强一致 | 最慢最齐 |
| 代际围栏 | 所有协议共用：append 盖章、apply 校验 | — | 旧代拒收；新代随单原子采用 |

复杂度：写 O(链长/节点数) 消息 + apply 等待；读 stale O(1) 本地，线性读多一轮确认；`role()/primary()` 每次 live 查 O(节点数)。

## 4 源码实现

- `src/replication/replication.zig: Role/Receipt/Replication`：`Role{primary,secondary}`（null 表未知/挂）；`Receipt{index,primary}`；`Replication{cluster（借用）}`，`init/primary/role/write`；`write` 先 `encodeSet` 再 `propose→waitCommitted(200轮)→等可达 apply` 才返条。
- 设计四铁律（文件头注释原文思想）：roles 永不缓存（每次 live 查）；等待皆有界（`max_rounds`，只报 `Timeout` 不 hang）；`write` 返条 ⇔ 全可达已 apply，`Timeout` ≠ 没提交（可能稍后提交，重试同 key+value 收敛）；借 cluster（调用方保活）。
- `src/replication/repl_core.zig`：多协议共享 journal/角色/延迟原语（`998307f` 抽的公共底）+ 代际原语 `bumpEpoch/writeEpoch/readEpoch`（`dd23013`：`Op.epoch` 无默认值，必须盖章；代际键在保留前缀下，rejoin 拒“未来代际盘”）。
- `src/replication/chain.zig: ChainCluster/Receipt`：链式写穿头→尾、故障摘环。
- `src/replication/primary_backup.zig: Receipt/...`：同步主备版（全同步才回条）。
- 以符号名为准：搜 `Replication.write`、`Replication.role`、`ChainCluster` 即到。

## 5 在本仓库的演进

- `680e19e` primary-backup：`src/replication/replication.zig 394 行` + 值班表文档一次落地（roles/tiered reads/lag/failover + tests + docs）。
- `aab5739` replication chaos：`src/replication/replication.zig +257 行`，fault 下 receipts 存活、roles/lag 诚实（`role()` 挂了返 null 不冒充 secondary）。
- `998307f` multi-protocols：`src/replication/chain.zig 337 + src/replication/primary_backup.zig 550 + src/replication/repl_core.zig 268 行`，三协议 + 选型文档（`docs/19`）。
- `104d6f2` 附带：`src/replication/replication.zig/primary_backup/cluster` 共几行 hostile 修正（输入校验收紧）。
- `dd23013` generation fencing：journal/Op 带代际、每节点持久化代际、`applyOp` 拒旧代际（`StaleEpoch`）防同 seq 分叉合并、`reconfigure/failover` 显式换代（重复/回退报 `EpochRegression`）、跨代 rejoin 重放收敛。
- 以 git 为准：`git show 680e19e --stat`、`git show 998307f --stat` 看三文件分工。

## 6 动手玩

实验 1——值班表（`docs/17 Lab4` 延伸）：

```sh
zig test src/root.zig --test-filter "replication"
```

`kill(primary)` 前后各调一次 `role()/primary()`，看 null（选举期）→ 新 primary 的切换。

实验 2——签收条语义：`write(k,v)` 拿 Receipt 后 kill 一个 follower，读该 index 是否仍在；再 kill 到不过半，看新 write 报 `NoLeader/Timeout` 而非假条。

实验 3——三队形选型：读 `docs/19-多种复制算法-怎么选.md` 双铁律，给“微博热搜计数 / 银行转账 / 日志归档”各选一个队形并说理由。

## 7 自测3问

1. `role()` 挂了的节点返回什么？为什么不是 secondary？
   <details><summary>答案</summary>返回 null。down≠secondary——把挂了当成“备机可用”会错配读流量、掩盖故障。</details>

2. `Timeout` 意味着写没提交吗？重试安全吗？
   <details><summary>答案</summary>不意味着。可能稍后过半提交。重试同 key+value 安全（收敛到同一值），但只有全可达 apply 才给 Receipt。</details>

3. 为什么 roles 永不缓存？
   <details><summary>答案</summary>缓存的“我是 primary”在分区后变脑裂双主。每次 live 查 leader，保证单 primary 语义。</details>

## 8 误区与扩展

- 误区 1：“有 Receipt = 永不丢”→ 纠正：= 提交+可达已 apply；不可达节点回来后要追 journal/snapshot。
- 误区 2：“stale 读是 bug”→ 纠正：是档位。菜单价目 stale 可忍，余额必须线性——按业务选。
- 误区 3：“链式比主从更一致”→ 纠正：一致性都由底层保证，差的是延迟/吞吐/故障处理复杂度。
- 误区 4：“有代际就绝对防僵尸主”→ 纠正：代际只防僵尸**污染别人**（别的副本不合并它的旧代 op），不阻止它在本地继续对外服务旧读写；那要靠杀进程/lease，分区不在本层模型内。
- 下一步：读 `docs/18-主从复制.md` + `docs/19-多种复制算法.md` → `.commit/680e19e-primary-backup.md` → `.commit/998307f-multi-protocols.md` → `.commit/dd23013-repl-epoch-fencing.md`。
