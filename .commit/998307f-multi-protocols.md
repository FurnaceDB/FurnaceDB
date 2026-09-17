# 糖葫芦与双总店：共享账本上的两种复制

> 提交：`998307f` —— 新增 `src/repl_core.zig`（268 行）、`src/chain.zig`（337 行）、`src/primary_backup.zig`（550 行）与 `docs/19-多种复制算法-怎么选.md`，`root.zig` 导出。
> 对应需求：多复制协议（链式复制＋基于共享 journal 的同步主备）。

## 为什么做

此前复制只有 Raft 一条路：分区容忍强，但选主、心跳、任期全套机制对“机房内三副本强一致”属杀鸡用牛刀。教学上也缺一块拼图——学生该亲手看到：全序日志＋按序回放这一个底座，如何长出链式与主备两种协议。`repl_core` 把“账本”抽出来，两种协议只写“传菜规矩”——不做，每种协议都要重写一遍 journal 与位点持久化。

## 方案是怎么选出来的

1. **各协议自带 journal（毙）**——两套全序日志、两套 applied 位点、两套截断逻辑，bug 翻倍；`Journal`＋`applyOp`＋`replay`＋`readLocal`（`src/repl_core.zig:52,134,157,165`）一份实现两处复用。
2. **失败写也进 journal 留空洞（毙，关键判断）**——这是本轮唯二红测试的根因：chain 与 pb 各一例 `OutOfOrder` 红，半截链（头落笔、尾没收到）导致 live 节点序号断裂；修法不是补洞，是“先验活再记账”——`chain.zig:140` 全链存活门与 `primary_backup.zig:164` 策略门都在 journaling 之前拒单，journal 只装完全传播的操作。
3. **异步主备＋后台追补（毙）**——后台线程、watermark、追补队列三件套，复杂度直奔 Raft；本提交只要同步语义：all 档拒绝式可用（有人倒下即 `NodeDown`），majority 档 2/3 落笔。
4. **fail-stop 假设＋文档大声声明（采用）**——分区脑裂无 fencing token，两种协议明言不管分区（那是 Raft 的地盘）；换来的是 promote-max 证明一页写完（单故障＋按序投递 ⇒ “applied N 蕴含拥有 1..N”，见 `primary_backup.zig:15` 头注）。

## 关键机制

- **糖葫芦隐喻即链式**：head→…→tail 串成糖葫芦，单子从头传到尾（`write` 走完全链，`src/chain.zig:160`）才算数，尾店报价一定最新（`read` 读尾，`src/chain.zig:176`）；不变量是沿链 `applied` 非增、尾 `applied == journal` 尾。断一节即整串停业（`NodeDown`），`reconfigure`（`src/chain.zig:199`）摘除、`rejoin`（`src/chain.zig:212`）挂回尾部补尾，需静默期（单线程 harness 天然满足）。
- **双总店即主备**：主做菜、备同步抄；`livePrimary`（`src/primary_backup.zig:136`）为空即无主；`failover`（`src/primary_backup.zig:240`）必提拔 applied 最大者；`rejoin`（`src/primary_backup.zig:262`）按序补 suffix。
- **顺序即正确**：`applyOp` 严格 `seq == cur+1`（`src/repl_core.zig:136`），否则 `OutOfOrder` 大声报错；applied 序号与操作同 batch 原子落盘（沿用 `FurnaceStateMachine.applyEntry` 模式）；`Protocol::parse`（`src/repl_core.zig:185`）字符串选型、未知名字回落 Raft，与 merger/comparer 选择同风。

## 过程中抓到的 bug

两个真红测试（grounded 于 docs/19 自述“本轮两个红测试”）：chain `OutOfOrder` 与 pb `OutOfOrder`——现象是故障注入后 live 节点 apply 报序号断裂；根因是写路径先 journaling 后传播，失败在中间留下空洞；修法是两处策略门前移（chain 全链存活检查、`primary_backup.zig:170,174` 的 `NoPrimary`/`NodeDown` 门），失败写永不留痕。修完后红转绿，无其他生产 bug 记录。

## 验证矩阵

- repl_core：`OutOfOrder` 双向断言（跳号/重放旧号皆拒，`src/repl_core.zig:223,227`）＋回放/本地读；chain：全员写、宕机阻塞（`NodeDown`）、杀头重配、尾读最新；pb：all 档全员落笔＋倒备阻塞到 rejoin、majority 档单故障 failover 保回执写、双故障转大声 error（`src/primary_backup.zig:282–384` 四测试）；pb chaos（`src/primary_backup.zig:384`） seeded 交错＋主诚实断言。
- 选型文档 `docs/19` 四列对比表（写确认/读最新/死一台/分区脑裂）与实现互锁；`root.zig` 三模块导出进全量回归。
- 本手记未重跑；行号以当前文件为准。

## 诚实声明

- 双故障下 majority 档会丢已确认写——测成 error 路径，不静默丢（chaos 第 50 轮附近即此，推断轮次以测试内注释为准）；要双故障不丢请用 all 档或 Raft。
- rejoin 静默期无机制强制执行，靠调用方纪律；生产环境需接 journal tailing，本提交未做。
- `Journal` 常驻内存、无截断（`truncate` 显式且断言前缀已持久化）；生产大数据量会爆内存——与 Raft 快照的对应关系只在注释里， checkpoint 截断留给以后。
- 与 `replication.zig`（Raft 门面）是平行实现，非同一抽象：`Replication` 借集群，`PBCluster` 拥 DB；统一抽象留给以后（推断：刻意不统一，避免过早抽象）。
