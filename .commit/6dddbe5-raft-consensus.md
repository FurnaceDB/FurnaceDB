# 三个账房共用一本账：Raft 共识落地

> 提交：`6dddbe5` —— 新增 `src/raft_{types,message,log,node,persist,store,cluster}.zig`
> 7 文件 2786 行，`src/root.zig` 接线，README 增 Raft 章节。
> 对应需求：复制状态机从“主备/链式”走向“选举式共识”（此前只有
> chain replication 与 primary-backup，见 `998307f`/`680e19e`）。

## 为什么做

主备复制有个原罪：主挂了谁说了算，得靠人。链式复制也一样——故障转移是
“运维手动切”，脑裂了各写各的，回来对不上账。路线走到“真分布式”这一步，
必须有一个不需要人工的选主+多数派提交协议，否则前面做的 WAL、快照、
故障注入测试都只是单机自嗨。不做会怎样：kill 主节点的混沌测试永远只能
断言“ receipts 幸存”，不敢断言“集群自己选出新主并继续服务”。

## 方案是怎么选出来的

1. **在 primary-backup 上加自动故障转移（毙）**——选主本身就是共识问题，
   在“无共识”的地基上造选主等于循环论证；偶发双主时没有任何任期概念可以
   裁决，一句话：治标不治本。
2. **照搬 Multi-Paxos（毙）**——单 decree Paxos 合成 multi 需要额外解决
   日志空洞与 ballot 风暴，论文薄、工程坑深，教学向仓库啃不动，一句话：
   性价比不如 Raft。
3. **引入外部 Raft 库/把 Go 代码直译进来（毙）**——Zig 生态无成熟 Raft，
   直译则把对方的网络、存储、线程模型连锅端， coup 到我们的 tick 沙盘里
   全是水土不服，一句话：买不来，只能造。
4. **toydb-inspired 自研（采用）**——toydb 的 Raft 是已验证的最小闭环
   （选举/复制/ReadIndex/转交），且天然 tick 驱动；抄它的状态机骨架，
   存储换成 furnace 自身，传输换成确定性进程内投递，测试可复现。

## 关键机制

比喻：三个账房先生共用一本流水账。每页纸先编号（log index），每任班长有
届号（term）；记账前班长先喊“第 k 页写 X，谁跟？”（append），过半举手才
落笔（commit）；班长失联就重新竞选班长，新班长上任第一件事是先记一笔空账
（noop entry），证明“我的届号对得上最新的页码”。

代码位置（当前树行号）：标量与条目 `src/raft_types.zig:8-40`（`NodeID/
Term/Index/Entry`，`0` 预留 local client）；线内消息
`src/raft_message.zig`（`Envelope/Message`，`reply_to` 路由）；
内存日志 `src/raft_log.zig:17`（`splice:83` 跳过相同前缀再截尾续写，
`compact:119` 快照裁前缀，commit 永不回退 `commit:73`）；节点状态机
`src/raft_node.zig`（`startElection:457`、`becomeLeader:483`、
`advanceCommit:619`、`respond:351`）；持久化 `src/raft_persist.zig:21`
（保留前缀 `\x00__raft__/`，hard state/日志条目/快照全存 furnace 自家）；
KV 状态机 `src/raft_store.zig`（encodeSet/Get 编解码+快照装配）；
确定性集群 `src/raft_cluster.zig`（`tick:156`、`kill:334`、
`restart:345`、`isolate:366`）。

## 过程中抓到的 bug

1. **相邻种子选举共振（推断，依据代码注释）**：`Node.open` 的种子若做
   `| 1` 折叠，奇偶相邻节点的选举超时流会重合，term 步调锁死、永远选不出
   主。修法：`seed==0` 才用固定常数，否则原样用 seed（见
   `src/raft_node.zig` open 附近 NOTE 注释）。复现思路：3 节点同一种子跑
   `runUntilLeader`，观察是否超时无主——本篇未重跑，记为推断。
2. **splice 误覆已提交条目（防御性断言）**：leader 发来的发散后缀若切进
   commit_index 以内就是数据丢失。修法：`splice` 内对已提交位置只允许
   “字节相等”（`std.debug.assert` 锁死），切点必须大于 commit_index
   （`src/raft_log.zig:83`）。
3. **竞选期同任期心跳误处理（设计 bug，前置修复）**：与 toydb 不同，
   同任期竞争者出现时 panic 是错的（测试网格里必然发生）；修法：同任期
   leader claim 则 step down（`stepDownSameTerm`，`src/raft_node.zig:417`），
   为下一篇 `dcdba66` 的 campaign 快速拒绝埋了伏笔。

## 验证矩阵

- diff 内含单测（事实）：log 三件套（append/get/has、splice 换尾、
  compact 进 base）、envelope deinit 释放、request/response clone、
  cluster 侧选举/复制/kill 重选/少数派分区/快照追赶（见 README 章节描述）。
- 双工具链/ReleaseSafe/脏水轮数：本轮写作时未重跑，不虚构数字；回归证据
  以后续 hardening 提交的矩阵为准（见 `dcdba66`、`f74f507` 篇）。
- 确定性声明：传输是进程内投递、时间是 tick 步进，同一种子同序必同果——
  这是本提交可验证的核心不变量（推断：未逐 seed 重放）。

## 诚实声明

- 没做：成员变更、lease/pre-vote、真网络传输（全在 README 写明，传输是
  `1caac21` 的事）、快照分片。
- 妥协：`RequestID` 用计数器而非 UUID（toydb 用 UUID），只在确定性沙盘内
  成立；`reply_to==0` 保留给本地客户端，协议上是魔法数。
- 留给以后：快照阈值默认 1024 是否合理无生产数据支撑；`dcdba66` 会收紧
  回复路由与投票语义，本篇的 `routeClientResponse` 多跳分支届时会被删掉。
