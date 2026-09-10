# 回信只认经手人：Raft 扩展三处收紧

> 提交：`dcdba66` —— `src/raft_node.zig` 回复路由/投票语义重写
> （删 `routeClientResponse` 多跳分支），`src/raft_cluster.zig` 增快照重启
> 覆盖，README delta 描述同步。
> 对应需求：`6dddbe5` 留下的三处宽松语义（多跳回信、竞选误退让、快照
> 重启未覆盖）。

## 为什么做

基础 Raft 能跑通“晴天”流程，但三处阴天漏雨：① 回信路由允许“多跳转交”，
而转交拓扑里根本不存在多跳——多余分支只会把脏路由洗成合法回复，客户端
可能收到两次应答；② candidate/leader 收到同任期 campaign 就退位，可
campaign 根本不是领导权声明（候选人不可能当选：我们已给自己投过票），
属于“听见风声就辞职”的误退让；③ 快照传完了、leader 一重启，base_index
若丢了，等于白传。不做会怎样：exact-once 语义立不住，偶发双退位引发
无谓选举，快照覆盖永远缺“重启后”这一行。

## 方案是怎么选出来的

1. **保留多跳转交+补幂等表（毙）**——在回复上加去重 ID 看似通用，实则为
   一条“拓扑上走不到”的路径加状态机复杂度，一句话：给不存在的路修护栏。
2. **campaign 也算领导权声明、维持原退位逻辑（毙）**——把“参选”和“当选”
   混为一谈，3 节点网里一次竞选惊起两退位，活性白白抖动，一句话：
   概念错了，代码越补越错。
3. **回信只认经手人+追踪不到就丢（采用）**——forwarder 把 `reply_to` 改写
   成自己并记一笔，答案原路返回、消费即删；没记过的到达即脏路由，直接丢，
   反正 originator 手里永远有 abort/重试路径。
4. **campaign 快速拒绝、leader claim 才退位（采用）**——区分“参选声明”与
   “领导权声明”，前者回 `vote=false` 纹丝不动，后者才 step down。

## 关键机制

比喻：信访代办处。群众（client）把信交代办员（forwarder），代办员换上自己
的回邮地址登记在册；批复下来只寄给登记簿上的人，签收即销号。没登记的信
封一律当废纸——反正群众没收到自然会再来一趟（abort/重试），不会石沉大海。

代码位置：follower 收 `client_response` 只认 `forwarded.fetchRemove`
（`src/raft_node.zig` onFollowerMessage）；candidate 任内收 response 一律
`{}`（竞选前转交的已 abort，到达即过期）；leader 收 response 一律 `{}`
（本地完成不走消息，转交答案只回代办员）；campaign 分支三处（follower/
candidate/leader）统一快速否决，同任期 heartbeat/append/snapshot 才
`stepDownSameTerm`（`src/raft_node.zig:417`）；快照重启覆盖
`src/raft_cluster.zig` “snapshot transfers to lagging follower” 末尾
（kill+restart leader 后断言 `base_index > 0` 且三节点仍能读到 `k044`）。

## 过程中抓到的 bug

1. **多跳转交分支是死代码且危险**：旧 `routeClientResponse` 里
   `reply_to` 非本地则 clone 再发——diff 证明该路径在直接拓扑下永不发生，
   却承担着“伪造合法回复”的风险。修法：整函数删除，三处调用点改为按角色
   的精确语义（follower 认领/丢弃，candidate/leader 丢弃）。
2. **候选人收到 response 误完成**：旧 candidate 分支同样走
   `routeClientResponse`，竞选期间到达的过期答案会被塞进 `responses`，
   污染 harness 的 draining 断言。修法：candidate 分支置空（注释写明
   pre-candidacy 转交已 abort）。
3. **快照重启覆盖缺失**：旧测试只验“落后者追上”，不验“传完快照的 leader
   重启后 base 还在”。修法：在原测试尾部追加 kill/restart/读三节点
   （`src/raft_cluster.zig`），把“快照状态进持久化”钉死。

## 验证矩阵

- diff 级验证（事实）：被改测试 `cluster snapshot transfers to lagging
  follower` 扩展了重启断言；语义改动是纯删除多余路径+分支收紧，无新文件。
- 全量回归轮数/双链结论：写作时未重跑，不虚构；改动面小（58 增 38 删，
  `git show --stat` 可查），风险敞口主要是“丢弃逻辑误伤合法回复”——
  由 `forwarded` 改写不变量兜底（代办员永远登记在册，合法回复必有记录）。
- （推断）后续 `f74f507` 的 quorum 测试与本篇正交，可联合重放 election
  抖动场景，留给以后。

## 诚实声明

- 没做：快照分片（README 已声明 out of scope）、跨任期过期回复的精细
  区分（candidate/leader 任内一律丢，注释承认“到达即过期”是近似）。
- 妥协：丢弃脏路由依赖“originator 必有 abort/重试路径”这一全局约定，
  若未来加直连客户端（不经 forwarder 登记），该约定需重审。
- 留给以后：`reply_to==0` 魔法数仍在；`f74f507` 会继续收紧 commit 中位数
  与存储边界，本篇只动路由与投票。
