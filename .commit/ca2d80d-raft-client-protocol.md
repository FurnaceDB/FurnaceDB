# P0-2 客户端协议：真客户端端口、去重缓存、重试安全转发

> 提交：`ca2d80d` —— 4 文件，+971 −41（`raft_net.zig` +590、`raft_node.zig` +322、
> `raft_cluster.zig` +90、`raft_message.zig` +10）。对应分布式 P0 最后一项的核心：
> 让"客户端"成为一个真正的网络角色（而不是 in-process 调用 harness），并让
> 重试不再意味着重复执行。
> 前序：`3b8f473`（成员变更）、`984b230`（发送背压，其手记点名"client 应答走
> P0-2 的超时+去重"）、`dd23013`（epoch fencing）。

## 为什么做

P0-5 之后，客户端应答和其它消息一样会经过 per-peer 发送队列，**满队列丢最老**。
应答是唯一没有重试机制的消息类：链路上丢一条 append 会由心跳/重传再生，丢一条
client_response 则客户端永远等不到。Raft 论文的标准答案是"客户端超时重发 + 服务
端按请求 id 去重（at-most-once）"。与此同时，`NetNode` 只有节点间端口，客户端
只能由测试 harness 直接调 `Node.propose`，既没有线上协议，也没有重试语义。

P0-2 因此拆成三件事：真客户端端口（谁都能连、follower 自动转发）、请求去重
（重发不重复执行）、客户端重试（同 id 重连重发，直到拿到非 abort 应答）。

## 方案是怎么选出来的

1. **复用节点端口、用 tag 区分客户端帧（毙）**——省一个监听器，但把"对端是
   节点还是客户端"的判定塞进热路径；peer 连接是 dialer 主动建的、有 sender
   线程和 exactly-once 关闭纪律，客户端连接是 accept 的、双向同步的，两者生命
   周期完全不同。混在一起等于把 `stop()` 的扫表复杂度再翻倍。
2. **客户端直连 leader、follower 返回重定向（毙）**——需要客户端实现"发现
   leader"（状态查询 + 重连），且每次换主客户端都可能打偏；而 follower 转发
   在 `raft_message` 里早就实现了（`client_request`/`client_response` +
   `forwarded`），复用它是零新协议。
3. **独立客户端端口 + 每连接一线程 + 泵注入（采用）**——帧协议极简
   （`tag|id|kind|len|body`），连接线程只做"读一帧 → 登记槽位 → 入队 → 轮询
   应答 → 写一帧"，**绝不触碰 node**（延续 P0-5 的 pump-only 纪律）；node 侧
   用现成的 `onClientRequest` 按角色分发（leader 服务 / follower 转发 /
   candidate abort）。timeout 轮询而不是条件变量，是为了不再给 `stop()` 增加
   一套唤醒协议（socket 扫表关闭就是唤醒阻塞读）。
4. **去重表放 leader、内存态、FIFO 上限（采用，带声明）**——跨任期的精确一次
   需要把客户端会话复制进状态机（P1 级工程）；P0 先把"同一任期/同一 leader
   内的重试不重复执行"钉死，跨主重试的重复窗口写进诚实声明。缓存条数有界、
   淘汰只动已完成项（淘汰 in-flight 会让迟到的重试二次执行）。

## 关键机制

- **端口与帧**：`NetNode.open(..., port, client_port, ...)`，`0` 关闭；
  `NetCluster` 用 `port_base + 500 + id` 派生（测试范围内互不重叠）。请求
  `0xC1 | id u64 | kind | len u32 | body`，应答 `0xC2 | id u64 | result |
  len | body`；kind 0/1/2 = read/write/status；result 1 时 body 是 1 字节
  `ClientError` 码（abort/not_leader/invalid）。复用 peer 帧长前缀
  （`readFrame`/`writeFrame`），64MB 单帧上限同样生效。
- **连接线程**：`clientListenLoop` accept 后按 peer 监听器同款
  "先入表再 spawn" 纪律建线程；线程循环"读请求 → 注册槽位 + 入队（同一临界区，
  泵绝看不到没有槽位的请求）→ 轮询应答（2ms，直到 `client_timeout_ms`）→ 写
  应答"。超时/停机时从等待表摘除自己并回 abort，客户端随后重发同 id。
- **泵侧**：`pumpClientRequests` 在 tick 前把队列请求经 `Node.localClientRequest`
  注入（与网络请求完全同路径）；`deliverClientResponses` 在 tick/发件后把
  `takeResponses` 的结果按 id 交给等待槽位，**不匹配的（in-process harness）
  原样放回**，两套调用方式并存不互吃应答。
- **去重缓存**：`Dedup{map, order, capacity}`，`dedupBegin` 返回
  fresh/in_flight/done；in-flight 重试**立即回可重试 abort**（不是静默丢弃——
  静默会让 TCP handler 白等一个超时）；`dedupFinish` 只缓存成功结果；
  `dedupCancel` 在同步拒绝与 abort 完成时删条目。`completeClient` 统一
  "缓存 + 应答"，**错误永不缓存**。
- **转发语义**：follower 不做缓存，只做中继——窗口内重发视为在途丢弃，
  窗口外重发（原转发可能因任期过旧/消息丢失而蒸发）；`forwarded` 的值从
  `void` 变成"上次转发时刻"，天然兼做窗口。`client_request`/`client_response`
  豁免 `onMessage` 的过期任期丢弃：客户端流量是应用层中继，不是任期声明，
  而**回执**更不该因转发者任期落后而被扔掉（found bug）。
- **客户端**：`Client.open(allocator, io, addr, id_base)`（id_base 必须每会话
  唯一，避免两个客户端在 leader 缓存里撞 id 互吃应答）；`request` 同 id 重连
  重发，abort 退避 10ms；提供 `writeResponseIndex` 解析 write 应答里的日志下标。

## 过程中抓到的 bug（全是自己的）

1. **转发请求被任期门静默丢弃**：follower 用它自己的 term 打包 `client_request`，
   leader 若 term 更高，`onMessage` 的 `env.term < self.term` 直接丢——请求永
   远不到，客户端等满超时。修法：客户端两类消息豁免任期门（仍按角色分发）。
2. **转发者缓存毒化 id**：初版在 follower 也做 dedup，`in_flight` 时静默或回
   abort；一旦原转发丢失（正是 bug 1），该 id 在 follower 端永远是 in_flight，
   重试全部立刻 abort，客户端 200 次全是 abort。修法：follower 退回无状态中继
   + 转发窗口，权威只在 leader。
3. **abort 被缓存毒化 id**：leader 因换主 abort 在途写，`completeClient` 把
   `.err=abort` 也缓存成 done，之后所有重试秒回 abort 永不复执行。种子 6 的
   客户端端口测试第一笔写就炸出（连接建立到 propose 之间恰好换主）。修法：
   错误结果一律不缓存，删条目让重试自由执行。
4. **FIFO 淘汰与在途**：淘汰只挑已完成项；若容量内全是 in-flight，回
   `TooManyPendingRequests`（大声失败，绝不静默双写）。
5. 测试自身：两个 `Client.open` 同毫秒同 seed → id 撞车互吃应答，加显式
   `id_base` 参数（顺带成为公开 API 的会话契约）。

## 验证矩阵

- `zig build check`、`zig fmt --check src/ build.zig` 全绿。
- `zig build test` 全绿；`FURNACE_SEED=1..6 zig build test` 6 轮全绿。
- 新增：sim 端"leader 去重"（in-flight 拒、缓存重放不同命令、日志零增长）、
  "转发去重"（一条日志、一条应答、恰一个节点计数）；net 端客户端端口
  （leader 写/读/status、follower 端口写/读经 Raft 转发）。
- 客户端端口测试 15 连跑无 flake（此前 8 连跑炸 2 次，正是 bug 1/2/3 的现场）。
- 未跑 crash-loop：本提交只动 raft 网络层，`furnacedb sql` 单机路径零触及
  （P0-1 时同矩阵已过）。

## 诚实声明

- **跨主重试仍可能重复执行**：去重表在 leader 内存里，换主即丢。P0-2 的保证是
  "同一 leader 任期内 at-most-once"；跨任期的精确一次需要把客户端会话
  （id → 结果）复制进状态机，属 P1。去重表满（全 in-flight）会大声拒绝。
- **CLI 集群动词未做**：仓库还没有 `serve`（长驻节点 + 信号处理 + peers 解析）
  与 `client`（子命令）动词，本提交交付的是库层协议与测试；CLI 验证留待
  运维面提交（或者与真实部署需求一起做）。
- **一连接一在途请求**：handler 是同步请求-应答循环；流水线客户端需要多连接
  或后续改成异步槽位（协议 id 字段已允许）。
- **状态机只读 get/写 set/del**：status 只在 leader 有应答，follower 端 status
  会被 abort（客户端自己挑 leader 或重试）。
- **测试端口仍串行**：客户端端口段（+500..）与 peer 段一样要求测试串行。
