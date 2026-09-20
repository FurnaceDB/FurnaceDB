# TCP 线格式编解码与 teardown：信封与挂电话礼仪

> 一句话：解决“Raft 包在真网上怎么封、怎么拆、怎么好聚好散，外加客户端怎么接单”——像寄信+前台：u32 长度+载荷（大包分片），64MB 封顶，双表跟踪连接，自拨号唤醒 accept，pump 只入队、sender 线程发货，客户端走独立端口；源码 `src/raft/raft_codec.zig:encode/decode/version/max_frame_bytes/chunk_tag` + `src/raft/raft_net.zig:NetNode/NetCluster/Client`，见 `1caac21/fd1e46e`，P0 加固见 `984b230/3b8f473/ca2d80d`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

沙盘里传纸条（Envelope）靠手递，真网靠邮局（TCP）：

- **封信**：信纸（载荷）装信封，封面写“内有 N 页”（u32 长度前缀），邮局只认当前版邮票（`version=2`：条目可带成员变更、快照带选民表），超 64MB 的包裹拒收；再大的信（快照）走**分片帧**（`chunk_tag=0xFF`，1MB/片，收方按 total+offset 重组）。
- **拆信**：先看页数 N，再数够 N 页才拆，少一页就等，多一页就是下封的——绝不“估摸着拆”。
- **挂电话礼仪（teardown 四仗）**：谁先挂、半关怎么办、自拨号会不会把自己叫醒、对端 kill 后重连残留谁清——都要演练。另有“自拨号唤醒 accept”：单测里自己连自己，把 accept 线程踢醒，避免死等。
- **发货窗口（背压）**：pump 不在收件口干等——它只把信塞进每个对端自己的信箱（`SendQueue`，满则丢最老+计数），对端专属收发员（sender 线程）慢慢往外发；慢对端只能让自家信箱爆，不挡别人。
- **前台（客户端端口）**：读者不寄 Raft 信，走隔壁前台窗口（客户端端口，`0xC1/0xC2` 帧）；前台只登记号码（RequestID）并把单子递进泵，答复由泵按号交回对应窗口。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无长度前缀 | TCP 粘包/半包分不清，解码错位 | `1caac21` u32 长度 + 载荷线格式 |
| 无封顶/版本 | 脏水骗大分配、旧版乱入 | `1caac21` 64MB 封顶 + 版本校验，未知即腐（当前 `version=2`） |
| 连接不跟踪 | 泄漏 fd、kill 后僵尸连接 | `1caac21` 双表跟踪 + teardown 四仗 |
| accept 死等 | 单测 hangs，CI 随机卡死 | `1caac21` 自拨号唤醒 accept + `shutdown both` |
| 大快照单包写阻塞 pump | 慢对端拖住全网心跳 → 误选连锁 | `984b230` 每 peer 队列 + sender 线程（pump 永不碰 socket） |
| 客户端无协议/无去重 | 只能进程内调，重试=重复执行 | `ca2d80d` 客户端端口 + RequestID 去重 + 同号重试 |

## 3 怎么做（步骤 + 图 + 代价表）

编码（pump 侧只做这一半）：

```
Envelope → encode → [u32 len][payload(version+type+term+...)]
  → 超 64MB？ chunkEncode 切 1MB 分片（tag+total+offset）
  → peer.queue.push(bytes)        // 满则丢最老 + dropped 计数
sender 线程 → pop → writeFrame 全写循环（short write 重试）
```

解码（reader 线程侧）：

```
先读 4B len → 校验 ≤ max_frame_bytes(64MB) → 读满 len
  → chunk_tag? → Assembler.feed 重组（乱序/缺片 fail-closed + 计数）
  → decode → version!=2 → Corruption → 断连
  → 尾多/少一字节 → Corruption/等包
```

客户端协议（独立端口）：

```
连接线程: 读 0xC1 请求 → 登记 id 槽位 + 入 client_inbox（同一临界区）
pump:     注入 Node.localClientRequest（leader 服务 / follower 转发）
          → tick → 完成应答按 id 交给槽位（不匹配的原样放回给进程内 harness）
连接线程: 被唤醒 → 写 0xC2 应答；超时写 err(abort) 让客户端同号重试
```

teardown：

```
stop → running=false → 自拨号唤醒两个 accept → join accept 线程
     → 关发送队列 join senders → shutdown(both) 扫连接 → join reader/客户端线程
kill → 模拟对端消失 → pumpAll 跳过 dead → restart 重建
```

| 项 | 取值 | 说明 |
|---|---|---|
| 长度头 | u32 小端（以 decode 为准） | 粘包/半包唯一依据 |
| `max_frame_bytes` | 64MB | 防脏长度骗分配 |
| `version` | 2 | 升级靠显式版本，不猜（v2 带 conf/选民段） |
| `chunk_tag/chunk_bytes` | 0xFF / 1MB | 快照分片重组（fail-closed + 丢弃计数） |
| 双表 | `conns` + `readers`（以符号名为准） | peer 与客户端连接同表跟踪、同扫表关闭 |
| 自拨号 | connect(self) 唤醒 accept | peer 端口与客户端端口各一次 |
| 客户端帧 | `0xC1` 请求 / `0xC2` 应答 | id u64 + kind/result + len + body；kind=read/write/status |

## 4 源码实现（以符号名为准）

- `src/raft/raft_codec.zig`：`version=2`、`max_frame_bytes`、`chunk_tag/chunk_bytes/Assembler/chunkEncode`、`Envelope/Message/Request/Response/Entry` 别名、`encode/decode`。
- `src/raft/raft_net.zig`：`Inbox.push/drain`、`SendQueue`（`push/pop/close/drain`）、`Peer{sender_thread,stream}`、`NetNode.open/start/stop/close/pump/syncMembership`、客户端 `clientListenLoop/clientConnection/pumpClientRequests/deliverClientResponses`、`Client.request`、`NetCluster.open/close/pumpAll/startPumps/leader/runUntilLeader/propose/waitCommitted/waitApplied/readOnLeader/kill/restart/clientAddr`。
- `src/raft/raft_message.zig` 心跳/提交语义、`src/raft/raft_types.zig` 任期/索引类型；双表与 `shutdown both` 在 `NetNode.stop/close` 内（以符号名检索为准）。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5` raft consensus…：先沙盘 `Cluster.tick`，无真网。
- `1caac21` real network transport…：wire codec + 回环 TCP mesh + e2e（核心）。
- `a1a2f20` meta: design note…：补手记占位。
- `fd1e46e` meta: relocate…：手记搬 `.commit`，用户文档进 `docs/23`。
- `557cf3a` docs handbook…：`docs/23-真网络-TCP传输.md` 落地。
- `4db914b` crash evidence…：真进程 kill 语义与 teardown 互证。
- `56eff85` dial backoff…：指数退避 + full jitter（拨号不再打雷）。
- `984b230` send queues…：pump 只入队 + sender 线程（慢对端只卡自己）。
- `3b8f473` membership…：`version=2`（conf 条目/快照选民段）+ 传输按 `voters_index` 增删 peer（`syncMembership`）。
- `ca2d80d` client protocol…：客户端端口 + 0xC1/0xC2 帧 + 去重/重试 + `Client`。

## 6 动手玩（3 个实验）

1. 编解码往返 + 脏包：
```sh
zig test src/raft/raft_codec.zig
zig test src/hostile_test.zig
```

2. 回环三节点选主 + 客户端端口：
```sh
zig test src/raft/raft_net.zig
# 看 runUntilLeader → propose → waitApplied 全绿；
# 客户端端口用例：leader 直写、follower 转发、status
```

3. teardown 不 hangs：
```sh
zig test src/raft/raft_net.zig -- --test-filter teardown
# 或 kill/restart 用例，观察 fd 无泄漏（zig test 自带泄漏检查）
```

## 7 自测 4 问（含答案）

1. 问：为什么长度头用定长 u32 而不用 varint？
答：定长让“先读头再读体”分支最简，半包判断 O(1)；varint 头自身还会被截断，复杂度翻倍。

2. 问：64MB 封顶会误伤正常包吗？
答：不会。Raft 单包（日志条目/快照分片）远小于此；超了只可能是脏水或配错，直接断连是对的。

3. 问：自拨号唤醒 accept 是什么黑魔法？
答：accept 阻塞时关 socket 未必立即返回；自己连自己一次，accept 必被唤醒一次，可干净退出。测试必备（peer 与客户端两个 accept 各拨一次）。

4. 问：发送队列满时为什么敢丢最老？
答：队列只承载“可再生产”的消息：append/心跳会因进度重发，快照有 `snapshot_retry_ms` 重试，客户端应答由客户端同号重试 + leader 去重兜底——丢包只是多一轮，不会丢已提交语义。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“TCP 保消息边界”：错。TCP 只保字节流，边界靠长度头；以为 `send` 一次对 `recv` 一次必错。
- 误解“close 就行不用 shutdown”：错。半关/残留数据要 `shutdown(both)` + 双表清理，否则对端读到 RST/旧数据。
- 误解“真网过了沙盘可删”：错。沙盘快且确定，回归主力仍是 `Cluster.tick`；真网是补充。
- 读什么：`docs/23-真网络-TCP传输.md`、`.commit/1caac21-raft-tcp-transport.md`、`.commit/984b230-send-queue.md`、`.commit/ca2d80d-raft-client-protocol.md`、UNP（Stevens）粘包/半关章节。
