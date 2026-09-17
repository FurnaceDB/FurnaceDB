# TCP 线格式编解码与 teardown：信封与挂电话礼仪

> 一句话：解决“Raft 包在真网上怎么封、怎么拆、怎么好聚好散”——像寄信：u32 长度+载荷，64MB 封顶，双表跟踪连接，自拨号唤醒 accept；源码 `src/raft/raft_codec.zig:encode/decode/version/max_frame_bytes` + `src/raft/raft_net.zig:NetNode/NetCluster`，见 `1caac21/fd1e46e`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

沙盘里传纸条（Envelope）靠手递，真网靠邮局（TCP）：

- **封信**：信纸（载荷）装信封，封面写“内有 N 页”（u32 长度前缀），邮局只认 1 版邮票（`version=1`），超 64MB 的包裹拒收。
- **拆信**：先看页数 N，再数够 N 页才拆，少一页就等，多一页就是下封的——绝不“估摸着拆”。
- **挂电话礼仪（teardown 四仗）**：谁先挂、半关怎么办、自拨号会不会把自己叫醒、对端 kill 后重连残留谁清——都要演练。另有“自拨号唤醒 accept”：单测里自己连自己，把 accept 线程踢醒，避免死等。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无长度前缀 | TCP 粘包/半包分不清，解码错位 | `1caac21` u32 长度 + 载荷线格式 |
| 无封顶/版本 | 脏水骗大分配、旧版乱入 | `1caac21` 64MB 封顶 + version=1，未知即腐 |
| 连接不跟踪 | 泄漏 fd、kill 后僵尸连接 | `1caac21` 双表跟踪 + teardown 四仗 |
| accept 死等 | 单测 hangs，CI 随机卡死 | `1caac21` 自拨号唤醒 accept + `shutdown both` |

## 3 怎么做（步骤 + 图 + 代价表）

编码：

```
Envelope → encode → [u32 len][payload(version+type+term+...)]
  → send 全写循环（short write 重试）
```

解码：

```
先读 4B len → 校验 ≤ max_frame_bytes(64MB) → 读满 len → decode
  → version!=1 → Corruption → 断连
  → 尾多/少一字节 → Corruption/等包
```

teardown：

```
stop → shutdown(both) → 关读写 → 清双表 → join 线程
kill → 模拟对端消失 → pumpAll 跳过 dead → restart 重建
```

| 项 | 取值 | 说明 |
|---|---|---|
| 长度头 | u32 小端（以 decode 为准） | 粘包/半包唯一依据 |
| `max_frame_bytes` | 64MB | 防脏长度骗分配 |
| `version` | 1 | 升级靠显式版本，不猜 |
| 双表 | peer→conn + conn→peer（以符号名为准） | 双向可查可清 |
| 自拨号 | connect(self) 唤醒 accept | 测 teardown 不 hangs |

## 4 源码实现（以符号名为准）

- `src/raft/raft_codec.zig`：`version`（约 26）、`max_frame_bytes`（约 31）、`Envelope/Message/Request/Response/Entry` 别名（约 20–24）、`encode`（约 284）、`decode`（约 296）。
- `src/raft/raft_net.zig`：`Inbox.push/drain`、`NetNode.open/start/stop/close/pump`（约 152–434）、`NetCluster.open/close/pumpAll/leader/runUntilLeader/propose/waitCommitted/waitApplied/readOnLeader/kill/restart`（约 506–731）。
- `src/raft/raft_message.zig` 心跳/提交语义、`src/raft/raft_types.zig` 任期/索引类型；双表与 `shutdown both` 在 `NetNode.stop/close` 内（以符号名检索为准）。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5` raft consensus…：先沙盘 `Cluster.tick`，无真网。
- `1caac21` real network transport…：wire codec + 回环 TCP mesh + e2e（核心）。
- `a1a2f20` meta: design note…：补手记占位。
- `fd1e46e` meta: relocate…：手记搬 `.commit`，用户文档进 `docs/23`。
- `557cf3a` docs handbook…：`docs/23-真网络-TCP传输.md` 落地。
- `4db914b` crash evidence…：真进程 kill 语义与 teardown 互证。

## 6 动手玩（3 个实验）

1. 编解码往返 + 脏包：
```sh
zig test src/raft/raft_codec.zig
zig test src/hostile_test.zig
```

2. 回环三节点选主：
```sh
zig test src/raft/raft_net.zig
# 看 runUntilLeader → propose → waitApplied 全绿
```

3. teardown 不 hangs：
```sh
zig test src/raft/raft_net.zig -- --test-filter teardown
# 或 kill/restart 用例，观察 fd 无泄漏（zig test 自带泄漏检查）
```

## 7 自测 3 问（含答案）

1. 问：为什么长度头用定长 u32 而不用 varint？
答：定长让“先读头再读体”分支最简，半包判断 O(1)；varint 头自身还会被截断，复杂度翻倍。

2. 问：64MB 封顶会误伤正常包吗？
答：不会。Raft 单包（日志条目/快照分片）远小于此；超了只可能是脏水或配错，直接断连是对的。

3. 问：自拨号唤醒 accept 是什么黑魔法？
答：accept 阻塞时关 socket 未必立即返回；自己连自己一次，accept 必被唤醒一次，可干净退出。测试必备。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“TCP 保消息边界”：错。TCP 只保字节流，边界靠长度头；以为 `send` 一次对 `recv` 一次必错。
- 误解“close 就行不用 shutdown”：错。半关/残留数据要 `shutdown(both)` + 双表清理，否则对端读到 RST/旧数据。
- 误解“真网过了沙盘可删”：错。沙盘快且确定，回归主力仍是 `Cluster.tick`；真网是补充。
- 读什么：`docs/23-真网络-TCP传输.md`、`.commit/1caac21-raft-tcp-transport.md`、UNP（Stevens）粘包/半关章节。
