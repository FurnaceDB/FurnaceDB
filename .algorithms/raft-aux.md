# Raft 辅助三件套：去重章与准入闸与传达室

> 一句话：解决“重试别重做、超大别进门、慢 peer 别堵门”——像前台去重章（Dedup）+ 安检准入闸（Admission）+ 有界传达室（SendQueue），源码在 `src/raft/raft_node.zig`（`dedupBegin/dedupFinish/dedupCancel/appendAndReplicate`）+ `src/raft/raft_net.zig`（`SendQueue.push/pop/close`）+ `src/raft/raft_types.zig`（`reserved_cmd_byte=0xFF`），落地见 `fba38b9/984b230/ca2d80d`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

酒店前台三件套：客人超时重问“刚才那单下了吗”（重试），前台翻登记簿——做完复印回执（`done` 回放）、正做着说稍等（`in_flight` 拒）、没见过才接单（`fresh`）；行李超大/带违禁品（超 `max_command_bytes`/首字节 `0xFF`）安检直接拦（`CommandTooLarge/ReservedCommand`），不让进大堂；传达室货架只摆 1024 件（64MB），满了扔最老的信保最新的——反正心跳天天有，旧信丢了新信照样续命，慢收件人拖不垮前台。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 无去重 | 超时重试→状态机 double-apply，钱扣两次 | `ca2d80d` `RequestID` 去重 + 重试安全转发 |
| 无准入 | 64MB 快照塞进日志，复制卡死 + 重启误判成员 | `fba38b9` 长度 + `0xFF` 禁头前置拒绝 |
| 无有界队列 | pump 持 I/O 阻塞，慢 peer 拖死全节点 | `984b230` pump/ sender 拆分 + 双 cap 背压 |
| 时钟数 tick | 沙盘与真网两套超时，混沌不可复现 | `62ab5c5` 墙钟 `now_ms` 统一死线 |

## 3 怎么做（步骤 + 图 + 代价表）

```
客户端重试 ──dedupBegin(id)──► fresh? 接单(in_flight) : in_flight? 拒 : done? 回放
                                    │
写入口 ──appendAndReplicate──► 超大? 拒 : 0xFF头? 拒 : append + 复制
                                    │
广播 ──pump 编码 + SendQueue.push──► 满? 丢最老保新 + 计数 : 入队唤 sender
                                    │
超时 ──tick(now_ms)──► 过死线? 选举/心跳 : 睡（沙盘传逻辑钟，真网传墙钟）
```

| 操作 | 复杂度/代价 |
|---|---|
| 去重查表 | O(1) Hash；内存 O(cap=4096) |
| 准入检查 | O(1) 长度 + 首字节 |
| 队列入/出 | O(1) 均摊；内存双 cap 有界 |
| 时钟推进 | 每 tick O(活节点) |

## 4 源码实现（以符号名为准）

- `src/raft/raft_node.zig: dedupBegin/dedupFinish/dedupCancel/completeClient`：`fresh` 必 resolve（完成 `finish`、同步拒绝 `cancel`）；`done` `clone` 回放；满表逐最老 done（in_flight 永不逐），全满 `TooManyPendingRequests` loud；abort 永不缓存。
- `src/raft/raft_node.zig: appendAndReplicate/appendConfEntry`：唯一写入口前置拒绝；`max_command_bytes` + `reserved_cmd_byte=0xFF` 双闸。
- `src/raft/raft_net.zig: SendQueue.push/pop/close/drain`：`push` 恒消费入参（closed/OOM 即释）；超限 `orderedRemove(0)` 丢最老；`pop` 信号量等待 + 空转防 missed-wakeup；`close` 幂等唤醒。
- `src/raft/raft_node.zig: tick(now_ms)/election_deadline_ms` + `raft_cluster.zig: Cluster.tick`：全死线比 `now_ms`，沙盘逻辑毫秒、真网墙钟毫秒同代码。
- `src/raft/raft_types.zig: reserved_cmd_byte` + `Config{dedup_capacity, send_queue_items/bytes, max_command_bytes}`：魔数与容量集中配置。
- 以符号名为准：搜 `dedupBegin`、`SendQueue.push`、`appendAndReplicate` 即到。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5/dcdba66` Raft 出生/加固：选主复制具雏形，无去重背压。
- `fba38b9` 准入控制：大命令 + 禁头 + 容量有界 + open-cleanup 修复。
- `62ab5c5` 墙钟选举：`tick(now_ms)` + 健全混沌 harness（种子矩阵可复现）。
- `984b230` 发送队列：pump 非阻塞 + sender 线程 + 丢老保新。
- `3b8f473` 成员单步：conf 条目与去重/队列正交（conf 也走同一写入口）。
- `ca2d80d` 客户端协议：TCP 客户端口 + `RequestID` + 重试转发会师。
- 以 git 为准：`git show fba38b9 --stat` + `git show 984b230 --stat` + `git show ca2d80d --stat`。

## 6 动手玩（3 个实验）

1. 去重回放：
```sh
zig test src/root.zig --test-filter "dedup"
# 同 id 发两次，第二次 requests_deduped+1，结果同第一次
```

2. 准入拒绝：
```sh
zig test src/root.zig --test-filter "admission"
# 超大命令 CommandTooLarge；0xFF 头 ReservedCommand，均不进日志
```

3. 背压丢老：
```sh
zig test src/root.zig --test-filter "send queue"
# 有界队列连推超限，看 dropped 计数 + 最新心跳仍可达
```

## 7 自测 3 问（含答案）

1. 问：`done` 回放为什么要 `clone`？
答：缓存的 Response  owned by 表，重放须给调用方独立拷贝，否则双 free/悬垂。所有权规则见 `completeClient` 注释。

2. 问：abort 为什么永不缓存？
答：abort 是“这次死了”，不是“结果定了”——缓存了重试即永远 abort。`cancel` 撕条 + 重试可再试。

3. 问：队列满为什么不阻塞 pump？
答：阻塞即慢 peer 拖死 leader。丢老保新 + 计数是 Raft 安全的（消息可再生），阻塞是全系统不安全的。

## 8 误区与扩展（3 误解纠正 + 读什么）

- **误解“去重=幂等所以状态机可随便重跑”**：错。去重保 at-most-once，幂等是状态机性质，两层都要对。
- **误解“准入是性能优化”**：错。它是正确性闸：超大进日志卡死复制，`0xFF` 进日志重启误判成员，都是致命。
- **误解“队列越大越稳”**：错。有界 + 丢老保新才稳；无界是内存炸弹，背压计数（dropped）才是运维眼睛。
- 下一步读什么：结构侧见 `.data-structures/raft-persist.md`（账本与表队列本体）→ 算法侧见 `.algorithms/raft.md`（选主复制主线）→ 手记见 `.commit/fba38b9-admission-control.md`、`.commit/984b230-send-queue.md`、`.commit/ca2d80d-raft-client-protocol.md`。
