# Raft 持久化：任期账本与去重前台

> 一句话：它是“掉电不失忆”的任期账本（HardState/日志/快照/选民）+ “重试不重做”的前台登记簿（Dedup 表）+ “送信不堵门”的传达室队列（SendQueue），像酒店前台账本+去重章+传达室货架，源码在 `src/raft/raft_persist.zig`（`prefix/HardState/Snapshot`）+ `src/raft/raft_store.zig`（`FurnaceStateMachine`）+ `src/raft/raft_node.zig`（`dedupBegin/dedupFinish/dedupCancel`）+ `src/raft/raft_net.zig`（`SendQueue`）。（行号漂移，以符号名为准）

## 1 生活比喻

酒店前台三件套：账本记“本届店长是谁（term）、投了谁（voted_for）、客单到几号（commit/log/snap/voters）”，掉电重开照账本续干；去重章防客人重复下单——同单号重试直接复印上次回执（`done` 回放），正做着的告诉你“稍等”（`in_flight`），从没见过的才接单（`fresh`）；传达室货架有界（1024 件/64MB），满了扔最老的保最新的——心跳/append 本就可再生，旧信丢了新信照样续命。

## 2 为什么需要它

没有账本，重启即失忆（任期回退→双主）；没有去重，重试即重做（客户端超时重发→状态机 double-apply）；没有有界队列，慢 peer 拖垮全节点（无界内存胀爆）。对应 commit：`6dddbe5` 账本出生，`fba38b9` 准入+容量，`984b230` 发送队列，`ca2d80d` 客户端协议会师。

## 3 长什么样

```
\x00__raft__/hs            term u64LE + voted u8 + voted_for u64
\x00__raft__/commit        index + term
\x00__raft__/log/<20位>    term + command（空=noop）或 term + 0xFF + conf
\x00__raft__/snap          last_index + last_term + len + data [+选民段]
\x00__raft__/voters        voters_index + 选民段
Dedup{ map: id->in_flight/done, order: []id, capacity=4096 }
SendQueue{ items: []bytes, bytes, max_items=1024, max_bytes=64MB, closed }
```

| 操作 | 语义 | 代价 |
|---|---|---|
| 落账本 | 任期/投票/日志/快照原子写 KvStore | O(payload) |
| `dedupBegin` | fresh 接单 / in_flight 拒 / done 回放 | O(1) Hash |
| 满表 | 淘汰最老 done（in_flight 永不逐）；全满报 `TooManyPending` | O(cap) 最坏 |
| `SendQueue.push` | 有界入队，超限丢最老保新，closed/OOM 即释 | O(1) 均摊 |
| `pop/close/drain` | 阻塞取；关后排空即退 | O(1) |

不变量：`0x00` 前缀隔离用户键；`0xFF` 首字节是 conf 魔数（用户命令禁此头）；`log/<20位>` 字典序即索引序；abort 永不缓存（重试可再试）。

## 4 源码实现

- `src/raft/raft_persist.zig: prefix/HardState/Snapshot/writeLogEntry/saveCommit/saveSnapshot`：键布局 + 字典序日志 + 快照自带选民（follower 装快照不丢配置）。
- `src/raft/raft_store.zig: FurnaceStateMachine/applied_index`：复制 op 落 KV 的确定性状态机，applied 随批次原子落盘，崩溃重放幂等。
- `src/raft/raft_node.zig: dedupBegin/dedupFinish/dedupCancel/completeClient`：`fresh` 插 in_flight（调用方必 resolve）、`done` clone 回放、`cancel` 同步拒绝不缓存；`metrics.requests_deduped` 计数。
- `src/raft/raft_net.zig: SendQueue.push/pop/close/drain`：pump 只编码入队，sender 线程出队写 socket；满丢最老 + 计数；`close` 后入队即释防泄漏。
- 以符号名为准：搜 `HardState`、`dedupBegin`、`SendQueue.push` 即到。

## 5 在本仓库的演进

- `6dddbe5` Raft 出生：日志 + 账本 + 状态机三件套。
- `fba38b9` 准入控制：`max_command_bytes` + `0xFF` 禁头 + `dedup_capacity` 有界，写入口前置拒绝。
- `984b230` 发送队列：pump/ sender 拆分，非阻塞泵 + 有界背压。
- `3b8f473` 成员变更：conf 条目 + voters 落盘 + `voters_index` 单调防快照回退。
- `ca2d80d` 客户端协议：TCP 客户端口 + `RequestID` 去重 + 重试安全转发会师。
- 以 git 为准：`git show 984b230 --stat` 看队列拆分；`git show ca2d80d --stat` 看客户端协议。

## 6 动手玩

实验 1——账本隔离：`get("\x00__raft__/hs")` 与用户键互不可见，改用户前缀扫不到账本。

实验 2——去重回放：同 `RequestID` 发两次写，第二次命中 `done` 直接回 `index`，`requests_deduped` +1。

实验 3——队列背压：`SendQueue.init(3,1MB)` 连推 5 包，看丢最老计数 + 最新心跳仍可达。

## 7 自测3问

1. 快照为什么自带选民？
   <details><summary>答案</summary>Follower 装快照时可能已 compact 掉产生选民的 conf 条目，不带就永远拿旧配置。用 `voters_index` 防回退。</details>

2. 满表为什么不逐 in_flight？
   <details><summary>答案</summary>逐了就是 double-apply：活请求的结果还没落，去重章一撕重试即重做。全满 loud 报 `TooManyPending`，绝不静默双做。</details>

3. 队列满为什么丢最老保最新？
   <details><summary>答案</summary>Raft 消息可再生：最新心跳/append supersede 旧的。保旧丢新才是反的——旧任期消息留着只会添乱。</details>

## 8 误区与扩展

- 误区 1：“持久化即写盘”→ 纠正：落哪（KvStore 前缀隔离）、何序（字典序即索引序）、何原子（applied 随批次）三件套才是全貌。
- 误区 2：“去重即幂等”→ 纠正：去重保 at-most-once（重试不重做），幂等是状态机重放性质，两层叠加才对。
- 误区 3：“队列越大越好”→ 纠正：有界 + 丢老保新才是背压；无界队列是内存炸弹，慢 peer 会拖死快 peer。
- 下一步：读 `.data-structures/raft-log.md`（内存镜像）→ `.algorithms/raft.md`（选主复制）→ `.algorithms/raft-aux.md`（去重准入背压算法侧）→ `docs/13-Raft深水区-日志与沙盘.md`。
