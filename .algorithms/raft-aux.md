# 剧场入口的三道岗与一只挂钟：Raft 的去重、准入、背压与墙钟

> 一句话：把“重试别重做、巨包别进门、慢 peer 别堵门、超时看墙钟”四件事做成基础设施——`crates/furnacedb-raft/src/node.rs` 的 `DedupCache`/`Node::dedup_begin/complete_client/append_and_replicate`，`crates/furnacedb-raft/src/net.rs` 的 `SendQueue`/`dial_loop`，以及 `Config` 上的容量与毫秒参数。符号名为准。

## 1 生活比喻

想象一座热门剧场，入口有三道岗，头顶还挂着一只钟：

- **存根台账（去重）**：同一张票（`RequestId`）只能进一次。检票员翻台账：没见过就撕副券、把人放进场并记“进行中”（`in_flight`）；正在场里就告诉他“稍等，别重复进”（回 abort）；已经散场（`done`）就把上次的存根复印一份给他。**出错/中止的票不盖章**——把 abort 也记成完成，等于永久拉黑这张票，重试永远进不来。反过来，**未拿到新槽位的准入拒绝/角色拒绝**只回 abort，绝不取消别人正在用的 `in_flight` 或已完成的 `done` 槽位（否则同号重试会绕过原请求或丢掉可重放回执）。
- **身高与违禁品闸门（准入）**：单条命令超过 `max_command_bytes`（默认 8 MiB）直接拒收；首字节是 `0xFF` 也拒收，因为持久化层把 `0xFF` 当作“成员变更日志行”的魔数，用户命令若带这个头，重启后会被误读成人事令。
- **有界行李转盘（发送队列）**：每个对端一条独立转盘（`SendQueue`，默认 1024 件 / 64 MiB）。转盘满时丢**最老**的、留最新的——Raft 的 Append/心跳本就会重发，丢旧包只是多一轮；慢收件人最多把自己的转盘撑爆，不会让前台停在原地等它。
- **挂钟（墙钟定时）**：所有选举/心跳超时都是毫秒死线，对照 `tick(now_ms)` 传入的时间；沙盘传逻辑毫秒保证可复现，真网传 `wall_now_ms()`。拍数会被机器快慢扭曲，墙上时钟不会（只要 pump 按契约足够勤）。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 无去重 | 客户端超时重试 → 状态机重复扣款/重复写 | `ca2d80d`：`DedupCache`、同号重试、转发窗口 |
| 无准入 | 超大命令拖慢复制；`0xFF` 命令重启后变成员变更 | `fba38b9`：`CommandTooLarge`/`ReservedCommand` |
| 无字节预算 | 100 条 × 8 MiB 的 Append 信封不可控 | `fba38b9`：`max_append_bytes` 拆分，首条必发保进展 |
| pump 直接写 socket | 慢 peer 占锁/卡泵，全网心跳一起迟到 → 误选 | `984b230`：每 peer 队列 + sender 线程 |
| dial 持锁拨号 | 一个卡死的 SYN 冻住发送与成员同步 | Rust 移植：`dial_loop` 短锁取候选、锁外拨号 |
| 超时按 tick 数 | 调度抖动或 pump 间隔改变选举时机 | `62ab5c5`：`tick(now_ms)` 毫秒死线 |
| 队列无界或满队列阻塞 | 内存炸弹，或慢 peer 拖垮整个节点 | `SendQueue::push` 丢老保新并返回丢弃数 |

## 3 怎么做

```text
客户端重试 ──> dedup_begin(id)
   ├─ Fresh      : 插入 in_flight ──> 追加/复制 ──> complete_client
   │                                                ├─ 成功: dedup_finish(done, 回执)
   │                                                └─ 出错/中止: dedup_cancel(删条目)
   ├─ InFlight   : 返回 RequestInFlight；客户端端口映射成 Abort（可重试，保留原槽位）
   └─ Done(resp) : 克隆缓存回执直接重放（写返回原 index / 读直接回结果）

写入口 append_and_replicate(Some(cmd))
   ├─ len(cmd) > max_command_bytes      -> Err(CommandTooLarge)
   ├─ cmd.first() == Some(0xFF)         -> Err(ReservedCommand)
   └─ log.append + 落盘 -> replicate_to(peer)
        ├─ 条数上限 max_append_entries
        ├─ 字节预算 max_append_bytes（每条按 64B 开销估算，首条必发）
        └─ 更新 next_index 为“实际发出的前缀”，不跳号

广播 pump -> shared.send: encode_envelope -> peer.queue.push(bytes)
   └─ 满(条数或字节)且 len>1: pop_front 最老 + dropped 计数；closed 则直接释放
sender 线程: queue.pop -> write_frame(必要时 chunk_encode) -> 失败则关闭该 stream

tick(now_ms): 先 drain inbox 处理消息，再跑角色计时器
   Follower/Candidate: now_ms >= election_deadline_ms -> 竞选/重选
   Leader: now_ms - last_heartbeat_ms >= heartbeat_interval_ms -> 广播心跳
```

| 机制 | 关键参数 / 默认值 | 语义要点 |
|---|---|---|
| 去重缓存 | `dedup_capacity = 4096` | 满表只淘汰最早的 `done`；全是 `in_flight` 则报 `TooManyPendingRequests`；abort 不缓存 |
| 单条准入 | `max_command_bytes = 8 MiB` | 只在 `append_and_replicate(Some(_))` 前置检查；conf 条目走独立 `append_conf_entry` |
| Append 预算 | `max_append_entries = 100`，`max_append_bytes = 32 MiB` | 预算不得小于单条上限（`Config::validate`）；`ENTRY_OVERHEAD = 64` 为估算开销 |
| 发送队列 | `send_queue_items = 1024`，`send_queue_bytes = 64 MiB` | FIFO 保分片连续；至少留一件；`push` 返回被挤掉数量 |
| 网络资源 | `max_connections = 256`，`max_inbox_messages = 4096`，`max_reassembly_bytes = 256 MiB` | 连接/inbox/重组超限拒绝或丢弃并计数；peer/client 读超时防线程挂死 |
| 定时 | `tick_ms = 10`，选举 150–300ms，心跳 30ms | `min >= 3 * heartbeat`；快照重发 `snapshot_retry_ms = 30s` |

## 4 源码实现

去重逻辑集中在 `Node` 的私有 `DedupCache { map, order, capacity }`，状态机入口在 `propose`、`client_read`、`client_status`、`propose_conf_change` 与 `serve_client_request`（Status 也走 dedup，写入 `ResponseKind::Status` 并校验缓存类型，避免同 id 混用）。`complete_client` 是已拥有槽位的统一完成出口：先按 `ResponseKind::Err` 决定 `dedup_cancel` 还是 `dedup_finish`，再 `respond`；未拿到槽位的拒绝走 `reject_client`，只回 Abort 不碰缓存。所有权上缓存存的是拥有的 `Response`（含 `Vec<u8>` 数据），重放时 clone；所有操作返回 `Result`，无裸锁无全局状态。

```rust
enum DedupOutcome { Fresh, InFlight, Done(Response) }

fn dedup_begin(&mut self, id: RequestId) -> Result<DedupOutcome>;
fn complete_client(&mut self, reply_to: NodeId, id: RequestId, response: Response);

pub fn push(&self, b: Vec<u8>) -> usize;
pub fn pop(&self) -> Option<Vec<u8>>;
pub fn close(&self);
```

- **去重的三个出口**：`Fresh` 必须先落 `in_flight`，之后无论同步拒绝还是异步完成都要 resolve——`dedup_cancel` 删 `map` 与 `order`，`dedup_finish` 只改槽位并保存回执。`propose`/`propose_conf_change` 在追加或 `advance_commit` 失败时清 pending write 并 `dedup_cancel`；`abort_pending` 发出的 Abort 经 `complete_client` 释放自己拥有的槽位且不缓存；`serve_client_request` 的准入错误（`RequestInFlight`/`RequestIdReused`/`TooManyPendingRequests`/`CommandTooLarge`/`ReservedCommand`）、candidate/无主 follower 拒绝、以及 `abort_client` 都走 `reject_client`，只发 Abort，保留既有槽位。follower 的 `forwarded: HashMap<RequestId, i64>` 只做窗口中继，窗口为 `client_timeout_ms`，不在 follower 侧缓存结果。
- **准入的精确落点**：`append_and_replicate` 同时服务本地写、转发写、以及单节点测试入口，所以把闸门放在这里不会漏转发路径。返回值是 `Error::CommandTooLarge` / `Error::ReservedCommand`；`RESERVED_CMD_BYTE` 定义在 `types.rs`，与 `persist::CONF_MAGIC` 一致。`replicate_to` 先按 count 截出候选区间，再累计 `ENTRY_OVERHEAD + command.len()`，第一条无条件发送避免单条超预算时永远卡住；`next_index` 更新为实际发送后的 `idx`，拒绝响应再把进度回退或跳到 `reject_index`。
- **发送队列与线程**：`SendQueue` 内部是 `Mutex<QueueState { items: VecDeque<Vec<u8>>, bytes, closed }>` + `Condvar`，`push` 在 `closed` 时返回 1（调用方计入丢弃且输入立即释放），超限时从队头挤掉旧包直到满足条数/字节上限且至少保留一件。`sender_loop` 是单个 peer 出站流的唯一写者；失败时 `replace_stream` 只清掉“确实是自己写坏的那个 `Arc<TcpStream>`”，避免误伤并发重拨的新连接。`NetShared::send` 负责编码与入队；`NetNode::pump` 只做收件、tick、成员同步、发件入队与客户端应答投递，永不直接写 socket。
- **拨号不锁表**：`dial_loop` 先在短读锁内拍下到期候选（`(id, Arc<Peer>, addr)`），释放锁后逐个调用 `dial_fn`；连接成功后再回头确认 peer 仍在表里且未被关闭，再用指针相等防止旧连接覆盖新连接。单测 `dialer_does_not_hold_peers_lock_while_dialing` 用阻塞 dialer 证明 `has_peer` 立即返回。
- **时钟统一**：`Node::tick(now_ms)` 开头写 `self.now_ms = now_ms`，随后 `reset_election_timer` 用 `now_ms + rand_in[min,max)` 算死线；`Cluster::tick` 每轮把 `now_ms += config.tick_ms`，`NetNode::pump` 每次取 `wall_now_ms()`；`Config::for_tests` 的 40–80ms 只给确定性沙盘，回环 TCP 测试在 `net_test_config` 里另设 500–1000ms/50ms。
- **错误与不变量**：`Error::TooManyPendingRequests` 是大声拒绝而不是淘汰飞行中的请求；`RequestIdReused` 防止先用同一 id 做读/status 又拿它做写。`SendQueue` 丢弃只影响可再生产消息：心跳/追加靠重发、快照靠 `snapshot_retry_ms`、客户端应答靠同号重试与 leader 去重保证最终可完成。

## 5 在本仓库的演进

- **Zig 参考实现**：`fba38b9` 把单条上限、`0xFF` 保留头、Append 字节预算与 open 清理落地；`62ab5c5` 把 tick 计数换成 `tick(now_ms)` 墙钟死线并修 `waitApplied` 多数门；`984b230` 拆出 per-peer 队列与 sender 线程；`3b8f473` 让 conf 条目复用同一套写入口与传输同步；`ca2d80d` 补齐客户端端口与去重/重试闭环。
- **Rust 移植 `fbaf754`**：`DedupCache` 改为拥有 `Response` 的 `HashMap + Vec`，`SendQueue` 用 `Mutex + Condvar`，`Peer`/`NetShared` 以 `Arc` 共享并在 `NetNode::stop/close` 与 `Drop` 中收干净；配置校验集中在 `Config::validate`，错误从裸错误码统一为 typed `Error`。
- **去重槽位保持 `b458b05`**：修复 `serve_client_request` 在准入拒绝时误 `dedup_cancel` 的 bug（在途请求的同号重试会把原槽位删掉，导致后续重试可重复追加、已完成请求的缓存被清后同号跨 kind 重做）；同时让 candidate/无主 follower 与 `abort_client` 只 `reject_client` 不触碰缓存。
- **移植后修复**：`6a0ad94`解决墙钟回环测试继承了沙盘 40–80ms 选举钟的问题，并加 `propose_with_retry`/`read_on_leader_with_retry` 只重试临时 `NoLeader/Aborted`；`807fb27` 在 `on_message` 忽略非本地选民发来的 `Campaign`、投票时再检查候选人 membership，避免被移除节点靠高 term 扰动集群。

## 6 动手玩

```sh
# 去重/在途/满表/abort 不缓存
cargo test -p furnacedb-raft --lib node_dedup_inflight_capacity_and_abort_not_cached
# 单节点读写去重 + 准入
cargo test -p furnacedb-raft --lib node_single_node_write_read_dedup_and_admission
# 准入/角色拒绝保留 in-flight/done 槽位
cargo test -p furnacedb-raft --lib admission_rejections_preserve_inflight_and_cached_dedup_slots
cargo test -p furnacedb-raft --lib role_and_manual_aborts_preserve_completed_dedup_results
# 准入拒绝与精确上限
cargo test -p furnacedb-raft --lib cluster_rejects_oversized_and_reserved_commands
cargo test -p furnacedb-raft --lib cluster_admits_exactly_at_cap_commands
# Append 按字节预算拆分
cargo test -p furnacedb-raft --lib cluster_splits_batches_by_byte_budget
# 队列 FIFO/丢老/字节上限/close 语义
cargo test -p furnacedb-raft --lib net_send_queue_fifo_and_close_semantics
cargo test -p furnacedb-raft --lib net_send_queue_byte_cap_sheds_oldest
# 配置校验与墙钟选举
cargo test -p furnacedb-raft --lib node_open_config_validation
cargo test -p furnacedb-raft --lib node_election_campaign_vote_and_stepdown_rules
```

小实验（Rust 单元测试片段）：亲手看有界队列挤掉最老项，而最新项一定还在：

```rust
use furnacedb_raft::SendQueue;

let q = SendQueue::new(2, 1024);
assert_eq!(q.push(b"a".to_vec()), 0); // a
assert_eq!(q.push(b"b".to_vec()), 0); // a, b
assert_eq!(q.push(b"c".to_vec()), 1); // 挤掉 a -> b, c
q.close();                            // 关闭后 pop 排空再返回 None
assert_eq!(q.pop().unwrap(), b"b");
assert_eq!(q.pop().unwrap(), b"c");
assert!(q.pop().is_none());
```

## 7 自测 3 问

<details><summary>1. 为什么 `in_flight` 的重试不静默丢弃，而要显式回 abort？</summary>客户端端口等待应答的线程有 `client_timeout_ms` 预算；静默丢弃会让它白等到超时。立即回 Abort 让客户端用同一 id 重试，而原请求仍继续在 leader 执行；完成后缓存结果，重试即可拿到回执。底层 `propose` 直接调用者则收到 `RequestInFlight` 错误。</details>
<details><summary>2. 为什么发送队列敢丢最老的包？丢了会不会破坏 Raft 安全？</summary>队列里的包只负责“尽快送达”，不承担唯一持久化：Append/心跳会因进度或定时重发，快照有 `snapshot_retry_ms`，客户端应答由同号重试 + leader 去重兜底。已提交语义由日志落盘和多数派提交保证，重复/丢失单次传输不会让已提交条目被改写。</details>
<details><summary>3. `tick` 为什么必须接收 `now_ms` 而不是自己读时钟？</summary>同一套 `Node` 代码要同时服务确定性沙盘与真实 TCP：沙盘传入可控逻辑毫秒，保证同种子同结果；真网传 `wall_now_ms()`。把时间作为参数也避免节点内部隐式依赖系统时钟，测试可精确推进死线。</details>

## 8 误区与扩展

- **误解“去重 = 状态机幂等”**：错。去重保证同一 leader 任期内同号请求 at-most-once；状态机自身的幂等性是另一层保障（重放、崩溃恢复），两者都要成立。去重表在内存中，换主即失效。
- **误解“准入只是性能优化”**：错。它是正确性闸：`0xFF` 首字节若进入日志，重启后会被持久化层解释成成员变更魔数；巨包会拖垮复制与内存。它必须放在所有写路径汇合处 `append_and_replicate`。
- **误解“发送队列越大越稳”**：错。无界队列是内存炸弹；有界 + 丢老保新 + `dropped` 计数才能把慢 peer 隔离在自家队列内（以及运维可观测的背压信号）。
- **误解“abort 缓存起来能省重算”**：错。abort 是“这一次没成”（换主/在途/超时），不是终态；缓存它会毒化该 `RequestId`，后续重试永远失败。
- 继续读：主线 `raft.md`；结构侧 `../.data-structures/raft-persist.md`、`../.data-structures/raft-log.md`；传输侧 `tcp-codec.md`；手记 `../.commit/fba38b9-admission-control.md`、`../.commit/62ab5c5-wall-clock-timing.md`、`../.commit/984b230-send-queue.md`、`../.commit/ca2d80d-raft-client-protocol.md`、`../.commit/6a0ad94-net-test-timing.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
