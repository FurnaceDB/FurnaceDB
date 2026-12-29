# 三艘夜航船共记一本航海日志：Raft 的选主、复制与成员变更

> 一句话：让多台机器对同一本日志达成共识——选船长、多数派抄录、墙上时钟续约、快照连同花名册整柜搬迁、前台去重接单；主实现见 `crates/furnacedb-raft/src/node.rs`（`Node`）、`crates/furnacedb-raft/src/log.rs`（`RaftLog`）、`crates/furnacedb-raft/src/persist.rs`、`crates/furnacedb-raft/src/cluster.rs`（确定性 `Cluster`）与 `crates/furnacedb-raft/src/net.rs`（真实 TCP）。符号名为准。

## 1 生活比喻

三艘夜航船在大雾里共用一本航海日志，岸上还有一座调度码头：

- **选船长**：每艘船都看自己的墙钟。跟随者的选举闹钟（`election_deadline_ms`）一响，就升任候选船长、把届号（term）加一、投自己一票并向同伴拉票；拿到多数票（3 艘船要 2 票）就上任。任期只增不减，听到更大届号立刻认新朝。
- **抄日志**：船长把新命令写在日志下一页（index），盖上当前届号章，抄给所有船员；**过半船员落盘回执**才算“已提交”（commit），随后各自把已提交页誊进正式账本（apply 到 `FurnaceStateMachine`）。上任第一件事先写一页空白页（noop），宣告“这一届的账从这里开始”。
- **续命与读**：船长按心跳间隔发“我还活着”，顺带带上已提交位置。读者要最新数据，不能随手翻某艘船的旧页，要走 `ReadIndex` 问船长“你还是过半承认的船长吗、这一页提交了吗”，确认后才读本地状态机。
- **换船员**：要加/减一名投票船员，船长把“人事令”（`Entry.conf`）抄进日志，过半抄到即生效；落队太久的船直接收“整柜快照”，快照里夹着当时的**船员花名册**（voters + `voters_index`），装柜即换册，不会被旧名册拖回旧时代。
- **码头前台**：客户端不必认识船长，连任意一艘船的客户端端口即可；跟随者把单子转给船长，单子带唯一 `RequestId`。同一张单子重递，船长查去重登记簿：正在做就回“稍后再试”（abort，但不擦掉原登记），做完了直接复印上次回执；未拿到槽位的拒绝同样只回 abort。

## 2 为什么需要它

单机 LSM 再稳，机器一断电就归零；多机各自为政，又会脑裂出两个“船长”，把同一个 index 写成两种内容。Raft 把“选主、复制、提交、成员、客户端重试”收进一个可测试的状态机，本仓库还刻意把它拆成两层：单线程、传输无关的 `Node`，加可替换的沙盘/真网驱动器。

| 不做 | 后果 | 对应实现 / 提交 |
|---|---|---|
| 无多数派投票 | 脑裂双主，同 index 不同内容 | `Node::start_election/check_election_won`，`6dddbe5`、`f74f507` 修正偶数集群下中位数 |
| 无任期与投票约束 | 旧主诈尸、重复投票、过期拉票扰动 | `Node::on_message` 任期门 + `807fb27` 拒绝非 voter 的 `Campaign` |
| 日志只在内存 | 重启丢未应用条目，状态机分叉 | `persist.rs` + `Node::open` 恢复，`6dddbe5` |
| 时间按 tick 计数 | 慢机器拍长不均，选举/心跳漂移 | `62ab5c5` 改墙钟毫秒 `tick(now_ms)` |
| 无准入/背压 | 巨包拖死复制，慢 peer 拖垮心跳 | `fba38b9`、`984b230`，见 `raft-aux.md` 与 `tcp-codec.md` |
| 成员静态 | 扩缩容只能停机改配置 | `3b8f473` 单步 conf 变更 + 快照携带选民 |
| 应答可丢、重试重做 | 客户端超时后重复执行 | `ca2d80d` 客户端端口 + 去重缓存 + 同号重试 |
| 快照安装遗留旧尾 | 重启加载幽灵条目或报 `Corruption` | `fbaf754` Rust 移植修复，回归测试钉死 |

## 3 怎么做

选主（墙上时钟毫秒死线，随机区间防活锁）：

```text
Follower --now_ms >= election_deadline--> Candidate(term+1, 投自己)
  ├─ 票数 >= majority() ----------------> Leader(写 noop + 立刻广播心跳)
  ├─ 收到更高 term ---------------------> Follower(step_down，落盘新 hard state)
  └─ 超时未当选 -------------------------> 重新拉票(term+1)
Leader/Follower 收到同 term 的合法 leader 声明(Heartbeat/Append/Snapshot) 均退位跟随
```

复制、提交与读：

```text
client ──> leader.propose(cmd, reply_to, id)
  ├─ dedup_begin(id): fresh 接单 / in_flight 回 abort / done 重放旧回执
  ├─ append_and_replicate: 准入检查 -> log.append -> 写盘 -> 发给每个 peer
  ├─ 登记 pending_writes[index]（必须先于推进提交，防同步提交抢跑）
  └─ advance_commit: 本节点 last_index 与各 peer match_index 排序取“下中位数”
       且该条 term == 当前 term -> log.commit + save_commit -> apply_committed
follower 收 Append: 校验 base -> RaftLog::splice 对账 -> 落盘改写后缀 -> 回 match
```

成员变更与快照：

```text
propose_conf_change(Add|Remove)  // leader only；一次只允许一个未应用 conf
  -> append_conf_entry -> 复制 -> 过半提交 -> 每个节点 apply_conf_change
       -> 改 voter_addrs/rebuild_peers -> 先 save_voters -> 再修 leader progress
       -> 候选人票数清零；leader 移除自己则立即退位
快照: maybe_snapshot -> take_snapshot + voters + voters_index 落盘 -> compact + 删旧日志行
安装: follower 校验成员/term -> 保存快照 -> 清内存日志 -> 删除旧后缀到 max(old_last, last_index)
      -> install_snapshot -> 若 voters_index 不旧于本地则采纳选民并落盘
```

| 操作 | 代价 / 语义 |
|---|---|
| 选主 | O(节点数) 消息；选举超时 `[min,max)` 随机毫秒，心跳默认 30ms |
| 写复制 | 多数派一次往返；`max_append_bytes` 按条数 + 字节预算分批 |
| 读（ReadIndex） | 一次 `Read`/`ReadResponse` 多数确认 + 本地上线检查，不落日志 |
| 快照 | 已应用前缀整柜传输，带选民表；未确认时按 `snapshot_retry_ms` 重发 |
| 成员变更 | 一条日志条目；`ConfChangeInFlight` 保证单步串行 |
| 客户端重试 | 去重表 O(1) 查；容量 4096 默认，满表只淘汰已完成项 |

## 4 源码实现

`Node::open` 的成员来源有优先级：先读持久化选民 `load_voters`，没有才用静态 `peers` 参数；随后恢复 hard state、快照 base、`base_index+1` 起的连续日志（校验 index 连续、term 非减、commit 不超 last），同步 `log.commit_index` 并重放已提交未应用条目。所有权上，`Node` 持有 `Arc<dyn StateMachine>` 与 `Arc<dyn KvStore>`，不负责关闭它们；所有失败路径返回 typed `Error` + `Result<T>`，不 panic。

```rust
pub fn tick(&mut self, now_ms: i64) -> Result<()>;
pub fn propose(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<Index>;
pub fn propose_conf_change(
    &mut self, op: ConfOp, node: NodeId, addr: &[u8], reply_to: NodeId, id: RequestId,
) -> Result<Index>;
pub fn client_read(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<()>;
```

- **配置与墙钟**：`Config::validate` 强制 `max > min`、`min >= 3 * heartbeat`、`max_append_bytes >= max_command_bytes`、`snapshot_retry_ms/dedup_capacity/client_timeout_ms > 0`，以及 `send_queue_*/max_connections/max_inbox_messages/max_reassembly_bytes > 0`。`for_tests()` 用 40–80ms 选举、10ms 心跳、关闭自动快照；生产默认 150–300ms / 30ms。
- **选举与投票**：`on_message` 对 `Campaign` 在任期比较**之前**忽略发送者不在本地 `voter_addrs` 的信封（`807fb27`）；普通 Append/Heartbeat/客户端转发不受影响。`on_follower_message` 的 grant 再查 `is_voter() && candidate_is_voter && vote_ok && up_to_date`；`tick` 中非选民不竞选、`check_election_won` 禁止被移除者凭旧票当选。`start_election` 落盘 hard state，`become_leader` 立刻追 noop 并广播心跳。
- **提交与读**：`advance_commit` 取排序后的 `(len-1)/2` 位置（下中位数，偶数集群不会单主提交），且只提交当前 term 的条目；提交后 `save_commit` 再 apply。`advance_reads` 用同样多数法确认 `read_seq`，并要求 `commit_term == self.term && applied_index >= commit_index` 才调 `sm.read`。
- **成员与快照**：`apply_conf_change` 按 `index <= voters_index` 幂等跳过，先 `save_voters` 再修 `LeaderState.progress`；`apply_committed` 在应用 conf 前先取出 `pending_writes`，避免自移除退位后丢失应答。快照安装记录 `old_last = log.last_index()`，清理 `old_base+1..max(old_last, s.last_index)` 的持久化后缀，修复了 Rust 移植中发现的“旧尾复活/重启 `Corruption`”回归；`maybe_snapshot` 保存 `voters` 与 `voters_index` 后再 compact 并删除旧日志行。
- **客户端协议**：`DedupCache`（`map + order + capacity`）由 `dedup_begin/dedup_finish/dedup_cancel/complete_client` 维护；`ResponseKind::Err`（含 Abort）永不缓存；未拿到新槽位的准入/角色拒绝走 `reject_client` 只回 Abort，不取消既有 `in_flight`/`done` 槽位；`client_status` 与 `propose_conf_change` 也纳入去重并检查缓存响应 kind。`Node::open` 校验 `voters_index <= log.last_index`、`commit.index` 位于 `[base,last]`、`commit term` 一致、`log.base_index <= sm_applied <= commit`，缺 voters key 时采纳快照内嵌 voters，同 index 不一致则 `Corruption`。follower 只做无状态中继，按 `client_timeout_ms` 窗口抑制重发，`ClientRequest/ClientResponse` 豁免任期门；应答按 `reply_to` 回到经手节点。
- **沙盘与指标**：`Cluster` 每节点打开真实目录下的 `kv::DB`，`tick` 推进逻辑钟并投递 outbox，`kill/restart/isolate/heal` 可复现故障；`RaftMetrics` 记录选举、心跳、append、快照、apply、ReadIndex、abort 与去重次数。

## 5 在本仓库的演进

- **Zig 参考实现时代**：`6dddbe5` 以 toydb 为骨架落齐 log/node/message/cluster/persist/store；`dcdba66` 收紧应答路由、同 term 竞选快速拒绝与快照重启覆盖；`f74f507` 把 quorum 改为下中位数并修存储安全。
- **可观测与真网**：`723bf33` 加 metrics；`d5c22dd` 加 seeded 混沌收敛；`1caac21` 落 TCP 传输；`fba38b9` 加准入与字节预算；`62ab5c5` 改墙钟毫秒并修 `waitApplied` 多数门；`984b230` 加每 peer 发送队列；`3b8f473` 加单步成员变更与快照携带选民；`ca2d80d` 加客户端端口、转发与去重。
- **Rust 完整移植**：`fbaf754` 拆成 7 个 crate，`Node` 改为拥有 `Arc` 状态机/存储、`Result` 错误与 `Drop` 清理；移植中修复了快照安装遗留持久化日志后缀（回归测试 `snapshot_install_discards_stale_persisted_suffix`）。
- **移植后加固**：`6a0ad94`把回环 TCP 测试的选举窗放宽到 500–1000ms 并加临时错误重试；`807fb27` 忽略非 voter 的 Campaign 并在投票时检查候选人成员身份，双保险挡住被移除节点的过期竞选。

## 6 动手玩

```sh
# 沙盘三节点选主、复制与读
cargo test -p furnacedb-raft --lib cluster_three_nodes_elect_one_leader
cargo test -p furnacedb-raft --lib cluster_replicates_to_all_nodes
cargo test -p furnacedb-raft --lib cluster_linearizable_reads_see_committed_writes

# 成员变更、快照携带选民、自移除交接
cargo test -p furnacedb-raft --lib cluster_conf_change_adds_voter_end_to_end
cargo test -p furnacedb-raft --lib cluster_snapshot_install_carries_membership
cargo test -p furnacedb-raft --lib cluster_leader_removing_itself_hands_off

# 调度回归与混沌
cargo test -p furnacedb-raft --lib snapshot_install_discards_stale_persisted_suffix
cargo test -p furnacedb-raft --lib removed_node_never_votes_or_campaigns
cargo test -p furnacedb-raft --lib cluster_chaos_converges_with_metrics
```

小实验（放进 `#[test]` 即可用 `cargo test -p furnacedb-raft --lib` 跑）：开 3 节点沙盘，选主后写一个键，杀主、等新主、重启旧主，观察已提交值仍在：

```rust
use furnacedb_raft::{encode_get, encode_set, Cluster, Config};
let dir = std::env::temp_dir().join("raft-lab");
let _ = std::fs::remove_dir_all(&dir);
let mut c = Cluster::open(&dir, 3, Config::for_tests(), 7).unwrap();
let leader = c.run_until_leader(200).unwrap();
let p = c.propose(&encode_set(b"k", b"v")).unwrap();
c.wait_committed(p.index, 100).unwrap();
c.wait_applied(p.index, 100).unwrap();
c.kill(leader).unwrap();
let next = c.run_until_leader(200).unwrap();
assert_ne!(next, leader);
assert!(c.read_on_leader(&encode_get(b"k"), 100).is_ok());
```

## 7 自测 3 问

<details><summary>1. 为什么提交必须等多数派回执，而不是等所有节点？</summary>多数派保证任意两个多数集合必有交集，因此新选出的 leader 一定见过已提交条目；全等会把可用性绑在最慢节点上。偶数节点用下中位数，2 节点集群必须两台都在。</details>
<details><summary>2. 上任 leader 为什么要先写一条 noop？</summary>Raft 只允许直接提交当前 term 的条目。新任 leader 通过复制并提交一条本 term 的 noop，把此前 term 的历史条目间接带到已提交水位，同时确认自己的日志已对齐。</details>
<details><summary>3. 已移除节点为什么还在拉票，却当选不了？</summary>`tick` 和 `check_election_won` 都检查 `is_voter()`；其他节点在 `on_message` 直接忽略非本地选民的 `Campaign`（在其 term 触发 `step_down` 之前），投票时还再查候选人是否属于本地选民。它可能空转并自增 term，但无法扰动集群。真正要停止它仍需运维下线，因为 leader 已不再给它发消息。</details>

## 8 误区与扩展

- **误解“term 大就代表数据新”**：错。投票还要比较 `(last_term, last_index)` 的 up-to-date 关系；term 只保证任期编号单调，不保证日志齐全。
- **误解“多数派在线就一定能写”**：错。多数派在线还需选出单 leader；选举期 `propose` 返回 `NoLeader`/`NotLeader`，客户端应带同一 `RequestId` 重试。
- **误解“客户端重试跨换主也绝对幂等”**：错。去重表在 leader 内存里，换主即丢；本仓保证同一 leader 任期内 at-most-once，跨任期精确一次需要把会话复制进状态机，仍是 P1 边界。
- **误解“被移除节点会自动收到通知并安静退出”**：错。移除提交后 leader 不再复制给它，它可能停在旧配置；`807fb27` 只保证它无法竞选或骗票，运维仍需停止该进程。
- 继续读：结构侧 `../.data-structures/raft-log.md`、`../.data-structures/raft-persist.md`；算法侧 `raft-aux.md`、`tcp-codec.md`；故事版 `../docs/09-Raft-选馆长抄书.md`、`../docs/13-Raft深水区-日志与沙盘.md`；手记 `../.commit/6dddbe5-raft-consensus.md`、`../.commit/dcdba66-raft-harden.md`、`../.commit/3b8f473-raft-membership.md`、`../.commit/ca2d80d-raft-client-protocol.md`、`../.commit/62ab5c5-wall-clock-timing.md`、`../.commit/984b230-send-queue.md`、`../.commit/fbaf754-rust-port.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`、`../.commit/6a0ad94-net-test-timing.md`。
