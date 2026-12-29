# 档案馆的保险柜、取件码与发件筐：Raft 持久化、状态机落盘、去重台账与有界队列

> 一句话：它是“掉电不失忆”的任期账本（`HardState`/日志行/`commit`/`snapshot`/`voters`/`applied`）+ “重试不重做”的前台取件码（`DedupCache`）+ “慢 peer 只堵自己”的发件筐（`SendQueue`）；源码 `crates/furnacedb-raft/src/persist.rs`、`store.rs`、`node.rs`、`net.rs`，底层走 `crates/furnacedb-kv/src/kvstore.rs:KvStore` 窄接口。符号名为准。

## 1 生活比喻

酒店档案馆前台有四样东西：

- **保险柜（持久化 Raft 账本）**：所有键都放在 `\x00__raft__/` 保留前缀下，和用户数据物理隔离。`hs` 记“这届馆长是谁（term）、投了谁（voted_for）”；`log/<20 位数字>` 按字典序即 index 序排好每一页日志（`term ++ 载荷`）；`commit` 记提交水位；`snap` 是整柜状态机快照，末尾还夹着当时的**现行选民花名册**（voters + `voters_index`）；`voters` 单独存最近一次成员变更结果；`applied` 由状态机保存，和每次用户写在同一批原子提交里。
- **账本页的暗号**：日志行值的前 8 字节是 term，后面为空表示空白页（noop）；如果紧跟的第一个载荷字节是 `0xFF`（`CONF_MAGIC`），后面是严格编码的 `ConfChange`；否则整段是用户命令。用户命令禁止以 `0xFF` 开头（准入层 `RESERVED_CMD_BYTE`），所以不会和人事令混淆。为了兼容历史字节，内存里 `Some(Vec::new())` 的空命令与 noop 在落盘时同形，重放按 noop 解码（测试 `log_value_preserves_noop_and_empty_command_legacy_bytes`）。
- **取件码台账（`DedupCache`）**：前台按 `RequestId` 记一页：`in_flight`（正在做，重试回 abort/RequestInFlight）、`done`（已完成，重放克隆的 `Response`）；满表只淘汰最老的 `done`，若全是 `in_flight` 则 `TooManyPendingRequests`；错误/中止永不缓存。它只在当前 leader 内存里，掉电/换主即失（诚实边界）。
- **发件筐（`SendQueue`）**：每个对端一个 `Mutex<VecDeque<Vec<u8>>>` + `Condvar`，双上限按条数（默认 1024）和字节（默认 64 MiB）约束；满了从**队头**挤掉最老包并返回丢弃数，至少留一件；关闭后 `push` 立即释放返回 1，`pop` 排空后返回 `None`。`pump` 只编码入队，专属 sender 线程慢慢写 socket。
- **状态机（`FurnaceStateMachine`）**：把已提交的 SET/DEL/GET 命令应用到真实 KV，每次 apply 把用户变更与 `\x00__raft__/applied` 放进同一个 `KvStore::apply` 批次；快照镜像只含用户键，安装时先完整校验（拒绝夹带 Raft 控制键或尾赘字节）再一把删旧用户键、写新像、写 applied。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 不落 hard state | 重启 term 回退/重复投票 -> 双主风险 | `6dddbe5`：`save_hard_state/load_hard_state` |
| 日志行无保留前缀/键不补零 | 日志和用户键冲突；字典序不等于 index 序 | `PREFIX = b"\x00__raft__/"`、`log/{index:020}` |
| conf 行无魔数 | 重启无法区分人事令与用户命令 | `CONF_MAGIC = 0xFF` + `RESERVED_CMD_BYTE` 准入（`fba38b9`/`3b8f473`） |
| 快照不带选民 | follower 安装快照丢掉成员配置，永远拿旧花名册 | `3b8f473`：`Snapshot { voters, voters_index }` |
| 快照安装遗留旧尾 | 重启加载幽灵日志行或 `Corruption` | `fbaf754`：清理到 `max(old_last, last_index)` |
| applied 不与数据同批 | 崩在中间出现“值写了 applied 没写”或反之，重放不幂等 | `store.rs`：用户写 + `applied` 同一 `apply` 批 |
| 状态机可写控制键 | 用户命令覆盖 `hs/log/snap` 元数据 | `store.rs` 拒绝 `PREFIX` 写、快照镜像预校验 |
| 无去重/满表淘汰 in-flight | 重试双写；淘汰在途导致结果丢失/重复 | `ca2d80d`：`DedupCache` 与 abort 不缓存契约 |
| 无界/阻塞发送队列 | 内存爆炸或慢 peer 拖死全网心跳 | `984b230`：`SendQueue` 双上限丢老保新 |

## 3 长什么样

```text
键空间（全部在 PREFIX = b"\x00__raft__/" 下）:
  \x00__raft__/hs          term u64LE ++ voted u8(0/1) ++ voted_for u64LE      // 17 字节
  \x00__raft__/commit      index u64LE ++ term u64LE                         // 16 字节
  \x00__raft__/log/00000000000000000001
                           term u64LE ++ payload
                             payload = []                 (noop/空命令，历史同形)
                                     | raw command bytes   (首字节 != 0xFF)
                                     | 0xFF ++ ConfChange  (op, node, addr)
  \x00__raft__/snap        last_index u64 ++ last_term u64 ++ data_len u64 ++ data
                           [++ voter_section ++ voters_index u64]             // 老镜像可无选民段
  \x00__raft__/voters      voters_index u64 ++ voter_section
  \x00__raft__/applied     applied_index u64LE                              // store.rs 写
  其中 voter_section = count uvarint ++ per voter { id u64LE ++ addrlen uvarint ++ addr }

运行时辅助结构:
  DedupCache { map: HashMap<RequestId, DedupSlot { done, response }>,
               order: Vec<RequestId>, capacity: 4096 }
  SendQueue  { state: Mutex<{ items: VecDeque<Vec<u8>>, bytes, closed }>,
               max_items: 1024, max_bytes: 64 MiB } + Condvar
  Snapshot   { last_index, last_term, data, voters, voters_index }
  HardState  { term, voted_for } / CommitState { index, term } / VotersState { voters_index, voters }
```

```text
FurnaceStateMachine::apply(entry):
  none/conf? -> 只推进 applied（conf 条目由 Node 在调 sm 前过滤，noop command=None 走这里）
  command Some(bytes) -> decode_op: kind=Get 拒绝(读命令不可复制)
                                     kind=Set/Del -> 拒绝 key.starts_with(PREFIX)
  writes = [用户键 set/delete, applied_key = entry.index.to_le_bytes()]
  store.apply(writes)  // 一个原子 batch；成功后 AtomicU64 更新

快照像 take_snapshot / install_snapshot:
  image := applied u64LE ++ count u32LE ++ { klen uvarint, key, vlen uvarint, value }*
  只收不含 PREFIX 的用户键；install 先全量解析校验（保留键/截断/尾赘即 Corruption）
  通过后再一个 batch：删除当前所有用户键 + 写镜像记录 + 写 applied_key
```

| 操作 | 语义 | 代价 / 不变量 |
|---|---|---|
| `save_hard_state/load_hard_state` | 写/读 term 与投票（缺省 `{0,None}`） | O(1)；错误长度报 `Corruption` |
| `write_log_entry/write_log_entries` | 写一条/一批日志行 | O(payload)；批量是一次原子 `apply` |
| `delete_log_range(from,to)` | 删除区间内完整日志键 | O(scan)；非法 log 键 fail-closed |
| `load_log_entries(from)` | 升序读 `index >= from` | O(scan+decode)；严格校验行字节 |
| `save_snapshot/load_snapshot` | 写/读含选民段的快照 | O(image)；长度/尾赘/选民上限全检 |
| `save_voters/load_voters` | 写/读现行选民表与 `voters_index` | O(voters)；最多 4096 人，id≠0 |
| `DedupCache` 查/插/淘汰 | `fresh/in_flight/done` 判定 | O(1) 均摊；满表扫描最早 done，全满 loud |
| `SendQueue::push/pop/close/drain` | 有界 FIFO 入队/阻塞出队/关停清空 | 均摊 O(1)；closed 后 push 返回丢弃 1 |

## 4 源码实现

持久化函数都以 `&dyn KvStore` + `Result<T>` 为边界：`store_get` 把 `NotFound` 映射 `None`，`store_put`/`write_log_entries`/`delete_log_range` 用一次 `KvStore::apply(&[Write])` 原子提交；读取返回拥有的 `Vec<u8>`/`Entry`/`Snapshot`，不借用底层缓冲。small-int 读取统一走 `read_u64_le`/`checked_slice_at` 边界检查，`decode_uvarint_at` 最多 5 字节防溢出；所有格式错误 fail-closed 返回 `Error::Corruption`/`Truncated`/`Overflow`，无 panic。

```rust
// persist.rs
pub fn save_hard_state(store: &dyn KvStore, term: Term, voted_for: Option<NodeId>) -> Result<()>;
pub fn load_hard_state(store: &dyn KvStore) -> Result<HardState>;
pub fn encode_log_value(entry: &Entry) -> Result<Vec<u8>>;
pub fn decode_log_value(index: Index, raw: &[u8]) -> Result<Entry>;
pub fn save_snapshot(store: &dyn KvStore, snap: &Snapshot) -> Result<()>;
pub fn load_snapshot(store: &dyn KvStore) -> Result<Option<Snapshot>>;
// store.rs
pub trait StateMachine: Send + Sync {
    fn get_applied_index(&self) -> Index;
    fn apply(&self, entry: &Entry) -> Result<Vec<u8>>;
    fn read(&self, command: &[u8]) -> Result<Vec<u8>>;
    fn take_snapshot(&self) -> Result<Vec<u8>>;
    fn install_snapshot(&self, data: &[u8]) -> Result<()>;
}
```

- **账本格式与严格边界**：`PREFIX = b"\x00__raft__/"`、`CONF_MAGIC = 0xFF`。`meta_key(name)` 拼前缀；`log_key(index)` 拼 `format!("log/{index:020}")`；`parse_log_index` 要求总长恰好 `PREFIX.len()+4+20`、前缀 `log/`、20 位全 ASCII 数字且 checked 乘法不溢出，否则 `None`，`load_log_entries/load_last_index/delete_log_range` 在扫描中遇到非法键一律 `Corruption`（测试 `malformed_log_keys_fail_loudly`）。`save_hard_state` 写 17 字节（term、voted 标志 0/1、voted_for 或 0），`load_hard_state` 长度不等于 17 报 `Corruption`；`save_commit/load_commit` 固定 16 字节，缺省为 0；`save_voters` 写 8 字节 `voters_index` + `encode_voters`（count uvarint + 每人 id u64LE、addrlen uvarint、addr；id 0 或 addr>256 报 `Corruption`），`load_voters` 上限 4096 且要求消费完整 buffer。
- **日志行编解码**：`encode_log_value` 拒绝 command 与 conf 同时存在；先写 8 字节 term，conf 臂写 `CONF_MAGIC` + `ConfChange::encode`，command 臂写原始字节，noop 只写 term。`decode_log_value` 长度 <8 报 `Corruption`，刚好 8 字节解为 noop；`raw[8] == CONF_MAGIC` 时严格解码余下字节为 `ConfChange`（内部再校验地址/op）；否则整段 `raw[8..]` 作为 owned command。`write_log_entry(s)` 对每个条目编码后单批写入，`delete_log_range` 扫描 `log/` 前缀、按区间挑键后单批删除（空区间 no-op），`load_last_index` 依赖补零键的字典序取最后一个。
- **快照与选民**：`save_snapshot` 依次写 `last_index/term/data_len/data`，再写 `encode_voters` 与 `voters_index`；`load_snapshot` 校验最小 24 字节、`data_len` 不超剩余、`pos` 不越界，若还有字节则解 voter 段与 `voters_index`，最后要求 `pos == len`；老镜像没有选民段时成员字段为空/0（测试 `voters_state_roundtrips_and_snapshots_carry_membership`）。`Node` 在 `maybe_snapshot` 把 `self.voters()` 与 `voters_index` 写入 `Snapshot`；安装 follower 快照时校验成员列表、写入持久快照，并在 `voters_index >= 本地` 时采纳选民并 `save_voters`。`Node::open` 也读取快照内嵌选民：无独立 `voters` key 或快照 `voters_index` 更新时采纳；同 index 不一致或 voters 未排序/含 0 则 `Corruption`。
- **状态机与原子 applied**：`FurnaceStateMachine { store: Arc<dyn KvStore>, applied_index: AtomicU64 }` 实现 `StateMachine`（`Send + Sync`），`Node` 持有 `Arc<dyn StateMachine>` 调用；打开时从 `\x00__raft__/applied` 恢复（长度非 8 报 `Corruption`，`store_open_rejects_corrupt_applied_key`）。`apply` 对 `command == None` 只 `set_applied`；有命令时 `decode_op` 严格解析 `kind(1B) + uvarint klen + key (+ uvarint vlen + value)`，Set/Del 拒绝 `PREFIX` 键（`store_rejects_reserved_prefix_writes_and_hides_reads`），Get 在 apply 路径报 `Corruption`；写批次包含用户键与 `applied_key`，成功后更新 `AtomicU64`。`read` 只接受 Get，保留键与缺失都返回 `vec![0]`（隐藏控制键），命中返回 `1 ++ uvarint(len) ++ value`。`take_snapshot` 输出 `applied u64LE ++ count u32LE ++ records`，跳过 `PREFIX`；`install_snapshot` 先完整解析校验（不足 12、截断、尾赘、记录 key 带 `PREFIX` 全部 `Corruption`，且不产生任何存储修改），通过后单批删除当前用户键 + 写入新记录 + 写 applied。Node 调用 `sm.apply` 失败时仍推进 `applied_index` 并向客户端回 Abort（确定性状态机不应失败，失败也必须保持日志位置一致）。
- **去重缓存**：`Node` 内部 `DedupCache { map, order, capacity }` 与 `DedupOutcome::{Fresh,InFlight,Done}`。`dedup_begin` 命中 `map` 时无论 done/in_flight 都 `metrics.requests_deduped += 1`；满容量时按 `order` 线性找第一个 `done` 槽位淘汰，找不到返回 `TooManyPendingRequests`（绝不淘汰在途）；`Fresh` 插入 `done:false` 槽位。`dedup_finish` 写入响应并置 done；`dedup_cancel` 同时清 `map` 与 `order`；`complete_client` 对 `ResponseKind::Err` 调 cancel（abort/错误不缓存），否则 finish 并 clone 重放；只对已拥有槽位的请求调用。`reject_client` 用于准入拒绝（在途/类型冲突/满表/超限）与角色拒绝，只 `respond` Abort 而不触碰缓存：在途原槽位仍在执行，done 槽位仍是重试回执。`Node::close` 清空去重表。`client_status` 与 `propose_conf_change` 同样走 `dedup_begin/complete_client`（Status 缓存类型校验；conf 重试重放写回执索引），避免只读/成员变更绕过 RequestId 语义。测试 `node_dedup_inflight_capacity_and_abort_not_cached` 覆盖在途拒绝、容量、abort 可再试；`admission_rejections_preserve_inflight_and_cached_dedup_slots` 与 `role_and_manual_aborts_preserve_completed_dedup_results` 覆盖准入/角色/手动 abort 不擦槽位、原件只提交一次且重试回放缓存；`node_open_validates_restored_indices_and_snapshot_voters` 覆盖恢复索引/快照选民校验与采纳。
- **发送队列**：`SendQueue` 位于 `net.rs`，`Peer` 持有 `queue` 与 `Mutex<PeerInner>`；`NetShared::send` 取 peer 后 `encode_envelope`，编码失败 `add_dropped(1)`，否则 `queue.push(bytes)` 返回挤掉数量并累加到 `dropped`。`push` 在 `closed` 时返回 1 且输入 `Vec` 直接 drop，否则增加 `bytes`、`push_back`，循环 `while (len > max_items || bytes > max_bytes) && len > 1 { pop_front; bytes -= old.len(); dropped += 1 }`，最后 `cv.notify_one()`。`pop` 在空且未关闭时阻塞等待，关闭后先排空剩余项再返回 `None`；`close` 置 `closed` 并 `notify_all`；`drain` 清空项和字节计数。`sender_loop` 每次取一项、查当前 stream（无则计丢弃继续），超过 `MAX_FRAME_BYTES` 时 `chunk_encode(CHUNK_BYTES)` 分片发送，失败用 `replace_stream` 只清失败的那个 `Arc<TcpStream>`；`NetNode::stop/close` 与 `Drop` 关闭队列、唤醒并 join sender，无资源泄漏。

## 5 在本仓库的演进

- **Zig 参考实现**：`6dddbe5` 落 `\x00__raft__/` 键布局与 HardState/日志/快照持久化；`fba38b9` 加单条上限、`0xFF` 保留首字节、有界去重容量与 open 清理；`984b230` 加每 peer `SendQueue` 与 sender 线程；`3b8f473` 加 `voters` 键、conf 日志行与快照携带成员；`ca2d80d` 加 `RequestId` 去重、abort 不缓存与客户端重试闭环。
- **去重槽位保持 `b458b05`**：`serve_client_request` 的准入错误、candidate/无主 follower 拒绝与 `abort_client` 改走 `reject_client`，不再误 `dedup_cancel` 原在途槽位或已完成缓存；新增 2 个回归测试。
- **Rust 完整移植 `fbaf754`**：持久化改为拥有 `Vec<u8>` 的纯函数 + `KvStore` trait，`FurnaceStateMachine` 用 `Arc<dyn KvStore>` + `AtomicU64`，`Node`/`NetNode` 用 `Arc`/`Mutex`/`Condvar` 并在 `Drop` 中收口；移植修复快照安装未清理新快照 index 之上旧持久化尾的 bug（`snapshot_install_discards_stale_persisted_suffix`）。
- **移植后相关修复**：`6a0ad94`调回环 TCP 测试选举窗并加重试 helper；`807fb27` 在节点消息层拒绝非本地选民的 Campaign 并在投票处检查候选人身份；`c2c5a15`补 KV 懒迭代器与旧 SST 重开，不改变 Raft 持久化格式。

## 6 动手玩

```sh
# 账本字节与恶意记录：hard state、日志行、选民/快照、关闭式失败
cargo test -p furnacedb-raft --lib hard_state_roundtrip_and_bytes
cargo test -p furnacedb-raft --lib log_entries_roundtrip_with_truncation
cargo test -p furnacedb-raft --lib voters_state_roundtrips_and_snapshots_carry_membership
cargo test -p furnacedb-raft --lib malformed_log_keys_fail_loudly
cargo test -p furnacedb-raft --lib hostile_records_fail_closed
cargo test -p furnacedb-raft --lib log_value_preserves_noop_and_empty_command_legacy_bytes
# 状态机：应用/重开、快照安装、保留键拒绝、损坏镜像无副作用
cargo test -p furnacedb-raft --lib store_apply_read_roundtrip_and_reopen
cargo test -p furnacedb-raft --lib store_snapshot_install_roundtrip
cargo test -p furnacedb-raft --lib store_rejects_reserved_prefix_writes_and_hides_reads
cargo test -p furnacedb-raft --lib store_rejects_corrupt_snapshot_images_without_mutating_data
cargo test -p furnacedb-raft --lib store_install_snapshot_rejects_reserved_keys_before_mutation
# 去重、发送队列、快照后缀回归
cargo test -p furnacedb-raft --lib node_dedup_inflight_capacity_and_abort_not_cached
cargo test -p furnacedb-raft --lib admission_rejections_preserve_inflight_and_cached_dedup_slots
cargo test -p furnacedb-raft --lib role_and_manual_aborts_preserve_completed_dedup_results
cargo test -p furnacedb-raft --lib net_send_queue_fifo_and_close_semantics
cargo test -p furnacedb-raft --lib net_send_queue_byte_cap_sheds_oldest
cargo test -p furnacedb-raft --lib snapshot_install_discards_stale_persisted_suffix
```

小实验（Rust 测试片段）：在 `MemStore` 上写一份 17 字节 hard state，验证 from-scratch 默认值、写后读回与写入字节长度：

```rust
use furnacedb_kv::{KvStore, MemStore};
use furnacedb_raft::{load_hard_state, meta_key, save_hard_state};
use std::sync::Arc;

let store: Arc<dyn KvStore> = Arc::new(MemStore::new());
assert_eq!(load_hard_state(store.as_ref()).unwrap().term, 0);
save_hard_state(store.as_ref(), 7, Some(3)).unwrap();
let hs = load_hard_state(store.as_ref()).unwrap();
assert_eq!((hs.term, hs.voted_for), (7, Some(3)));
let raw = store.get(&meta_key("hs")).unwrap().unwrap();
assert_eq!(raw.len(), 17);
assert_eq!(raw[8], 1); // voted 标志
```

## 7 自测 3 问

<details><summary>1. 快照为什么要自带选民表？`voters_index` 起什么作用？</summary>follower 可能落后到产生成员变更的 conf 日志条目已被 leader compact 掉，只能靠快照追赶；如果快照不带当时的选民表，它安装完仍拿着旧配置，会按旧多数竞选/投票甚至无法承认新成员。`voters_index` 记录产生该选民表的日志下标，安装时只在 `>=` 本地值才采纳，避免旧快照把新配置回退，也让 `apply_conf_change` 对 `index <= voters_index` 幂等跳过。</details>
<details><summary>2. 去重表满时为什么不能淘汰 `in_flight` 请求？abort 为什么不能缓存？</summary>淘汰 `in_flight` 等于忘掉一个正在执行、结果还没记录到状态机的请求；它迟到完成客户端可能拿重试再执行一次，造成 double-apply。因此满表只逐最老的 `done`，全是在途就 `TooManyPendingRequests` 大声拒绝。abort/error 表示“这次没成/可能换主”，缓存成 done 会让该 `RequestId` 的所有后续重试永远立刻失败，所以 `complete_client` 对 `ResponseKind::Err` 调 `dedup_cancel`。</details>
<details><summary>3. 为什么 `applied` 必须和用户写在同一批原子提交里？快照安装为何要先全量校验？</summary>若先写用户值再单独写 `applied`，崩溃可能留下“数据已写但 applied 未推进”，重启重放同一日志条目会重复应用（对 MERGE/非幂等或修正值可能改变结果）；反过来则会漏应用。同一 `apply` 批保证“值 + 位置”原子。快照安装同理会先完整解析全部记录并拒绝夹带 `\x00__raft__/` 控制键或截断/尾赘的镜像，验证通过后才一次 batch 删除旧用户键并写入新状态，坏镜像绝不产生半截修改。</details>

## 8 误区与扩展

- **误解“持久化就是调一次 write/put”**：错。至少要看三件事：键是否与用户数据隔离（`\x00__raft__/` 前缀）、顺序是否有定义（`log/` 20 位补零让字典序=index 序）、原子性边界在哪（单条/批量写用一次 `apply`，applied 与数据同批）。重启恢复时 `Node::open` 还要校验连续/term 非减/commit 不超 last/保留 voter 元数据格式。
- **误解“去重表是幂等性保障，状态机可以随便重放”**：错。去重只保证同一 leader 任期内同一 `RequestId` 不重复执行（at-most-once），且只在内存；状态机重放幂等（`FurnaceStateMachine` 同批写 applied、跳过 noop、保留键拒绝）和冲突检测是另外两层，缺一不可。跨任期精确一次需要把客户端会话复制进状态机，仍是后续工作。
- **误解“发送队列越大越稳 / 关闭后 push 会阻塞”**：错。无界队列是内存炸弹，有界 + 丢老保新 + `dropped` 计数才把慢 peer 隔离在自家；`SendQueue::close` 幂等并唤醒等待者，关闭后 `push` 立刻丢弃返回 1，不会卡住 `pump` 或泄漏 `Vec<u8>`。
- **误解“状态机读/写可以随便接受任何字节，反正上层会校验”**：错。`FurnaceStateMachine` 自身拒绝保留前缀写入、Get 进 apply、apply 里的读命令与格式不合法/尾赘/溢出 uvarint 的恶意命令（`store_rejects_hostile_op_bytes`），读路径隐藏控制键；快照安装也拒绝含控制键的镜像。多个入口重复 fail-closed，防御的是绕过正常准入的脏日志或损坏磁盘。
- 继续读：结构侧 `raft-log.md`；算法侧 `../.algorithms/raft.md`、`../.algorithms/raft-aux.md`、`../.algorithms/tcp-codec.md`；故事版 `../docs/13-Raft深水区-日志与沙盘.md`；手记 `../.commit/6dddbe5-raft-consensus.md`、`../.commit/fba38b9-admission-control.md`、`../.commit/984b230-send-queue.md`、`../.commit/3b8f473-raft-membership.md`、`../.commit/ca2d80d-raft-client-protocol.md`、`../.commit/fbaf754-rust-port.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
