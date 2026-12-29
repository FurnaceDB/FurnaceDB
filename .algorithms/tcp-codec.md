# 集装箱码头与挂电话礼仪：Raft 线格式、TCP 传输、客户端端口与拆场

> 一句话：给 Raft 信封套上定长箱单、限高闸、透明拆柜与重组器，再配每 peer 专属传送带、真网 accept/dial 线程、独立客户端窗口与无泄漏拆场；实现见 `crates/furnacedb-raft/src/codec.rs`（`encode_envelope`/`decode_envelope`/`chunk_encode`/`Assembler`）与 `crates/furnacedb-raft/src/net.rs`（`NetNode`/`NetCluster`/`SendQueue`/`Client`）。符号名为准。

## 1 生活比喻

沙盘里传纸条靠手递；上了真网，就得把信交给集装箱码头：

- **贴箱单与限高杆**：每封信先写 4 字节小端长度，再写载荷。码头只认长 1–64 MiB 的箱子；长度 0、超 64 MiB 或版本字节不是 `2` 都按“脏货”拒收，绝不靠“猜着拆”。
- **大柜子拆零（分片帧）**：快照这种超过 64 MiB 的整车，先切成 1 MiB 一片，每片 17 字节标签：`0xFF` 标记 + 总长 u64LE + 偏移 u64LE。收件人每连接一只 `Assembler`（重组器）：偏移必须正好接上、总长前后一致、累计不超 `MAX_REASSEMBLY_BYTES = 256 MiB`（网络层可用 `Config::max_reassembly_bytes` 再收紧）；任何非法帧都立即 abort 清零，等 Raft 层重发。`0xFF` 不可能出现在普通信封首字节（普通信封首字节是版本 `2`），所以看第一个字节即可分流。
- **专属传送带与吊车司机**：`pump` 不亲自搬箱子，只负责把箱子放到每个对端自己的有界传送带（`SendQueue`）；每个对端一位专属吊车司机（sender 线程）慢慢发。传送带满了丢最老、留最新，慢对端只能堵自己那条带，不会让全码头的心跳一起迟到。
- **前台窗口（客户端端口）**：路人不必进码头内部，走旁边 `0xC1` 请求 / `0xC2` 应答的窗口，单子写清 `id + kind + len + body`。窗口只登记、不碰 Raft 节点；节点由 `pump` 注入、处理、再按 `RequestId` 把答复送回对应窗口。窗口等太久就回 `Abort`，客户端拿**同一个 id** 重来。
- **拨号礼貌与挂电话礼仪**：拨不通时越等越久（100ms 起、翻倍封顶 5s，再掷骰子全抖动），且拨号绝不攥着全局电话簿；停业时先关队列唤醒司机、`shutdown(Both)` 扫掉所有连接、再 `join` 全部线程，谁都不许变成幽灵线程。

## 2 为什么需要它

| 不做 | 后果 | 对应提交 / 实现 |
|---|---|---|
| 无长度前缀 | TCP 只保字节流，粘包/半包直接解码错位 | `1caac21`：`write_frame`/`read_frame` 的 u32LE 头 |
| 无上限/版本校验 | 脏长度骗巨额分配；旧版/坏 tag 混入 | `codec.rs`：64 MiB 上限、`WIRE_VERSION = 2`、未知即 `Corruption` |
| 大快照不拆片 | 超帧被丢弃后上层无限重试，落后者永远追不上 | `aab1ed0`：`chunk_encode` + `Assembler`；`87dc1d0` 收紧上限到 256 MiB 并错误即 abort |
| 连接/线程不跟踪 | stop 后僵尸线程碰已释放资源；join 卡死 | Rust：`tracker` 管连接与句柄，`stop` 扫表 shutdown + join |
| 无每 peer 队列 | 慢对端拖住 pump，全网误选连锁 | `984b230`：`SendQueue` + `sender_loop` |
| 拨号持锁 | 卡死的 SYN 阻塞发送与成员同步 | Rust：`dial_loop` 锁外拨号 + 指针保护换流 |
| 客户端无协议/无超时 | 只能进程内调用；重试即重复执行 | `ca2d80d` + Rust `Client`：独立端口、同号重试、deadline |
| 测试继承仿真短钟 | 真网首拨 100ms 退避未完成就重选，读写偶发 `Aborted` | `6a0ad94`调回环测试配置与重试 helper |

## 3 怎么做

线格式（全部小端，长度用小端 u32 帧头或 uvarint 字段）：

```text
普通帧:  [len u32LE][payload]
payload := version:u8(=2) | from:u64 | to:u64 | term:u64 | tag:u8 | body
tag 1..=12: Campaign, CampaignResponse, Heartbeat, HeartbeatResponse,
            Append, AppendResponse, Read, ReadResponse, Snapshot,
            SnapshotResponse, ClientRequest, ClientResponse
Snapshot body 末尾多带 voters(列表) + voters_index:u64（v2 成员变更）

分片帧:  [len u32LE][0xFF | total u64LE | offset u64LE | chunk bytes]
         total <= Config.max_reassembly_bytes（默认 256 MiB）；单分片载荷 CHUNK_BYTES = 1 MiB；按连接顺序喂给 Assembler

客户端帧: 请求 [len u32LE][0xC1 | id u64LE | kind:u8 | blen u32LE | body]
          应答 [len u32LE][0xC2 | id u64LE | result:u8 | blen u32LE | body]
          kind: 0=read 1=write 2=status；result: 0=ok 1=error
          错误 body 1 字节: 1=Abort 2=NotLeader 3=Invalid
```

发送与拆场流程：

```text
pump():
  drain_inbox -> node.receive -> pump_client_requests -> node.tick(wall_now_ms())
  -> sync_membership(按当前 voter_addrs 始终对账地址/增删，try_write 不阻塞)
  -> take_outbox -> shared.send(入队)（无 peer 或队列满计数丢弃；inbox 有上限）
  -> deliver_client_responses(按 RequestId 找等待槽位，找不到则放回 node.responses)

stop():
  running=false, stop_token.stop() -> tracker.accepting=false
  -> 取走全部连接 shutdown(Both) + notify client cv
  -> 对每个 peer: queue.close() + stream.shutdown + drain（取出 sender 句柄）
  -> join 全部 accept/dial/reader/client 线程 -> join 各 peer sender 句柄 -> 清 inbox/客户端表
```

| 项 | 取值 | 说明 |
|---|---|---|
| 帧长头 | u32 小端 | 0 或 > `MAX_FRAME_BYTES` 直接拒收 |
| `WIRE_VERSION` | `2` | 带 conf 条目与快照选民段；未知版本/尾赘字节 `Corruption` |
| `MAX_FRAME_BYTES` | `64 MiB` | 单帧硬上限 |
| `CHUNK_TAG` / `CHUNK_BYTES` | `0xFF` / `1 MiB` | 17 字节分片头 + 载荷 |
| `MAX_REASSEMBLY_BYTES` | `256 MiB` | 单个重组传输封顶（网络层可配更小上限） |
| 客户端端口 | `port_base + 500 + id` | `0` 关闭客户端监听；回环测试按 512 端口段分配 |
| 客户端默认超时 | 服务端 `client_timeout_ms=10s`；客户端每尝试 2s | `Client::set_attempt_timeout` 可调 |
| 拨号退避 | `100ms << min(fails,6)` 封顶 `5s`，全抖动 | `dial_backoff_ms` / `dial_sleep_ms` |

## 4 源码实现

`codec.rs` 是纯值编解码：输入借用字节，输出拥有的 `Vec<u8>` 或 `Envelope`，错误统一 `Result<T, Error>`；`WireReader` 每步做越界检查，`decode_varint` 把 kv 的 `Truncated/Overflow` 映射到 Raft 错误词表。`Assembler::feed` 在首个分片只按 `total.min(64 KiB)` 预留容量，防止恶意大总长提前吃内存；任何违约都 `abort()` 重置状态并返回 `Corruption`，读循环把失败计入 `rx_chunk_drops`。

```rust
pub fn encode_envelope(env: &Envelope) -> Result<Vec<u8>>;
pub fn decode_envelope(buf: &[u8]) -> Result<Envelope>;
pub fn chunk_encode(data: &[u8], chunk_size: usize) -> Result<Vec<Vec<u8>>>;
impl Assembler { pub fn feed(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>>; }
```

- **编解码边界**：`encode_message_wire`/`decode_message_wire` 一一对应 12 个 tag；`Append` 解码先拒绝超过 `1<<20` 条或“剩余字节/17”都放不下的条目数，`decode_voters_wire` 上限 4096 且校验 id 非 0、地址 ≤ 256 字节；`decode_envelope` 要求消费完整 buffer，尾多一字节即 `Corruption`。`ConfChange::decode` 严格校验 `Add` 地址非空、`Remove` 地址为空。
- **传输线程模型**：`NetNode` 的 `Node` 只在 `pump()` 线程被碰；`read_loop` 解码信封、检查 `env.to == self.id` 后推入 `NetShared.inbox`；`accept_loop` 用非阻塞 listener + `StopToken::wait_timeout` 轮询退出（替代旧 Zig 自拨号唤醒 accept 的技巧）。`tracker` 同时登记 `conns` 与 `handles`，`spawn_connection` 在锁内检查 `accepting` 并把连接放入表后再启线程。
- **拆场与所有权**：`NetNode::start` 绑定回环端口并启动 accept/dial/每 peer sender；`stop` 幂等，`close` 再调 `node.close()` 与 `db.close()`，`Drop for NetNode` 自动调用 `close()`。`NetCluster` 用 `Mutex<ClusterState>` 串行化节点与 pump，`Drop` 调用 `close()`；`Client` 的 `Drop` 关闭连接。
- **dial 不持 peers 锁**：`dial_loop` 在短读锁里收集“未关闭、无 stream、已到 `next_dial_ms`”的候选，释放锁后调用 `dial_fn`；失败按 `dial_fail` 计数并布置下次时间，成功后再次检查 peer 身份与状态才装入 `Arc<TcpStream>` 并清零失败计数。测试 `dialer_does_not_hold_peers_lock_while_dialing` 证明阻塞 dialer 存在时 `has_peer` 仍立刻返回。
- **成员同步**：`sync_membership` 每次 pump 都用 `try_write` 对账当前 `voter_addrs`（不再仅按 `voters_index` 早退）：新选民经 `parse_peer_addr` 解析 `ip:port`（非法地址计 `addr_rejects`）建 `Peer` 并起 sender；已有 peer 地址变化时替换旧 `Peer`（锁外 `shutdown_peer` 后 join）；被移除的 peer 摘出 map 并关闭。`NetNode::has_peer`/`rx_inbox_drops`/`send_drops` 可观察。
- **客户端协议细节**：`client_connection` 读一帧、校验 tag/长度，在同一把 `client` 锁里登记 `waiters[id]` 与 `slots[slot_id]` 并入 `inbox`（避免 pump 看到没槽位的请求）；同一连接重复 id 直接回 `Invalid`。等待用 `Condvar::wait_timeout`（最多 20ms 一片）并检查 `running` 与 `client_timeout_ms` 截止时间；超时回 `Abort`。`pump_client_requests` 把 read/write/status 注入 `Node::local_client_request`，注入失败调用 `abort_client`；`deliver_client_responses` 编码应答（write/read 的 data、status 的 32 字节小端四元组、error 的 1 字节码），只消费匹配的 `waiters`，不匹配的放回 `node.responses` 供进程内 harness 取。
- **客户端重试与资源边界**：`Client::open` 要求 `id_base != 0`，`next_id = id_base.wrapping_mul(0x9E37_79B9_7F4A_7C15)`（乘法为双射，不再 `|1` 合并成相同初始号），每次请求加 2（不同奇偶性会话永不重叠）；`request` 每次尝试设置读写超时（默认 2s），连接超时 1s，回帧 id 必须匹配；服务端对重复在途 RequestId 回 `ERR_CODE_INVALID`，客户端映射为 `Error::RequestIdReused` 立即返回而非耗尽重试；`ClientError::Abort` 且还有机会睡 10ms 后同 id 重发，耗尽返回 `ClientExhausted`。网络侧新增 `Config::{max_connections,max_inbox_messages,max_reassembly_bytes}`，连接/线程表与 inbox 有界，peer/client 读设置空闲超时，`read_frame` 按到达分块增长缓冲避免仅凭声明长度立刻分配 64 MiB。
- **回环测试时间修复**：`net_test_config` 显式设 500–1000ms 选举、50ms 心跳、500ms 客户端超时；`propose_with_retry`/`read_on_leader_with_retry` 只在 `NoLeader/Aborted` 等临时态、30s 预算内推进到新 leader 重试，`Timeout` 等真实错误仍直接失败。`807fb27` 把 conf-remove 网络测试改为重试写入并在 kill 后用 `run_until_leader(30000)` 等合法 leader。

## 5 在本仓库的演进

- **Rust 加固 `87dc1d0`**：连接数/inbox/重组上限、读超时、懒分配 `read_frame`、错误 abort `Assembler`、成员地址热更新、`Client::open` 初始号无碰撞、`ClientError` invalid -> `RequestIdReused`、pump 失败仍刷新 outbox/响应、`NetCluster` 记录 pump 错误、`join_node` 拒绝覆盖已有磁盘节点、`Node::open` 校验 diek/commit/sm/voters 一致性并采纳快照选民、`client_status`/`propose_conf_change` 纳入 dedup。
- **Zig 参考实现**：`6dddbe5` 先有确定性沙盘；`1caac21` 落 v1 回环 TCP 与连接/线程双表、`shutdown(Both)`；`aab1ed0` 加透明分片与 `Assembler`（`60b671d` 补设计便条）；`56eff85` 把固定 200ms 重拨改为指数退避 + 全抖动；`984b230` 拆每 peer 队列与 sender；`3b8f473` 升到 v2（conf 条目、快照选民段、`sync_membership`）；`ca2d80d` 加客户端端口、请求去重与同号重试。
- **Rust 完整移植 `fbaf754`**：用标准库线程 + `Mutex/Condvar/RwLock` 重写传输；`StopToken` 唤醒非阻塞 accept 替代自拨号；`Peer`/`NetShared`/`tracker` 全部 RAII 化，`NetNode`/`NetCluster`/`Client` 实现 `Drop`；错误统一 `Error` 枚举。
- **移植后修复**：`6a0ad94`放宽回环测试选举钟并加可重试 helper；`807fb27` 在网络 conf-remove 测试中使用重试写入、kill 后等待合法 leader，同时在 `node.rs` 忽略非选民 Campaign；`c2c5a15`补 KV 旧 SST 重开与懒迭代器 clone，不改变 Raft wire/net 格式。

## 6 动手玩

```sh
# 线格式往返、金字节与恶意输入
cargo test -p furnacedb-raft --lib codec_roundtrips_every_variant
cargo test -p furnacedb-raft --lib codec_wire_bytes_golden
cargo test -p furnacedb-raft --lib codec_rejects_hostile_inputs
cargo test -p furnacedb-raft --lib chunk_frames_reassemble_byte_exact
# 客户端帧与连接/队列生命周期
cargo test -p furnacedb-raft --lib client_frame_helpers_roundtrip_and_reject_corruption
cargo test -p furnacedb-raft --lib net_node_lifecycle_starts_pumps_stops_cleanly
cargo test -p furnacedb-raft --lib dialer_does_not_hold_peers_lock_while_dialing
cargo test -p furnacedb-raft --lib client_request_deadline_bounds_stalled_peer
# 回环三节点、客户端端口、成员变更与持久化
cargo test -p furnacedb-raft --lib net_three_nodes_elect_replicate_and_read
cargo test -p furnacedb-raft --lib net_client_port_serves_reads_writes_status_with_forwarding
cargo test -p furnacedb-raft --lib net_conf_change_removes_voter_tears_down_transport
cargo test -p furnacedb-raft --lib net_cluster_state_persists_across_close_and_reopen
```

小实验（Rust 测试片段）：手工造一个心跳信封，编码再解码，断言逐字段相等；再把它切 8 字节分片喂给 `Assembler`：

```rust
use furnacedb_raft::{decode_envelope, encode_envelope, Assembler, Envelope, HeartbeatMessage, Message};

let env = Envelope {
    from: 1, to: 2, term: 3,
    message: Message::Heartbeat(HeartbeatMessage { last_index: 9, commit_index: 7, read_seq: 2 }),
};
let bytes = encode_envelope(&env).unwrap();
assert_eq!(decode_envelope(&bytes).unwrap(), env);
assert!(decode_envelope(&[bytes.as_slice(), &[0u8]].concat()).is_err());

let frames = furnacedb_raft::chunk_encode(&bytes, 8).unwrap();
let mut asm = Assembler::new();
let mut whole = None;
for f in &frames { whole = asm.feed(f).unwrap(); }
assert_eq!(whole.unwrap(), bytes);
```

## 7 自测 3 问

<details><summary>1. 为什么用定长 4 字节长度头，而不是 varint？</summary>定长让“先读 4 字节拿长度，再精确读 N 字节”的拆帧路径最简，长度头自身不会被截断成半截；varint 头还要处理头部的半包，复杂度翻倍。载荷内部的小整数/长度才用 uvarint。</details>
<details><summary>2. 分片为什么要做在传输层而不是节点状态机里？</summary>状态机只该关心“一个完整的 `Envelope`”，分片是搬运细节。传输层按第一字节 `0xFF` 路由、每连接持一个 `Assembler`、单条 sender 串行写片，保证同一传输的分片连续；失败熔断后由 Raft 层重发快照，状态机无需保存分片游标。代价是单 peer 排队时大快照会让该 peer 的心跳让路，靠有界队列与重发兜底。</details>
<details><summary>3. 为什么服务端超时要回 Abort 而不是直接断开连接？</summary>断开连接会让客户端只能看到 EOF，无法区分“服务端暂时忙/换主，可同号重试”还是“协议损坏”。显式 `0xC2 + Abort` 告诉客户端用原 `RequestId` 再试；leader 去重缓存保证原请求若已完成可直接重放，若仍在途则继续等/重试。</details>

## 8 误区与扩展

- **误解“TCP 保证消息边界”**：错。TCP 只保证字节流顺序，信封边界完全由 u32 长度头定义；一次 `write` 可能被拆成多次 `read`，`write_all` 也必须循环处理短写。
- **误解“连接关闭只用 `close` 就行”**：错。对端可能阻塞在读，必须先 `shutdown(Shutdown::Both)` 唤醒，再 `join` 线程，并从 `tracker`/`peers` 表摘除；否则不是线程泄漏就是悬挂 join。`NetNode::stop` 把关闭顺序固定成协议。
- **误解“回环测试过了，沙盘就可以删”**：错。沙盘 `Cluster` 无真实线程、时间可控，是确定性与混沌回归主力；回环 `NetCluster` 补充真实 socket/线程/墙钟行为，但需要更宽的选举窗与重试 helper 才能抗调度抖动，两者并存。
- **误解“客户端重试跨 leader 也绝对不重复执行”**：错。去重缓存只在当前 leader 内存中；换主后新 leader 不认识旧 `RequestId` 的结果。当前协议保证同一 leader 任期内的 at-most-once，跨任期精确一次需复制客户端会话，属于后续工作。
- 继续读：主算法 `raft.md`、辅助机制 `raft-aux.md`；结构 `../.data-structures/raft-persist.md`、`../.data-structures/raft-log.md`；用户故事 `../docs/23-真网络-TCP传输.md`；手记 `../.commit/1caac21-raft-tcp-transport.md`、`../.commit/aab1ed0-snapshot-chunking.md`、`../.commit/56eff85-dial-backoff.md`、`../.commit/984b230-send-queue.md`、`../.commit/3b8f473-raft-membership.md`、`../.commit/ca2d80d-raft-client-protocol.md`、`../.commit/6a0ad94-net-test-timing.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
