# 确定性模拟与混沌测试：导演的灾难片排练（chaos）

> 一句话：解决“分布式 bug 靠运气复现”——导演用 `FURNACE_SEED` 定剧本，逻辑毫秒推进事件，随机杀节点/断网/重启后必须收敛且指标诚实；源码锚点 `crates/furnacedb-kv/src/util.rs:test_seed`、`crates/furnacedb-raft/src/cluster.rs:Cluster::{tick,tick_n,wait_applied,raft_metrics}/cluster_chaos_converges_with_metrics/settle_leader`、`crates/furnacedb-raft/src/net.rs`、`crates/furnacedb-replication/src/tests/` 与 `scripts/crash-loop.sh`。行号会漂移，以符号名为准。

## 1 生活比喻

拍灾难片不靠真等地震：导演先发剧本号（`FURNACE_SEED`），场记按逻辑毫秒一格一格放戏（`Cluster::tick` 每轮把 `now_ms += tick_ms`）：

- **第一幕**：三名演员选馆长，写 10 笔拿到回执的基准数据（`expected`）。
- **第二幕**：120 轮随机剧本——提议写、杀掉某节点、重启、隔离、愈合、空转；同一时刻最多允许一个节点 down（保住多数派），提案进 `attempted` 账本，只有拿到应用回执的才进 `expected`。
- **第三幕**：全员愈合/重启，`settle_leader` 等到没有“旧少数派馆长”捣乱，来做确定性掉队演练（隔离一人写 30 笔逼快照追赶），再补 5 笔确认写；随后静默到所有节点 `applied_index` 连续三个窗口不再变化，逐 key 对比三节点一致性与回执精确值。
- **票房对账**：`RaftMetrics` 的选举/心跳/append/快照/apply/read/去重计数必须满足下界——能收敛但选主 500 次同样是失败。

同一 seed 重放，剧本与结局逐字节可复现；真网络（回环 TCP）另有墙钟测试，真崩溃另有 `crash-loop.sh`。

## 2 为什么需要它

| 不做或做歪 | 后果 | 仓库里的对应历史 |
|---|---|---|
| 随机无 seed | 失败不可复现，修完不知是否真好 | `104d6f2` 接入 seed 1..6 矩阵；Rust `cluster.rs:chaos_test_seed` 读取 `FURNACE_SEED` |
| 只测好天气 | kill/分区一来就脑裂、丢已确认写 | `d5c22dd` seeded kill/restart/partition + 收敛/metrics 断言；Rust `cluster_chaos_converges_with_metrics` |
| 只断言“没 panic” | 活锁、频繁重选、迟到提交漏网 | 两本账 + 指标下界 + 静默窗口；Rust `expected/attempted/touched` 分账 |
| 用 tick 拍数当时间 | pump 快慢改变超时语义，真网/模拟不一致 | `62ab5c5` 改墙钟毫秒死线与 `tick(now_ms)`；Rust `Config` 全用 `*_ms` |
| 复制层不做混沌 | 主备 receipts 在故障后撒谎、角色/lag 不一致 | `aab5739` 复制层混沌；Rust `test_replication_chaos_keeps_receipts_roles_and_lag_honest` 与 `test_pb_chaos_receipts_survive_faults_under_majority` |
| 只跑模拟器不碰真进程 | 模拟收敛但真文件格式/fsync 竞态无人知 | `4db914b` 加 `crash-loop.sh`；Rust `scripts/crash-loop.sh` 真 kill-9 + SQL 前缀断言 |

## 3 怎么做

Raft 模拟器混沌（`cluster_chaos_converges_with_metrics`）：

```
seed = FURNACE_SEED（0/缺失 → 固定默认：cluster_seed=20240, rng=0xC0FFEE）
open 3 节点 Cluster（Config::for_tests + snapshot_threshold=16）
Phase 1: run_until_leader(200) → 10 笔 propose + wait_committed + wait_applied → expected
Phase 2: for round in 0..120:
   30% 提议写（ck100+ 独立 key 空间）→ attempted 记录版本，短等 wait_applied(25)
       成功才记 last_acked_ver；失败/超时只进 attempted + touched 并 tick 推进
   10% kill 一个节点（down_count<=1）；10% restart；10% isolate；10% heal；其余 tick
   60 轮定点 kill leader 触发二次选举
Phase 3: 全 heal/restart → settle_leader(300) → 隔离一个 lagger 写 30 笔
        heal lagger → settle_leader → 再写 5 笔 ack 写
        静默循环最多 200 轮到 applied 连续 3 次不变
断言: touched 全 key 三节点读一致；expected 精确等于最后值；
      attempted 中值属于已提议版本且 >= 最后 ack 版本；
      metrics：elections_won>=2, entries_applied>=15, reads_served>=1,
      snapshots_sent+snapshots_installed>=1, heartbeats/appends_sent>0
```

墙钟与逻辑钟共用同一 `Node::tick(now_ms)`：模拟器每次 `tick` 推逻辑毫秒并投递/丢弃消息；TCP 网络节点用真实时钟喂 `tick(now_ms)`，默认毫秒配置 `election_timeout_min_ms=150`、`max=300`、`heartbeat_interval_ms=30`、`tick_ms=10`。失败节点由 `kill` 关闭其 `DB` 句柄但保留目录，`restart` 从磁盘状态重开，所以测试也覆盖了持久化恢复。

| 测试层次 | 真实入口 | 成本 | 抓什么 |
|---|---|---|---|
| Raft 逻辑模拟 | `cargo test -p furnacedb-raft --lib cluster_chaos_converges_with_metrics` | 秒级 | 选主/日志复制/分区/快照/收敛/指标 |
| Raft 真回环 TCP | `net_*` 用例（`net_three_nodes_elect_replicate_and_read` 等） | 秒~十秒 | socket、墙钟超时、发送队列、客户端转发/去重、成员增删传输 |
| 复制门面混沌 | `test_replication_chaos_keeps_receipts_roles_and_lag_honest` | 秒级 | 两轮 failover 后回执、角色唯一、lag、跨节点收敛 |
| 主备多数派混沌 | `test_pb_chaos_receipts_survive_faults_under_majority` | 秒级 | 报销回执、双故障无多数拒写、代际围栏/角色诚实 |
| 真 kill-9 循环 | `BIN=... DIR=... ./scripts/crash-loop.sh 3` | 分钟级 | 真 crash 前缀性、SQL 批次原子、verify 可重开 |
| 脏水 hostile | 各 crate `hostile_*` 单测 | 秒级 | 解析边界（见 `hostile.md`） |

注意种子范围：`FURNACE_SEED` 被 `furnacedb-kv` 的 `test_seed()`（WAL/SST hostile 变异）和 `furnacedb-raft/src/cluster.rs:chaos_test_seed()`（混沌集群/PRNG）读取；`furnacedb-replication` 的混沌测试目前用固定常量种子（`0xBEEC40C5`、`0x9BAC0A05`），不会随环境变量变化。`test_seed` 支持 `0x` 十六进制、前导 0 八进制、十进制，未设置/非法返回 0。

## 4 源码实现

- `crates/furnacedb-kv/src/util.rs`：`test_seed() -> u64` 读 `FURNACE_SEED` 并按前缀解析；`random_seed()` 用时间+进程 id+计数器生成非确定性种子（供需要时使用，不是默认测试种子）。`furnacedb_kv` 顶层 `pub use util::*` 可直接 `furnacedb_kv::test_seed()`。
- `crates/furnacedb-raft/src/cluster.rs`：
  - `Cluster { base_dir, seed, config, size, nodes: HashMap<NodeId, Node>, stores, dbs, dirs, down, isolated, next_req_id, now_ms }` 持有每个节点真实落盘的 `kv::DB` 与 `FurnaceStateMachine`；`open` 建立 `1..=n` 节点，每个节点目录独立。
  - `tick()` 递增 `now_ms += config.tick_ms`、对活节点调用 `Node::tick(now_ms)`、收集 outbox 并按 `down`/`isolated` 丢弃或投递；`tick_n(n)` 循环并在首个错误停止。`leader()` 仅在恰好一个活节点自认 leader 时返回 `Some`。
  - `run_until_leader(max_rounds)` / `wait_committed(index, max_rounds)` / `wait_applied(index, max_rounds)` / `read_on_leader(command, max_rounds)` 都有明确最大轮数并返回 `Result`（超时 `Error::Timeout`）。`wait_applied` 只统计 leader 当前 `voter_addrs` 中、活着且未被隔离的节点，并要求通过检查的 voter 数达到 `quorum = cluster_size/2 + 1` 且全部 `applied_index >= index`（修复旧版空洞成功）。
  - `propose` 生成递增的 `RequestId` 调 leader `Node::propose`；`kill` 关闭并移除活节点、保留磁盘目录；`restart` 从持久化目录 `open_live_node`；`isolate/heal` 双向分区；`read_local` 做可能陈旧的本地读；`raft_metrics()` 把活节点的 `RaftMetrics` 累加。
  - `chaos_test_seed()` 独立解析 `FURNACE_SEED`；测试内 `Prng` 是 xorshift64*，`prng_below` 取模；`settle_leader` 循环 `tick` 直到存在 leader 且其 term ≥ 所有活且未隔离节点的最大 term；静默阶段连续 3 次窗口 `applied_index` 不变才读值。
- `crates/furnacedb-raft/src/node.rs`：`Config` 字段全是毫秒/字节/条目/slot 上限，`validate()` 检查 `max>min`、`min >= 3*heartbeat`、`max_append_bytes>=max_command_bytes`、snapshot_retry/dedup/client_timeout 非零；`RaftMetrics { elections_started, elections_won, heartbeats_sent, appends_sent, snapshots_sent, snapshots_installed, entries_applied, reads_served, client_aborts, requests_deduped }` 与 `add_into`。节点状态/日志/选民/快照全持久化到 `kv::DB`，重启由 `Node::open` 恢复。
- `crates/furnacedb-raft/src/net.rs`：真实回环 TCP 集群测试用 `net_test_config`（500–1000ms 选举 / 50ms 心跳）与重试助手 `propose_with_retry`/`read_on_leader_with_retry`，覆盖三节点选主复制读、leader kill 故障转移、客户端端口/转发、成员 add/remove 传输拆除、进程式关闭重开恢复；`6a0ad94` 与 `807fb27` 修复过这里的墙钟时间与移除节点竞选问题。
- `crates/furnacedb-replication/src/tests/replication_tests.rs` / `primary_backup_tests.rs`：`run_replication_chaos(rng_seed)` 100 轮随机写/删/kill/restart/isolate/heal + 两轮脚本化 failover，逐轮 `check_roles`（至多一主、down 节点 role/lag 为 `None`）与 `commit_index` 单调，终局 heal/选主/`wait_applied` 后验回执精确值、跨节点 `read_stale` 一致与 `lag==0`；`run_pb_chaos(seed)` 80 轮在 `AckPolicy::Majority` 下做写/删/杀/复归，第 50 轮双故障断言写失败不虚假 ack，第 30/65 轮 failover(epoch) 要求代际严格前进。
- `scripts/crash-loop.sh`：`set -m` 让后台循环独享进程组，`kill -9 -- -$WPID` 杀整组；`wait` 后循环 `kill -0 -- -$WPID`（10ms 一次最多 5s）等整组消失，再 `verify` 与 SQL `SELECT`，`awk` 验证批次前缀性、值函数 `v=id*7` 与无重复 id。

## 5 在本仓库的演进

- 历史 Zig 阶段：`6dddbe5` 建 Raft 确定性模拟器 `Cluster.tick`；`d5c22dd` 加 seeded 混沌收敛测试；`680e19e` 主备复制、`aab5739` 复制层混沌 receipts；`104d6f2` 接入 `FURNACE_SEED` 1..6 矩阵；`62ab5c5` 把选举/心跳从拍数改为墙钟毫秒死线并修 `waitApplied` 多数派空洞；`984b230` 每 peer 发送队列；`3b8f473` 单步成员变更；`ca2d80d` 客户端协议/去重；`4db914b` 真 kill-9 crash-loop。记录见 `../.commit/d5c22dd-raft-chaos.md`、`../.commit/aab5739-replication-chaos.md`、`../.commit/62ab5c5-wall-clock-timing.md`。
- Rust 完整移植 `fbaf754`：按 crate 重写，`Cluster` 仍用真实 `kv::DB` + `DbStore` + `FurnaceStateMachine` 落盘；Raft 测试暴露并修复一个原实现也存在的真 bug——`InstallSnapshot` 只删 `old_base+1..snapshot.last_index`，follower 在快照末尾之上的旧持久化日志后缀残留，重启后可能报 `Corruption` 或复活幽灵条目；修复为删除 `old_base+1..max(old_last, snapshot.last_index)` 并新增 `snapshot_install_discards_stale_persisted_suffix`。同时修正混沌测试自身种子漂移：`heal` 后不立刻信 `leader()` 而用 `settle_leader`（要求 leader term 不小于活节点最大 term），并把超时写与已 ack 写分账（`attempted` vs `expected`，最终值需属于尝试集合且不低于最后 ack 版本）。详见 `../.commit/fbaf754-rust-port.md`。
- 后续 `c2c5a15`：补 PR #1 的懒迭代器 parity 与 Linux `/proc/self/fd` reopen；`6a0ad94`：稳定回环 TCP 墙钟网络测试（放大的选举窗口与重试 helper）；`807fb27`：忽略不在本地 voter 配置中的 Campaign 并在 grant 时校验候选人 voter 身份，修“被移除节点用过期配置把合法 leader 赶下台”，并让 crash-loop 等进程组退出（见 `../.commit/c2c5a15-pr1-rust-parity.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`）。

## 6 动手玩

1. 定 seed 复跑 Raft 混沌：

```sh
FURNACE_SEED=1 cargo test -p furnacedb-raft --lib cluster_chaos_converges_with_metrics -- --nocapture
FURNACE_SEED=2 cargo test -p furnacedb-raft --lib cluster_chaos_converges_with_metrics
```

2. seed 1..6 扫描（任一失败即停）：

```sh
for s in 1 2 3 4 5 6; do
  echo "== seed $s =="
  FURNACE_SEED=$s cargo test -p furnacedb-raft --lib cluster_chaos_converges_with_metrics || break
done
```

3. 复制层与主备混沌（固定种子，不受 `FURNACE_SEED` 影响）：

```sh
cargo test -p furnacedb-replication --lib test_replication_chaos_keeps_receipts_roles_and_lag_honest
cargo test -p furnacedb-replication --lib test_pb_chaos_receipts_survive_faults_under_majority
```

4. 真墙钟回环网与整工作区：

```sh
cargo test -p furnacedb-raft --lib net_three_nodes_elect_replicate_and_read
cargo test -p furnacedb-raft --lib net_node_lifecycle_starts_pumps_stops_cleanly
cargo test --workspace
```

5. 真故障（先编 release）：

```sh
cargo build --release --workspace
BIN=./target/release/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 3
```

6. 小 Rust 实验（读取种子并查看默认行为）：

```rust
fn main() {
    let seed = furnacedb_kv::test_seed();
    let cluster_seed = if seed == 0 { 20240 } else { seed };
    println!("FURNACE_SEED={seed} (0 表示默认剧本) -> cluster_seed={cluster_seed}");
    // 对应测试：crates/furnacedb-raft/src/cluster.rs::chaos_test_seed
    let rng_seed = if seed == 0 { 0xC0FFEE } else { seed.wrapping_mul(0x9e3779b97f4a7c15) };
    println!("rng_seed={rng_seed}");
}
```

## 7 自测 4 问

1. **问：确定性模拟和真网络测试是替代关系吗？**
   <details><summary>答案</summary>互补关系。`Cluster` 模拟器没有线程/socket/墙钟，靠逻辑 `tick` 推进，跑得快且完全可复现，擅长抓状态机、日志/提交/成员变更/快照逻辑；`net.rs` 回环 TCP 测试用真实线程、socket、墙钟和发送队列，抓超时、背压、连接生命周期与死锁。两者共享 `Node` 与 wire codec，但覆盖不同失败面。</details>

2. **问：为什么 metrics 也要断言？只看“最后收敛”不够吗？**
   <details><summary>答案</summary>只断言最终 key 值会漏掉“活锁后侥幸收敛”“疯狂重选但最后选出来”“根本没走快照路径”等退化实现。`RaftMetrics` 的下界（选举次数、apply 条目数、read 服务次数、快照收发计数、心跳/append 流量）证明过程真的发生了预期活动；混沌测试刻意把 `snapshot_threshold` 调到 16 并做掉队演练以保证快照路径被踩到。</details>

3. **问：`wait_applied` 为什么要求“leader 当前配置的多数”，而不是“任意一个节点 applied”？**
   <details><summary>答案</summary>Raft 的提交安全依赖多数派：旧实现在跳过 down/isolated 节点时可能零检查就空洞成功，导致超时/未提交的写被误当 ack，随后被新 leader 合法截断，测试却以为“已确认写丢了”。修复后必须找到 leader、确认其当前 `voter_addrs` 中至少 `quorum` 个活且未隔离 voter 已 apply 到该 index，否则继续 tick 直到超时。</details>

4. **问：`settle_leader` 和两本账（expected/attempted）解决什么问题？**
   <details><summary>答案</summary>`heal` 后 `leader()` 可能仍是尚未收到更高 term 消息的旧少数派 leader，若立刻提案会在新多数派选举时被截断；`settle_leader` 等到 leader term 不小于所有活且未隔离节点的最大 term 才继续。两本账解决“已提议但未在短超时内拿到回执的写事后仍可能提交”：精确值只对拿到回执的 `expected` 断言，其余放入 `attempted`/`touched`，只要求最终值属于曾提议的版本集合且不低于最后 ack 版本，并跨节点一致。</details>

## 8 误区与扩展

- **误解“混沌就是随机杀节点”。** 纠正：没有固定种子、没有收敛断言、没有两本账与 metrics 对账的“随机破坏”不是混沌测试。本仓每个 seed 固定一条故障剧本，失败可原样重放；断言必须证明安全（不丢 ack、不分裂）与活性（最终收敛、有 leader）同时成立。
- **误解“模拟器过了就等于真网/真崩溃也过”。** 纠正：模拟器不碰 socket 与墙钟，真网测试覆盖 Kafka-style 超时/背压/连接拆除，crash-loop 覆盖真 SIGKILL 与文件系统持久化；三层缺一不可。反过来，真网测试不稳定时也不能靠调大 sleep 掩盖，`6a0ad94`/`807fb27` 修的是协议与等待条件本身。
- **误解“分区愈合后 key 自动就好了”。** 纠正：愈合只是恢复投递；必须验证 committed 条目最终 apply 到多数派/所有存活节点、快照能追赶掉队节点、回执（receipt）不撒谎。本仓混沌测试在终局做跨节点 `read_stale` 逐 key 对比、`lag==0` 与角色唯一性检查。
- **误解“设置 `FURNACE_SEED` 会改变所有测试”。** 纠正：当前只有读取该环境变量的测试受影响（Raft 混沌 `chaos_test_seed`、KV 的 WAL/SST hostile `test_seed`）；复制层/主备混沌使用各自硬编码种子（`0xBEEC40C5`、`0x9BAC0A05`），改动环境变量不会改变它们。另注意 `scripts/crash-loop.sh` 的随机点是 shell `$RANDOM`，不受 `FURNACE_SEED` 控制。

延伸阅读：[种子与恶意输入](../docs/20-种子与恶意输入.md)、[Raft 深水区](../docs/13-Raft深水区-日志与沙盘.md)、[复制协议数据结构](../.data-structures/replication.md)、[Raft 持久化](../.data-structures/raft-persist.md)、[Raft 混沌手记](../.commit/d5c22dd-raft-chaos.md)、[复制混沌手记](../.commit/aab5739-replication-chaos.md)、[墙钟定时手记](../.commit/62ab5c5-wall-clock-timing.md)、[Rust 移植手记](../.commit/fbaf754-rust-port.md)、[crash-loop 进程组修复](../.commit/807fb27-raft-removal-and-crash-wait.md)、[hostile 测试](hostile.md)、[WAL 恢复](wal-recovery.md)。
