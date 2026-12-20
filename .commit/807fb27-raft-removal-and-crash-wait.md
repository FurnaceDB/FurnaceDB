# 被移除的节点不该再搅局，也别和还没死透的写进程抢 MANIFEST

> 提交：`807fb27` —— `crates/furnacedb-raft/src/node.rs`（忽略非 voter 的
> Campaign、投票时检查候选人属于本地 voter 集，新增单元测试）、
> `crates/furnacedb-raft/src/net.rs`（conf-remove 网络测试改用重试写入并在
> kill 后用 `run_until_leader` 等待合法 leader）、`scripts/crash-loop.sh`
> （SIGKILL 后等待整个进程组消失再 verify）、`README.md`（438 个测试）。

## 为什么做

连续两类“偶发红”在 CI 和本地复现：

1. `net::tests::net_three_nodes_elect_replicate_and_read` 报
   `read_on_leader` 返回 `Err(Aborted)`；同一分支的 CI 还抓到
   `net_conf_change_removes_voter_tears_down_transport` 在
   `kill(fid)` 后 `assert!(c.leader().is_some())` 失败。前者是 loopback
   墙钟测试继承了 40–80ms 仿真选举钟（已在 `6a0ad94` 的配置/重试 helper
   修复并合入本分支）；后者继续追下去发现：被移除的 `fid` 可能还没应用
   removal 条目就仍是旧配置里的 voter；leader 应用 removal 后立刻不再给它
   发心跳/日志，它超时后用**更高 term 的 Campaign** 去拉票，而其余节点
   `on_message` 先按更高 term 自降、`Campaign` grant 又不检查候选人是否在
   自己的 voter 集里——于是已移除节点能把合法 leader 赶下台，甚至在旧配置
   里凑够票后当选，随后测试把它 kill 掉自然就“没有 leader”。
2. CI 的 `crash` job 偶发：
   `No such file or directory (os error 2)` 紧接着
   `CRASH-TEST FAIL: iter 8/10: verify failed`。脚本已用进程组 `kill -9`，
   但 `wait $WPID` 只回收循环子 shell；同进程组的 `$BIN sql` 子进程可能还在
   内核退出路径上（高负载 runner 上更明显），verify 已经打开目录并和它
   并发写/rename 固定的 `MANIFEST.tmp`，于是 verify 撞 `ENOENT`。

## 方案是怎么选出来的

1. **只在测试里重试/加 sleep（不够）**——重试能遮住客户端看到的 `Aborted`，
   但掩盖不了“被移除节点用过期配置竞选、其他节点还给它投票”的成员变更
   安全缺陷；生产集群同样会被骚扰。采用配置修正 + 真实协议修正两层。
2. **忽略所有来自非 voter 的 Raft 消息（试过，弃）**——会破坏
   `append_base_index_zero_rejected_on_compacted_follower` 等直接用
   `open_test_node(2, &[])` 再伪造 `from=1` Append 的单元测试，也会影响
   把旧 leader 消息用于拒绝测试的语义。最终只对 **Campaign**（拉票）在
   term 处理前忽略，并在 grant 处检查候选人属于本地 `voter_addrs`；普通
   Append/Heartbeat/客户端转发不受影响，removed 节点也永远无法成为 leader。
3. **在 `net_conf_change_removes...` 里 kill 前先 sleep 等 `fid` 应用
   removal（弃）**——leader 应用后已把 `fid` 从 peers 里移除，根本不再给
   它发日志，sleep 等不到；正确做法是协议上拒绝其过期竞选，并让测试在
   kill 后用 `run_until_leader(30000)` 等待当前合法 leader，而不是断言
   “kill 后瞬间 `leader()` 必为 Some”。
4. **crash-loop 里 kill 后固定 `sleep 0.1`（弃）**——负载高时仍可能不够，
   负载低时白等。改为轮询 `kill -0 -- -$WPID`：等整个进程组从进程表消失
   （最多 5s）再运行 verify，否则显式失败。

## 关键机制

- `Node::on_message`（`crates/furnacedb-raft/src/node.rs:753`）：对
  `Message::Campaign` 且 `env.from` 不在 `self.voter_addrs` 的信封直接
  `Ok(())`，**在** term 比较/`step_down` 之前返回，所以过期高 term 不会
  逼迫 leader 下台、更不会回投票。其他 RPC 维持原路径。
- `on_follower_message`（`node.rs:1605`）的 `Campaign` grant 再加一道
  `candidate_is_voter` 检查，双保险拒绝不在本地配置里的候选人。
- 新测试 `voter_ignores_campaign_from_removed_node`
  （`node.rs:2901`）：节点 1 的配置是 `{1,3}`；来自已移除节点 2 的
  `term=9` Campaign 不改变 term/voted_for/hard state、不发回复；同一节点
  随后收到合法 voter 3 的 `term=1` Campaign 仍正常投赞成票。
- 网络侧 helper `propose_with_retry`/`read_on_leader_with_retry`
  （`net.rs:2334`，`6a0ad94` 引入）与更大的墙钟选举窗口
  （`net_test_config`，`net.rs:2305`，500–1000ms 选举 / 50ms 心跳）
  合入本分支；`net_conf_change_removes...`（`net.rs:2588`）写入走
  `propose_with_retry`，kill 后用 `run_until_leader(30000)` 并断言
  `leader != fid`。
- `scripts/crash-loop.sh:55`：`wait $WPID` 之后循环 `kill -0 -- -$WPID`
  （每 10ms，最多 5s），确认整个 pgid 不存在才 `verify`；若仍存活则报
  `writer process group survived SIGKILL`。

## 过程中抓到的 bug

- **已移除节点仍能拉票/扰动集群**：见上；根因是旧配置节点未应用 removal +
  投票方不检查候选人成员身份 + 高 term 消息先 `step_down`。已用“拒绝非
  voter 的 Campaign + grant 检查候选人”修复并加单元测试。
- **broad ignore 误伤直连单测**：第一版忽略所有非 voter 的 Raft 消息，
  `append_base_index_zero_rejected_on_compacted_follower` 立即红（该测试
  故意用空 peers 节点接收 `from=1` Append）。缩小到 Campaign 后全绿，保留
  了该 hostile append 回归测试的有效性。
- **crash-loop 进程组清理窗口**：SIGKILL 投递/子进程退出与父 shell `wait`
  返回无先后保证；CI 两次在 iter 8/10 撞出 verify ENOENT。改为等待整个
  pgid 退出；本地 5 轮验证通过，且脚本仍保留不依赖 sleep 的确定性断言。
- 本地并行同时跑种子矩阵与 release 测试时曾看到一批 `AddrInUse`——那是
  两个测试进程共用 20000+ 端口段的人为冲突（不是库 bug），之后单独串行
  复跑种子与 release 均全绿。

## 验证矩阵

- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets
  --all-features`（0 警告）、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace
  --no-deps` 通过。
- `cargo test --workspace` debug 与 release：**438 passed、0 failed**
  （新增 1 个 node 单元测试）；`cargo test -p furnacedb-raft --lib` 92 passed。
- `FURNACE_SEED=1..6` 串行全工作区种子矩阵各 **438/438** 通过。
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 5` 通过；更新后
  脚本先用 `bash -n` 语法检查，再在本地 kill-9 循环跑通。

## 诚实声明

- Campaign 忽略范围仅限发送者不在本地 voter 集的信封；其他 RPC 仍按原
  协议处理以保持既有测试与伪装/旧格式拒绝路径。被移除节点若继续运行，仍
  可能周期性发起无人理会的竞选，直到运维停止它；完整 pre-vote/学习者
  降级策略不在本次范围。
- `net_conf_change_removes...` 在 kill 后用 30s 预算等 leader，语义是
  “removed 节点退出后集群仍能选出/保持 leader”，不是“kill 瞬间 leader
  角色必已同步到测试线程”。
- crash-loop 最多等 5s 让进程组退出；若极端环境连 SIGKILL 后 5s 仍未消失，
  脚本会明确失败而不是带着并发写者继续验证。
- 本次改动仍通过 PR #1（Rust `main` 基线）提交；`main` 上的旧 loopback
  测试在合并前仍可能偶发旧症状。
