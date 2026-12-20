# 移除选民测试的 30 秒空等：别把“下标被 noop 复用”当成“移除已生效”

> 提交：`969040c` —— `crates/furnacedb-raft/src/net.rs` 的
> `net_conf_change_removes_voter_tears_down_transport` 改为按真实 peer 表收敛
> 重试提出移除，不再依赖一次性的 `wait_committed(index)` / `wait_applied(index)`。

## 为什么做

文档 PR 的 `chaos-matrix (6)` CI 在极高负载 runner 上偶发：

```
net::tests::net_conf_change_removes_voter_tears_down_transport ... FAILED
thread ... panicked at net.rs:2609:9:
assertion `left == right` failed
  left: Some(true)
 right: Some(false)
...
test result: FAILED. 91 passed; 1 failed ... finished in 37.63s
```

该测试原本在 leader 上 `propose_conf_remove(fid)`，拿到 `rm.index` 后只等
`wait_committed(rm.index)` 与 `wait_applied(rm.index)`，随后循环直到
`current_leader_has_peer(fid) == Some(false)`。`finished in 37.63s` 说明最后
那个 30 秒轮询跑满仍未收敛——此时 leader 的 peer 表里始终还有 `fid`。

根因是**日志下标可被新 leader 的 noop 复用**：提案交上去后若在提交前发生
合法重选，旧 leader 的未提交 conf 条目会被新 leader 的新任期日志截掉；新
leader 会在同一个 `index` 上写自己的 noop 条目并提交。`wait_committed(index)`
只看某节点 `commit_index >= index`，`wait_applied(index)` 只看
`applied_index >= index`，于是两者都返回 `Ok`，但实际生效的条目早已不是
“移除 fid”的 conf 条目，peer 表自然永远不会少 `fid`。在 500–1000ms 墙钟
选举窗 + 几十个测试并行抢占 2 核的慢 runner 上，这种“提案期间换主”会真实
发生。

## 方案是怎么选出来的

1. **继续加大测试选举超时 / 加 sleep（弃）**——只能降低概率；CI 上线程被
   饿几秒并不罕见，且等待型测试本来就应验证真实状态而不是假定“一次提案必中”。
2. **修改 `wait_committed/wait_applied` 语义，让它们校验某个提案的 term 与
   内容（暂不做）**——会影响全仓库测试 helper 的契约：它们目前只接受
   `Index`，用于观测“某个下标已提交/已应用”，语义本身没错；改签名/加
   `Proposal.term` 还要牵动许多调用方。当前只需修这个对“幂等移除提案”敏感
   的测试。
3. **在测试里检查 `c.current_voters()` / `leader.has_peer(fid)`，每轮 pump
   重新提出移除（采用）**——`propose_conf_remove` 对已在途
   （`ConfChangeInFlight`）、已移除（`NotVoter`）、无主（`NoLeader`）返回
   `Err`，忽略即可；一旦真实移除生效并完成 `sync_membership`，
   `current_leader_has_peer(fid)` 变 `false` 就退出。等待的是可观察的集群
   状态而不是某个可能被复用的日志下标，天然免疫领导权切换与下标复用。

## 关键机制

- 测试先 `run_until_leader(30000)` 拿 `lid`，再选一个不同的 `fid`；30s
  预算内每轮：
  - `let has = current_leader_has_peer(&c, fid);`
  - `has == Some(false)` 直接成功退出；
  - 否则若当前有 leader（`has.is_some()`），调用
    `c.propose_conf_remove(fid)` 并忽略 `AlreadyVoter/NotVoter/ConfChangeInFlight/NoLeader`
    等预期错误；leader 为空时只等待选举；
  - `c.pump_all()` 推动 tick/复制/提交/应用/`sync_membership`，sleep 2ms。
- 收敛后再用 `propose_with_retry` + `wait_committed`/`wait_applied` 写
  `rk=rv`，`kill(fid)` 后用 `run_until_leader(30000)` 断言 leader 不是
  `fid`（保持原测试“移除节点后 transport 拆除且集群仍有主”的语义）。
- `NetNode::sync_membership` 在 leader 应用 conf remove 后下一次 `pump`
  里从 `shared.peers` 移除 `fid` 并 `shutdown_peer`，所以
  `current_leader_has_peer` 的 `Some(false)` 正是“真实移除且传输已拆”的
  可观察条件。

## 过程中抓到的 bug

- **测试误判“已提交/已应用”**：`finished in 37.63s` 中 30s 全是无效轮询；
  根因不是 `sync_membership` 没删 peer（它应用后会立即删），而是 conf 提案
  被换主后的同下标 noop 顶替，导致 `wait_*` 返回成功但配置从未改变。改为
  以 `current_leader_has_peer == Some(false)` 为退出条件并幂等重提后，本地
  定向与整套 `furnacedb-raft --lib`（92 passed）通过。
- **没有改库行为**：本提交只改测试，不引入“静默重试隐藏真实移除失败”——
  30s 预算耗尽仍会 `assert_eq!(..., Some(false))` 失败并给出明确输出。

## 验证矩阵

- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`
  通过。
- `cargo test -p furnacedb-raft --lib`：92 passed、0 failed。
- 文档 PR 两套 workflow 的 `chaos-matrix (6)` 之前均因该断言失败；修复后
  重跑 CI 验证（`FURNACE_SEED` 1..6 全工作区）。

## 诚实声明

- 修复的是**测试对日志下标的过度信任**，而不是放宽断言；测试仍要求最终
  真实 peer 表不再含被移除节点，并检查 kill 后仍有合法 leader。
- `wait_committed(index)` / `wait_applied(index)` 的公共 helper 语义保持
  不变；若后续测试需要判断“我这次提案的 term 内容是否还在新 leader 日志
  里”，应另行增加带 term/内容校验的 helper，而不是把本测试的重试逻辑当
  作提案成功保证。
- 本提交与文档翻新同处 PR #5 分支，仅为让 CI 在慢 runner 上稳定通过；
  主线的 Raft 协议与持久化格式未变。
