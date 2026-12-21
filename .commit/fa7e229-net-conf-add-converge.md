# 让加入节点的测试也学会等收敛：conf-add 重试直到 joiner 真成为 voter

> 提交：`fa7e229` —— `crates/furnacedb-raft/src/net.rs` 的测试
> `net_conf_change_adds_voter_over_the_wire`：去掉“一次 `propose_conf_add` +
> `wait_committed` 就假定成功”的写法，改为在真实 joiner voter 表收敛前反复在
> 当前 leader 上重提 conf-add 并持续 pump；写后读节点 4 也循环 pump 直到看到
> `mv2`。仅测试同步逻辑，不改生产 Raft 协议/状态机。

## 为什么做

PR #7 的 CI 里 `chaos-matrix (1)`（`FURNACE_SEED=1`）偶发失败：

```text
thread 'net::tests::net_conf_change_adds_voter_over_the_wire' panicked at crates/furnacedb-raft/src/net.rs:2575:9:
joiner did not become a voter
```

同一个提交的另一次 CI run 上该测试通过，属于墙钟/TCP 时序抖动而不是新读路径
逻辑回归。看测试原流程：

```text
open 3-node NetCluster -> run_until_leader
propose SET + wait_committed/applied
join_node(4, voters)
add = propose_conf_add(4, addr)        // 只提一次
wait_committed(add.index, 30s)          // 只看任一节点 commit_index >= index
loop 30s: pump_all + sleep 2ms
assert!(node_is_voter(4))
```

问题与之前 `net_conf_change_removes_voter_tears_down_transport`（`969040c`）同类：

- `wait_committed` 只检查任一存活节点的 `commit_index >= index`；负载下 leader
  切换/日志分叉可能让这次未提交的 conf entry 被新 leader 的 noop/后续条目覆盖，
  或 joiner 暂时没收到已经提交的成员变更；`wait_committed` 仍可能先返回 Ok。
- 原测试之后只是 `pump_all` 等待 joiner 自己的 voter 表变化，但**不再重新提交**
  conf-add；一旦刚才那条被覆盖/丢失，等到 30 秒 deadline 也永远不会收敛。
- 最后 `read_local(4, ...)` 也只在 `wait_committed/wait_applied`（任一节点）后
  读一次；joiner 可能比 leader 晚一点应用新条目，同样存在时序窗口。

## 方案选择

1. **拉长 sleep/超时（弃）** —— 如果 conf entry 已经被覆盖，等再久也不会生效；
   只能降低偶现率，不能修语义。
2. **把 `wait_committed` 改成等所有节点 committed（弃）** —— 会改公共测试辅助
   语义，且其他测试/真实场景允许 follower 滞后；conf change 测试应检查真实
   成员表收敛。
3. **在等待循环里反复重提 conf-add，并持续 pump（采用）** —— 与
   `net_conf_change_removes_voter_tears_down_transport` 已有的收敛式写法一致：
   - 每轮若存在 leader 就 `let _ = c.propose_conf_add(4, addr.as_bytes());`
     （重提时返回 AlreadyVoter/in-flight/NoLeader 都是可预期错误，忽略并继续）；
   - 每轮 `c.pump_all()` + sleep 2ms；
   - 直到 `node_is_voter(&c, 4)` 为真，再 `assert!`；
   - 后续 `propose` 改用 `propose_with_retry`，写后在 deadline 内循环 pump 并
     `read_local(4, GET mk2)` 直到读到 `mv2`。

## 验证

- 目标测试连续跑 10 次：`net_conf_change_adds_voter_over_the_wire` 10/10 通过。
- `cargo test --workspace --offline`：**450 passed、0 failed**。
- 仅测试代码改动；生产 `Node/NetCluster` 协议、编码、存储均未改变。CI 重新
  运行后应不再因单次 conf-add 被覆盖而偶发红；若未来仍有真实成员变更 bug，
  `assert!(node_is_voter)` 会在 deadline 后明确失败而不是被掩盖。
- 诚实声明：该修复把测试从“假设一次提交必达”变为“验证成员表最终收敛”，
  仍依赖 30s deadline；若生产代码真的无法收敛，测试仍会失败并暴露问题。
