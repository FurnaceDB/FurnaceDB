# 退化修复：别让回环 TCP 测试用仿真器的 40ms 选举钟

> 提交：`824c2ae` —— `crates/furnacedb-raft/src/net.rs` 测试模块：调整
> `net_test_config()` 的选举/心跳时间窗，新增 `propose_with_retry` /
> `read_on_leader_with_retry`，并让三节点读写、leader kill、重启持久化测试
> 使用它们。

## 为什么做

CI/本地偶发：

```
net::tests::net_three_nodes_elect_replicate_and_read ... FAILED
panicked at crates/furnacedb-raft/src/net.rs:2488:74:
called `Result::unwrap()` on an `Err` value: Aborted
```

`read_on_leader` 返回 `Aborted` 不是坏数据，而是 Raft 的合法响应：ReadIndex
等待期间 leader 收到更高任期消息下台，`abort_pending` 把所有 pending read
以 `ClientError::Abort` 完成。问题出在测试配置——`net_test_config()` 直接继承
`Config::for_tests()` 的 40–80ms 选举超时，这是给**确定性 tick 模拟器**用的；
而 TCP loopback 节点走真实 `wall_now_ms()`，初始 dial 失败后的退避是 0..100ms
全抖动再加上 dial 循环 50ms 轮询，并且出站 stream 未建立时 sender 会按协议
丢弃消息。于是 follower 可能在 leader 的 outbound 连接建好前就超时竞选，
带着更高 term 的 Campaign 一送达，正在进行的 leader/read 就下台。

## 方案是怎么选出来的

1. **只在失败断言处重试 `read_on_leader`（不够）**——只能遮住这一条路径；
   `propose` 遇到 `NoLeader`、conf change 测试、重启测试同样可能在窗口里被
   合法重选打断。最终配置和 helper 两层都做。
2. **把回环测试串行化或加 sleep（弃）**——只降低并发争抢概率，改变不了
   “选举超时 < dial 退避 + 线程调度暂停”的根本时间关系，还拖慢测试。
3. **改生产 `Config::default()`（弃）**——生产默认 150/300ms 是延迟取舍；
   不该为了 loopback 测试把真实集群的选举调慢。
4. **采用**：`net_test_config()` 显式设 `election_timeout_min_ms=500`、
   `max=1000`、`heartbeat_interval_ms=50`（满足 `min >= 3*heartbeat`），给初始
   dial 与加载机器上的调度暂停留足余量；测试侧新增
   `propose_with_retry`/`read_on_leader_with_retry`，只对
   `NoLeader`/`Aborted` 这类**可重试的临时状态**在 30s 预算内 pump 到新
   leader 再试，仍把 `Timeout`/其他错误直接 panic 暴露。

## 关键机制

- `net_test_config()`（`crates/furnacedb-raft/src/net.rs:2305`）仍复用
  `Config::for_tests()` 的尺寸/去重配置，只覆盖墙钟时间参数；
  `client_timeout_ms=500` 保持不变。
- `propose_with_retry`（`net.rs:2334`）在 `Error::NoLeader` 时用剩余预算调用
  `run_until_leader`（该函数内部会 `pump_all` 推动真实定时器），拿到 leader
  后重试同一命令（测试的 write id 由 `NetCluster::propose` 每次新分配，不使用
  同一 id 重放；这里只关心把新写提交成功）。
- `read_on_leader_with_retry`（`net.rs:2350`）在 `Aborted`/`NoLeader` 时先
  等稳定 leader，再重新发起 ReadIndex；绝不把旧答案当真。
- 三节点读写、leader kill failover、close/reopen 持久化测试改用 helper；
  普通写仍走真实 socket/Raft。

## 过程中抓到的 bug

- **复现/根因确认**：临时在 leader 选举并提交后让测试线程
  `thread::sleep(120ms)`（期间不 pump），再用旧 40–80ms 配置读：
  4/5 次返回 `Err(Aborted)`，与报告完全一致；换成新 500–1000ms 配置后
  5/5 次返回 `Ok`。这证明不是状态机/ReadIndex 数据错误，而是测试配置的
  墙钟超时短于一次调度停顿/连接建立窗口。
- 复现用的临时探针已删除，没有留在永久测试里（避免引入睡眠型测试）。

## 验证矩阵

- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets` 通过。
- `cargo test -p furnacedb-raft --lib`：91 passed（全量 raft 测试约 1.7s）；
  `cargo test --workspace`：435 passed、0 failed（该提交时点）。
- 旧配置 120ms 停顿探针 4/5 失败（`Err(Aborted)`）→ 新配置 5/5 通过。
- 后续提交（`f3d56a3`）后全工作区回归 437 passed、0 failed。

## 诚实声明

- 测试配置放宽会让首次选举等待 0.5–1s，换来真实 socket/线程测试在慢速
  runner 上不再因调度抖动假失败；生产默认值不变。
- 重试 helper 只处于测试模块，面向 `NoLeader`/`Aborted` 临时状态；库 API
  仍如实返回 `Aborted`，由真实客户端负责重试（TCP `Client` 本身已做
  attempts 重试）。
- 极端情况下若整个进程被暂停超过 1s，仍可能发生合法重选；helper 的 30s
  预算会等到新 leader 后成功，不掩盖真正的死锁（会以 `Timeout` panic）。
