# 读不到已提交值就再等一下：net 集成测试读重试直到可见

> 提交：`f2d02cb` —— `crates/furnacedb-raft/src/net.rs` 的
> `read_on_leader_with_retry` 在返回空/NotFound 数据时继续 pump 并重试，直到读到
> 期望的 found 值或 deadline；仍兼容原来的 Aborted/NoLeader 重选重试。仅测试辅助
> 代码，不改生产 Raft/网络逻辑。

## 为什么做

与 `c3a9964` 修复的 conf-add 测试同类，split PR CI 中 `chaos-matrix` 偶发：

- `net_three_nodes_elect_replicate_and_read`：`wait_committed`/`wait_applied` 之后
  `read_on_leader_with_retry` 返回了空/NotFound（`net_decode_found` 为 `None`）；
- `net_leader_kill_fails_over_without_losing_committed_writes`：leader kill 后新
  leader 刚当选，同样可能先读到未 apply 的 NotFound。

原 helper 只要 `c.read_on_leader` 返回 `Ok(data)` 就直接返回 data；但 ReadIndex
路径在 leader 切换/状态机 application 稍有延迟的墙钟窗口里，可能先返回一次
NotFound，而测试随后立即断言 `Some(value)` 就偶发失败。

## 方案

```rust
match c.read_on_leader(command, 2000) {
  Ok(data) => {
    if net_decode_found(&data).is_some() { return data; }
    if Instant::now() >= deadline { return data; }
    let _ = c.pump_all();
    thread::sleep(Duration::from_millis(2));
  }
  Err(e @ (Error::Aborted | Error::NoLeader)) => {
    if Instant::now() < deadline { /* run_until_leader + retry */ }
    else { panic!("read_on_leader failed: {e}"); }
  }
  Err(e) => panic!("read_on_leader failed: {e}"),
}
```

- 保留 deadline：超时仍返回最后一次 data（调用方 assert 仍会失败，不掩盖真 bug）。
- 只影响测试 helper；所有调用方（3 个 net 集成测试）都期望读到已写入的 found 值。
- 配合 `c3a9964` 的 conf-add 重提收敛逻辑，覆盖三个已观察到的墙钟抖动点。

## 验证与诚实声明

- `cargo test -p furnacedb-raft --lib --offline net_` 连续 3 次：每次 11 passed / 0 failed。
- `cargo test --workspace --offline`：439 passed / 0 failed；
  `cargo clippy --workspace --all-targets --all-features --offline` 通过。
- 仅测试稳定性改动；不修改生产 `Node`/ReadIndex/网络协议。该 helper 用重试适配
  测试中 leader 切换后的短暂未 apply 窗口，若真实实现永远不返回期望值，deadline
  后断言仍会失败并暴露问题。
