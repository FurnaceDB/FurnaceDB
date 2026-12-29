# Raft 去重槽位保持：准入拒绝只回 Abort，不擦别人的台账

> 提交：`b458b05` —— 在 #38 顶部继续处理 Raft 客户端去重审计项。`serve_client_request` 在把准入错误映射成 `Abort` 时调用了 `dedup_cancel(id)`；但 `RequestInFlight`/`RequestIdReused` 说明该 `RequestId` 已有在途槽位或已完成缓存，取消它会破坏去重。工作区测试 519 → **521**。

## 复现的 bug

1. Leader 接受写请求 `id=7`，`dedup_begin` 建 `in_flight` 槽位，条目追加进日志并挂到 `pending_writes`。
2. 客户端超时后用同一 `id=7` 重试；`propose` 返回 `Error::RequestInFlight`。
3. 网络入口 `serve_client_request` 把该错误当准入错误，`abort` 闭包先 `dedup_cancel(7)` 删除仍在执行的槽位，再回 `Abort`。
4. 客户端或另一连接再次用 `id=7` 重试时，`dedup_begin` 看到空台账，返回 `Fresh`，于是又追加一条相同命令；原条目提交后两条都会被状态机应用，造成重复执行。原 pending write 完成时还可能在已被新请求占用的槽位上覆盖响应。
5. `RequestIdReused`（已完成写后同号读/status）同样会被 `dedup_cancel` 清掉 done 缓存；之后同号写会重新执行，而非重放原回执。
6. `abort_client`（pump 侧失败出口）与 candidate/无主 follower 的拒绝也走 `complete_client(..., Abort)`，同样可能擦掉既有 `done` 槽位。

## 修复

- 新增 `Node::reject_client(reply_to, id)`：只 `respond(ClientError::Abort)`，完全不改 `DedupCache`。
- `serve_client_request` 的准入错误分支（`RequestInFlight` / `RequestIdReused` / `CommandTooLarge` / `ReservedCommand` / `TooManyPendingRequests`）改用 `reject_client`：
  - `CommandTooLarge` / `ReservedCommand` 在 `propose` 内已经由 `dedup_cancel` 释放自己刚建的 `Fresh` 槽位（或还没建槽位），不会泄漏；
  - 其余情况保留原槽位语义。
- `on_client_request` 的 candidate 分支、follower 无主分支改用 `reject_client`。
- `abort_client` 改为 `reject_client(LOCAL_CLIENT, id)`；仍保留给 NetNode pump 在 `local_client_request` 硬错误时回 Abort，但不再误删同号槽位。
- `complete_client` 继续只用于“自己拥有槽位”的完成路径（pending writes/reads、follower 转发回包、stepdown abort），行为不变：`ResponseKind::Err` 不缓存。

## 回归测试

- `admission_rejections_preserve_inflight_and_cached_dedup_slots`：
  - 多节点 leader 上发起在途写（未达 quorum，不提交）；
  - 同号同 kind、同号跨 kind 各重试一次，均收到 Abort，且 dedup 槽位仍为 `!done`、`pending_writes` 未丢、日志无新条目；
  - 手动提交原条目后只产生一个写回执，FSM applied 推进到原 index；
  - 完成后同号读被拒绝为 Abort，但 `done` 写缓存仍在；同号写重试重放原 index 且日志长度不变。
- `role_and_manual_aborts_preserve_completed_dedup_results`：
  - 单节点完成写后 step_down 为无主 follower，同号请求被 Abort 但缓存保留；
  - 手动 `abort_client` 也不清缓存；
  - 重新成为 leader 后同号写重试仍返回缓存回执，不追加新条目。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**521 passed / 0 failed**（debug；Raft 109）
- `cargo test --workspace --release --quiet`：**521 passed / 0 failed**
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
- 文档同步：`.algorithms/{raft-aux,raft}.md`、`.data-structures/raft-persist.md`、`docs/26` Raft 护栏段与 5 个测试计数文件。

## 诚实声明

- 修复范围是同一节点、同一 leader 进程内的去重语义；去重表仍在内存，换主/掉电即丢。跨任期精确一次需要把客户端会话/请求回执复制进状态机，仍未实现。
- 被拒绝的请求仍按原协议回 `ERR_CODE_ABORT`（客户端可重试）；没有新增 wire 错误码来区分“另一个在途请求占用”与“临时失败”。客户端按同一 id 重试最终会看到原请求的缓存回执。
- 没有改变 `TooManyPendingRequests` 的容量策略：满表仍只淘汰最老 `done`，全是 `in_flight` 时大声拒绝。
