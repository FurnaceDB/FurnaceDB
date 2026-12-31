# 查询资源预算：让执行器有边界、可取消、可解释

> 对应 issue：#46（PR-46）· 依赖 #45 pipeline。

## 为什么做

PR-45 的流水线解决了全量物化，但大表排序/分组/JOIN 仍可无限占用内存，查询无法在长时间执行中
取消或限时，且 `EXPLAIN ANALYZE` 只有总计行数/耗时。PR-46 在 `ExecCtx` 上加入统一预算、
取消/超时检查点与算子 profile。

## 关键设计

1. **公开 API (`query/`)**：`QueryLimits { max_rows_read, max_result_rows, max_memory_bytes,
   max_execution_time }`、`CancelToken(Arc<AtomicBool>)`、`QueryOptions`、
   `QueryProfile / OperatorProfile / OperatorKind`、`Resource`。`SQL::set_limits` 设置会话默认；
   `query()` 使用会话 limits + 新 token；`query_with_options` 单次覆盖；`last_profile()` 返回
   最近成功查询的 profile（查询开始清空，失败保持 None）。
2. **Typed errors**：`Error::ResourceExhausted { resource, limit, observed }`、
   `Error::QueryTimeout { limit_ms }`、`Error::QueryCancelled`，新增 Display 与 `Resource` 名称，
   保持 `Clone + PartialEq + Eq`。
3. **检查点与优先级**：`ExecCtx::checkpoint` 先查取消、再查 deadline（`Instant::checked_add`，
   `Duration::ZERO` 立即超时）；`ProfiledOperator` 在每次 `next_batch` 入口调用检查点并记录
   耗时/输出行/批次数；`TableStreamSource` 每取一行也检查，使大表扫描/连接可被取消或超时中断
   （单次大值解码/表达式/阻塞锁等待仍不可抢占，文档说明）。
4. **行数/结果限额**：ScanSource（Table/Vec）逐行/逐批累计 `rows_read` 并检查
   `max_rows_read`（过滤前）；pipeline 驱动在收集最终结果前逐行检查 `max_result_rows`；
   `query_with_options` 末尾再对全部路径（含 EXPLAIN / legacy 回退）做结果行数兜底。
5. **内存估算**：`BatchConfig` 限制单批大小；阻塞算子（Order、Aggregate 组表、Distinct
   哈希集、Join 右侧物化）与结果集行通过 `ExecCtx::report_memory(current)` 上报**当前保留状态
   估算**（绝对值覆盖而非增量，按当前算子节点槽位更新，避免手动加减失配），超出
   `max_memory_bytes` 返回 `ResourceExhausted(MemoryBytes)`；同时记录各算子/整查询峰值。
   不追求 allocator 精确 RSS（文档明示逻辑估算）。
6. **Profile 接线**：流水线构建时为每个算子登记 `OpDescriptor` 并用 `ProfiledOperator` 包装，
   profile 的 `operators` 按稳定创建顺序记录 `kind/name/rows_out/batches_out/elapsed_us/
   peak_memory_bytes`；`QueryProfile` 记录 `elapsed_us/rows_read/result_rows/peak_memory_bytes`。
   无 limits 的快速 stream 路径（`select/stream.rs`）仍轮询取消，带 limits 时自动走 pipeline；
   回退 legacy 时 `query_with_options` 填入轻量 summary profile.

## 验证

- 新增 `tests/limits.rs`：行数/结果行边界（limit-1/limit/limit+1）、过滤前计数、session 默认
  limits 与单次覆盖、generous budget 成功、内存限额覆盖 ORDER/GROUP/DISTINCT/JOIN/result sink、
  零时长超时、预取消与取消优先于超时、guard 恢复后会话可用、profile 算子统计/峰值内存/失败清空、
  `EXPLAIN ANALYZE` 受 limits 保护。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets`、`cargo test --workspace`
  通过；不涉及存储格式/公开 SQL 事务语义变更。
