# 系统观察虚表与 KV 元数据 API（50A）

> 对应 issue：#50（PR-50A，`Refs #50`）· 栈在 #49C 之上。

## 内容

- KV 层 `options/stats.rs`：
  - 新增 `MetricKind { Counter, Gauge }` / `MetricSample { name, value, kind }`；
    `Metrics::snapshot_pairs()` 对 `Metrics` 做**穷尽解构**（新增字段会编译失败提醒同步），
    输出按 `name` 字典序稳定排序；`live_sst_files/live_memtable_bytes/pinned_snapshots/
    active_locks/lock_waiters` 为 gauge，其余为 counter，并附单测。
  - 新增 `PartInfo`（file_num/level/size_bytes/num_entries/num_blocks/stats_bytes/
    smallest_user/largest_user/smallest_seq/largest_seq）与 `LevelInfo`。
- KV 层 `db/parts.rs`：
  - `DB::parts()`：只读 manifest `Version.levels` 的 `FileMeta` + 可选 `.sst.stats` sidecar
    （复用二进制的 `load_sst_stats` 身份/CRC 校验）；**绝不调用 `get_cached_reader_locked`/
    `ensure_entries`/打开 SST data block**。sidecar 缺失/损坏/不匹配时 `num_entries/
    num_blocks/stats_bytes` 均为 `None`（SQL NULL），边界 key 解码失败为 NULL。
  - `DB::level_infos()`：固定 7 层 `num_files`/`size_bytes`（`Version::level_size`）。
- SQL 层 `select/views.rs` 重构为注册表（`ViewDef { name, cols, rows }` + `VIEWS`）：
  - 原有 `sql_catalog`/`sql_indexes` 逻辑移入 `views/catalog.rs`（继续走事务 `s_scan`）；
  - `views/parts.rs`：`sql_parts` 10 列，metadata-only；
  - `views/levels.rs`：`sql_levels` 固定 7 行（空层也输出）；
  - `views/metrics.rs`：`sql_metrics` 三列 `name/value/kind`（u64→i64 饱和转换 helper）；
  - 统一绑定 helper（text/int/u64/opt_u64/opt_blob/null）在 `views.rs`；
    `select.rs::bind_table`、`pipeline.rs`、`stream.rs`、`explain.rs` 全部通过注册表识别系统视图。
  - 保留字：`CREATE TABLE` 对所有注册视图名报 `ReservedName`；`load_schema` 对其报
    `TableNotFound`；视图 JOIN 仍报 `UnsupportedJoin`；视图不参与前缀/行锁与事务快照（除
    `sql_catalog`/`sql_indexes` 保持既有 `s_scan` 语义）。
- 测试：
  - `tests/views.rs`：`sql_parts` 与 `DB::parts()` 逐列对拍、filter/order/limit/alias；查询
    `sql_parts` 前后 `sst_reads` 不变（metadata-only）；删除 sidecar/写坏 sidecar 时
    `num_entries/num_blocks/stats_bytes` 为 NULL；**删除 SST data 文件后 `sql_parts` 仍返回
    manifest 元数据**；`sql_levels` 7 层与 `DB::level_infos()` 对拍；`sql_metrics` 名称/kind/
    排序/过滤/COUNT 与 `snapshot_pairs()` 对拍；五个视图名保留与 JOIN 拒绝。
  - KV `options/tests.rs`：`snapshot_pairs()` 穷尽/排序/counter-gauge 分类。

## 验证

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
