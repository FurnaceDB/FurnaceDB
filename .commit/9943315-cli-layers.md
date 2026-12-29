# CLI 分房住：解析、会话、命令、格式化各归其位，并修掉 vecbench 与随机数边界

> 提交：`9943315` —— 将 `furnacedb-cli` 的 `lib.rs`（545 行）拆为 `command.rs`、`session.rs`、`format.rs` 与 `commands/{mod,kv,admin,sql,bench}.rs`；把只服务 `vecbench` 的 `go_rand.rs`（786 行）收进 `commands/bench/`。公开 API（`run`、`CliError`、`USAGE`）不变。同时修复三个审计问题：`GoRand::intn` 大整数溢出的回退分支、`vecbench` 复用旧库/累计指标错误与污染目标目录、命令成功输出早于 `sync_all/close`。新增 3 个回归测试。

## 为什么做

审计 `furnacedb-cli` 时，文件职责与行为边界混在一起：

1. **一个文件装下全部**：`lib.rs` 同时做参数解析、13 个动词实现、SQL 结果渲染、benchmark 数据生成和 stdout/stderr 副作用。`go_rand.rs` 有 607 项静态表，只被 `vecbench` 使用，却挂在 crate 根模块。
2. **`GoRand::intn` 64 位回退溢出**：旧代码 `let max = i64::MAX - (1u64 << 63) as i64 % n;`，其中 `(1<<63) as i64` 是 `i64::MIN`，取模可能为负/零，`i64::MAX - 负数` 在 debug 下 panic、release 下回绕成负数，可能让 `while v > max` 永不结束。虽然目前 vecbench 只传小 `n`，这是确定的潜在挂死/崩溃点。
3. **`vecbench` 统计与隔离都错**：`cand_before` 计算后被丢弃，`candidates_per_q` 和 `vec_index_scans < NQ` 用生命周期累计值；同时直接在用户给的 `<dir>` 建表，重复运行因 `CREATE TABLE` 冲突失败，并永久留下 benchmark 数据。
4. **“成功”先于持久化**：`put`/`delete` 先写 `ok\n` 再 `sync_all`，忽略 `close()` 错误；若 fsync 失败，shell 用户已经看到成功标记。`get` 也在错误路径丢失 close 错误。
5. **SQL 文本渲染走 UTF-8 假设**：审计时若直接把渲染结果收进 `String`，非 UTF-8 文本会改变原行为；实现中改用 `Vec<u8>` 逐字节拼接，保留原始输出语义。

## 方案是怎么选出来的

- **采用：按“输入 → 生命周期 → 命令族 → 输出”四层拆文件**
  - `command.rs` 把 argv 解析成借用的 `Command<'_>` 枚举：参数个数、`bench`/`vecbench` 数值范围都在打开 DB 之前校验；`sql` 在这里 `join(" ")`，执行层不接触 argv。
  - `session.rs` 提供 `DbSession`：`finish(self)` 先 `sync_all()` 再 `close()`，两个错误按顺序传播（即使 sync 失败也会调用 close 释放资源）。正常路径显式 `finish`；提前返回的错误路径由 `Drop` 兜底 `close`。
  - `commands/{kv,admin,sql,bench}.rs` 每族只组合对应引擎 API；`commands/mod.rs` 是唯一的 13 动词分发表。
  - `format.rs` 只放 `format_g` 和 `write_str`；`format_g` 单测跟随移动。SQL 回退分类单测放 `commands/sql.rs`；`GoRand` 单测随文件放进 `commands/bench/go_rand.rs`。
  - 成功输出策略：`put/delete/compact/checkpoint/ingest` 在 `session.finish()?` 之后才写 `ok`；`get` 先把结果/错误存下，`finish` 成功后写值或返回 `KeyNotFound`；`verify/dump/check/sql/bench` 先在内存构造输出，`finish` 后再写。`scan` 为避免大结果全量进内存仍流式写，但 `finish` 失败会返回错误。
  - `vecbench` 隔离：用 `<dir>.vecbench-<pid>-<id>` 作为临时 DB 目录，`ScratchDir::Drop` 无条件 `remove_dir_all`。`<dir>` 本身不创建/不修改，重复运行不再撞 `CREATE TABLE`。
  - `vecbench` 指标：在 `CREATE VECTOR INDEX` 后、IVF 查询前取 `before = db.get_metrics()`，查询后取 `after`，校验 `after.vec_index_scans - before.vec_index_scans >= NQ`，`candidates_per_q = (after.vec_candidates - before.vec_candidates) / scan_delta`。
  - `GoRand::intn`：按 Go `Int63n` 语义用无符号 `(1u64 << 63) % n` 算拒绝上界；`n > i32::MAX` 时断言不超过 `i64::MAX`（Go `Intn` 的 int64 范围），Power-of-two 分支也用 `int63() as u64 & (n-1)`，避免任何符号回绕。
- **备选一：保留单文件，仅把 commands 拆成 `lib/` 子模块**。否决：`command` 解析、DB 会话、benchmark 专属 PRNG 与 SQL 渲染仍是不同变化原因，混在一起后续 review 和测试都不聚焦。
- **备选二：`vecbench` 直接清空/重建 `<dir>`**。否决：会破坏用户传入的既有数据库；临时 scratch 目录更安全，且测试确认目标库内容保持不变。
- **备选三：`DbSession::finish` 只用 `close()` 不单独 `sync_all()`**。否决：`close_locked` 只在 `dirty` 时 sync，且我们希望显式区分“flush 失败”和“释放失败”的返回值顺序；先 `sync_all()` 再 `close()` 使错误来源更清晰，且 close 失败不会因 `?` 被跳过。
- **备选四：把 `GoRand` 移到 `benches/` 或 feature-gate**。本 PR 不做：`vecbench` 是内置第 12 个动词，必须在默认构建可用；先把它收进 `commands/bench/`，避免污染 crate 顶层。

## 关键机制与改动点

- 新增 `src/command.rs`（`Command` 枚举 + `parse` + 参数校验测试），`src/session.rs`（`DbSession`），`src/format.rs`（`format_g`/`write_str`）。
- 新增 `src/commands/{mod,kv,admin,sql,bench}.rs`；移动 `go_rand.rs` 到 `src/commands/bench/go_rand.rs`。
- `lib.rs` 仅保留公开 `run/USAGE/CliError` 与模块声明；`run` 变成 `parse` + `dispatch` 两行。
- `commands/sql.rs:render_result` 返回 `Vec<u8>`，Text 原样输出，Blob 大写十六进制，VECTOR 用 `sql::render_vec`，REAL 用 `format_g`。
- `commands/bench.rs:vecbench` 使用 `ScratchDir` 隔离 + `get_metrics` 前后差值；新增 `cli_vecbench_isolated_and_reusable` 集成测试，验证连续两次运行、目标 DB `keep=me` 保持、scratch 清理。
- `go_rand.rs:intn` 修复溢出公式；新增 `intn_large_reference_matches_go`，用 Go 参考输出校验 `n=3e9/4e9/1<<32`。

## 过程中抓到的 bug / 设计取舍

1. **SQL 文本的字节保真**：初版把渲染结果放进 `String` 并对 `Value::Text` 做 UTF-8 检查；review 时发现原实现直接 `out.write_all(b)`，可能输出非 UTF-8 字节，因此改为 `Vec<u8>` 拼接，不引入新的错误路径。
2. **`vecbench` 重复运行**：旧测试只跑 fresh dir；新测试先真实写入库再跑 vecbench，确认 scratch 路径选择不会覆盖或打开目标库。
3. **测试数量**：CLI 原 3 单元 + 11 集成 = 14；本 PR 后 5 单元 + 12 集成 = 17，工作区基线 483 → 486。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy -p furnacedb-cli --all-targets -- -D warnings`
- `cargo test -p furnacedb-cli --quiet`：unit 5 passed + integration 12 passed
- 全工作区回归见后续合并前质量门（本 PR 未改其他 crate 行为；`run/USAGE/CliError` 签名不变）。
- 文档同步：`docs/26-架构分层与职责边界.md` CLI 模块表、`.algorithms/sql.md`、`.data-structures/vector-index.md`、各 README/地图测试计数。

## 诚实声明

- `vecbench` 的 `<dir>` 语义从“直接作为 benchmark DB”改为“scratch 路径前缀”，不再在目标目录留下数据；这修正了“复用即失败/污染用户库”，但依赖旧副作用的脚本需改用 `sql` 或库 API 自己建库。
- 参数解析保留了原 CLI 对 `bench`/`vecbench` 多余尾部参数忽略的行为（与原实现一致），只校验出现的首个数值参数。
- `scan` 仍流式输出后再检查 `finish` 错误；若打包写 stdout 失败，已输出的前缀无法撤回。要保证全有或全无输出需要先缓冲全部结果，可能显著增加内存，本 PR 不做。
- `DbSession::Drop` 只尽力 `close`，不报告错误；只有显式 `finish` 路径保证错误可见。命令在业务操作失败时直接返回原错误，不再额外覆盖 close 错误。
