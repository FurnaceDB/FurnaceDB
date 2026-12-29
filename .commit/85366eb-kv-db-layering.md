# 给 KV 大脑分房间：DB 分层、事务簿记收口与持久化补漏

> 提交：`85366eb` —— 把 5500 行的 `crates/furnacedb-kv/src/db.rs` 拆成 199 行的装配根与 `src/db/` 下 11 个职责模块；新增 `db/txn.rs:TxnTracker`；把区间侧车逻辑收进 `db/keyspans.rs` 并补齐崩溃/损坏/checkpoint 边界。文档同步新增 `docs/26-架构分层与职责边界.md`。

## 为什么做

`db.rs` 原本把 30 多个字段的 `DbInner`、启动恢复、点查、写批、事务/锁、flush、compaction、checkpoint、统计和 2100 行测试全部塞在一个文件里。读者要找一个不变量，得在 5500 行里上下跳；事务相关字段（`active_txns`、`recent_writes`、`locks`、`pending_unique`、`last_range_seq`）散落在 `DbInner`，新增锁维度时每个 PR 都要在这些字段之间穿插；`flush` 与侧车落盘顺序也埋在同一大段里，难以一眼看出“删除 WAL 之前必须先让 `RANGEKEYS` 落稳”。

拆分本身不是目的：**让每个模块只拥有一类状态与不变量，顺手在迁移过程中把原来因“藏在巨大函数里”而漏掉的持久化错误修掉**。

## 方案是怎么选出来的

- **采用：保留 `db.rs` 作为装配根 + `src/db/*.rs` 子模块**。Rust 的模块文件可以拥有子目录，`fdb-kv::db::DB`、`DbStore`、`Snapshot` 等外部路径不变；`db.rs` 只留 `DB`/`DbInner`/公开 DTO 与 `lock_inner/run/run_plain`，其余方法以 `impl DbInner`/`impl DB` 分到 `open/write/read/txn/keyspans/flush/compact/maintenance/events/helpers/store`，测试整体移到 `db/tests.rs`。文件大小从 5529 行降到根文件 199 行，最大子模块 642 行（不含测试）。
  - 备选一：只加章节注释、不拆文件。否决：`run`/`commit`/`flush` 仍然跨越上千行，review 与冲突面不会缩小。
  - 备选二：把 DB 再拆成一个新 crate（如 `furnacedb-db`）。否决：会制造 `kv`/`db` 之间的循环依赖或大量 `pub(crate)` 桥接，且与既有 Cargo workspace 的七层边界不一致；本次先做 crate 内分层。
  - 备选三：把事务簿记继续留在 `DbInner` 字段里，只把方法分文件。否决：字段仍跨 `write`/`flush`/`txn`/`maintenance` 直接读写，无法形成审计边界；所以抽出 `TxnTracker`。

- **采用：`TxnTracker` 统一持有事务状态**。`DbInner` 只保留一个 `txns: TxnTracker`，其字段为 `active`、`recent_writes`、`last_range_seq`、`pending_unique`、`locks`、`next_id`。冲突查询、唯一占位、提交记录、裁剪与注销都由 tracker 自己完成；`commit_txn_locked` 只编排“先查写集/范围/读集/前缀/schema，最后 `apply_locked`”。
  - 备选：为锁、unique、冲突索引分别建三个独立结构再在 `DB` 门面里拼。否决：它们必须在同一个 `Mutex<DbInner>` 下一起检查/清理，分开后容易出现某条错误路径漏清一个；一个 tracker 的 `unregister` 天然覆盖全部清理。

## 关键机制

- **模块职责与依赖方向**（详见 `docs/26-架构分层与职责边界.md` §2）：
  - `open` 只负责 MANIFEST 读取与 WAL 重放到 replay memtable；
  - `write` 负责 batch 校验、WAL 追加、memtable 应用、区间删物化与轮转触发；
  - `read` 负责跨层点查折叠、blob 解析、reader/镜像缓存、懒迭代器与快照；
  - `txn` 负责 `TxnTracker`、单锁提交校验与 `Condvar` 阻塞等待；
  - `keyspans` 负责 `RANGEDELS/RANGEKEYS` 侧车编解码；
  - `flush` / `compact` / `maintenance` 分别负责 flush、compaction 与运维入口；
  - `events` 延迟回调入队，`helpers` 只放纯工具，`store` 实现 `KvStore` 窄接口。
- **无锁泄漏的等待循环**：`DB::acquire_resource_lock` 的“尝试授予 → 入队 → `Condvar` 等待 → 超时/关闭/死锁清理”留在 `db/txn.rs`；`g.txns.locks` 在每轮重新加锁后重新检查 `TxnTracker.live`、队列位置与 deadline。`TxnTracker::unregister` 一次完成“移除活跃事务 → `locks.release_all` → 清 `pending_unique` → 按 `last_seq` 裁剪 `recent_writes`”，`DB::unregister_txn` 释放锁后 `notify_all`。
- **侧车先于 WAL 删除**：`apply_locked` 遇到任何 `range_dels`/`range_keys` 时置 `keyspans_dirty = true`。`flush::remove_flushed_wals_locked` 在删除旧 `.log` 之前调用 `keyspans::persist_keyspans_if_dirty_locked()`；`persist_keyspans_locked` 用 `.tmp + write + fsync + rename` 分别原子替换 `RANGEDELS`/`RANGEKEYS`，成功后才清 dirty 标志。
- **严格侧车解析**：`db/keyspans.rs` 的 `SidecarReader` 用 `checked_slice`/`decode_uvarint` 逐字段读取，校验头长度、记录截断、尾随垃圾、`kind` 范围（1..=3）与 `start < end`；文件不存在返回空，损坏返回 `Error::Corruption` 让 `DB::open` 失败。
- **checkpoint fail-fast**：`maintenance::checkpoint_locked` 先 `flush_locked`，可写库再 `persist_keyspans_if_dirty_locked`；随后扫描活 SST 时任何 reader/entries 错误都用 `?` 上抛，活 Blob 读取失败或缺失返回 `Corruption`，侧车读取非 `NotFound` 错误也上抛。它宁可让备份失败，也不生成缺少大值或区间元数据的“看似成功”目录。
- **测试迁移**：`db/tests.rs` 用顶层 `#[test]` 函数覆盖 151 个 KV 测试（含新增 3 个回归），根文件不再膨胀。

## 过程中抓到的 bug

1. **flush 删掉 WAL，但区间键侧车还没写**
   - 现象：`range_key_set` 后写入足够数据触发 memtable 轮转/flush，旧 `.log` 被删除；若进程在 close/sync 前崩溃，重开库后 `range_key_lookup` 返回 `None`。
   - 根因：`apply_locked` 只把 `range_keys` 放进内存 `RangeKeyStore` 并写 WAL；`persist_keyspans_locked` 只在 `sync_all_locked`/`close_locked` 被调用。WAL 删除后，`RANGEKEYS` 没有进入 SST，也不在任何持久文件里。
   - 修法：给 `DbInner` 加 `keyspans_dirty`；`remove_flushed_wals_locked`（删除 WAL 前）与 `checkpoint_locked` 调用 `persist_keyspans_if_dirty_locked`；侧车写入改为临时文件 + fsync + rename。测试 `db_range_key_survives_wal_removal_without_close`：小 memtable 触发自动 flush、确认 `1.log` 已删、不 close 直接 `drop`，重开仍查到区间键与大数据。
2. **损坏侧车被静默当成空/前缀**
   - 现象：旧的 `load_keyspans` 用大量 `match ... { Err(_) => break }` 和 `if let Ok(data) = fs::read(...)`；`RANGEDELS`/`RANGEKEYS` 截断、空文件或尾随垃圾时静默返回成功，只是少加载记录。区间键丢失不会报错，后续 `range_key_lookup` 像没写过一样。
   - 根因：把“缺失文件”和“文件损坏/读错误”混在一起，解析循环里 `break` 被当成合法结束。
   - 修法：`read_optional_sidecar` 只把 `NotFound` 当空；其余 I/O 错误返回 `Io`；解析器统一 `Corruption` 并在末尾校验无尾随字节。测试 `db_corrupt_keyspan_sidecars_fail_open_loudly` 覆盖 `RANGEDELS` 截断、`RANGEKEYS` 尾随垃圾与空文件，`DB::open` 均返回 `Corruption` 且不 panic。
3. **checkpoint 静默跳过缺失活 Blob**
   - 现象：SST 中已有指向 `BLOB-*.blob` 的 handle，若源 Blob 被删/读失败，旧 `checkpoint_locked` 对所有读取错误 `continue`，复制仍返回成功；恢复备份后读取该行才会发现 `Corruption`。
   - 根因：把“可选侧车可以缺失”与“活跃数据文件必须存在”混用了同一套 `match Err(_) => continue`。
   - 修法：活 SST 扫描/解码错误、活 Blob 缺失或读取错误全部上抛；只有不存在于源库的侧车文件允许跳过。测试 `db_checkpoint_fails_when_live_blob_missing` 删除活 Blob 后断言 `checkpoint` 返回 `Error::Corruption`。

## 验证矩阵

- `cargo fmt --all -- --check`：通过。
- `cargo clippy --workspace --all-targets -- -D warnings`：通过（修复了新测试里的 `useless_vec` 与若干导入清理）。
- `cargo test --workspace --quiet`（debug）：**464 passed / 0 failed / 0 ignored**（KV 151，较锁堆叠顶部 461 增加 3 个回归测试）；`cargo test --workspace --release --quiet` 同样 **464 passed / 0 failed / 0 ignored**。
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`：通过。
- 定向回归：`db_range_key_survives_wal_removal_without_close`、`db_corrupt_keyspan_sidecars_fail_open_loudly`、`db_checkpoint_fails_when_live_blob_missing`；原有 `zig_db_fixture_opens_and_reads`（含 `testdata/zigdb/RANGEDELS`）验证旧侧车格式兼容。
- 文档：新增 `docs/26-架构分层与职责边界.md`，更新 `README.md`、`docs/25`、算法/数据结构地图、`keyspan.md`、`lock-manager.md`、`mvcc-txn.md`、`blob.md`、`manifest.md` 等源码锚点与基线说明。

## 诚实声明

- 本提交只搬移并收口 KV 内部实现，不改变 WAL/SST/MANIFEST/Blob/SQL/向量键编码，不改变公开 `DB` API 签名与语义；`db.rs` 仍重新导出 `DbStore/from_db/FromDb/Snapshot`，旧路径继续可用。
- `TxnTracker` 是内部 `pub(super)` 结构，不新增公开 API；锁等待行为的既有锁算法未改，只把字段收进 tracker。
- 侧车仍只有 `RANGEDELS`/`RANGEKEYS` 两个整文件，不做增量追加；写入顺序是分别原子替换两份文件。若在替换两份文件之间崩溃，WAL 尚未删除（flush 路径先落侧车再删 WAL），重开会用仍在的 WAL 补齐区间记录；`sync_all` 显式调用路径依赖两个文件各自完整，解析器保证单文件不会半读。
- 本次没有引入新的 crate、线程或依赖，也没有触碰 SQL/Txn/Raft 的内部文件布局；这些属于后续聚焦变更。
