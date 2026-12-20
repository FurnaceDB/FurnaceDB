# PR #1 的 Rust 补齐：老 SST 被删后，克隆快照仍要能读到它

> 提交：`c2c5a15` —— `crates/furnacedb-kv/src/table_reader.rs`：
> `TableReader::reopen()` 增加 Linux `/proc/self/fd/<fd>` 回退，抽出
> `open_table_reader_handle()`；`crates/furnacedb-kv/src/db.rs`：移植 PR #1
> 的 `lazy iterator forward/backward/seek/clone parity` 端到端测试；
> `README.md` 更新统计与修复说明。

## 为什么做

PR #3（完整 Rust 移植）已合并进 `main`，其中已包含 PR #1 的 Rust 实现；本分支
在原 PR #1 分支上重写为基于 Rust `main` 的跟进提交，补齐安全细节与端到端覆盖，
不再是原来的 Zig 文件改动。用户要求把 PR #1（懒合并迭代器 + 流式压缩）落实为
合理、安全的 Rust 版本；Rust 移植此前已经具备 PR #1 的主要结构：file-backed
`TableReader` 按块读、
`BlockIterator`、通用 `MergeIter`、`LazyIterator`、`FileRoller`、
`scan_compaction_survivors`/`compact_level_streaming_locked`。但逐项对照 PR #1
的改动与安全细节，发现两处缺口：

1. `TableReader::reopen()` 只按原路径重新 `File::open`。迭代器构造时持有旧 SST
   的打开句柄，压缩删除旧文件后原迭代器本身还能读（fd 还在）；可一旦调用
   `clone_iter()`（或任何需要重新打开表源的克隆），原路径已经 unlink，
   `reopen` 直接 `NotFound`，旧快照克隆失效。PR #1 的 `sstable.zig` 专门在 Linux
   上回退 `/proc/self/fd/<fd>` 来复制独立句柄，Rust 版此前漏了。
2. Rust 侧只有 `lazy_iter` 单元测试与若干零散 DB 测试，没有 PR #1 那条覆盖
   多阶段 flush/compact/blob/merge/rangedel + 快照 + bounds/prefix/table_filter/
   setBounds/双向 seek/克隆的端到端 parity 测试，容易漏掉同类接线问题。

## 方案是怎么选出来的

1. **继续只用路径 reopen（弃）**——正常打开没问题，但快照迭代器设计允许
   旧 SST 在迭代器存活期间被压缩删除；克隆路径必须不依赖目录项存在。
2. **用 `File::try_clone()` 复制 fd（弃）**——Unix 的 `dup` 共享同一个 open
   file description（含文件偏移）；当前 file reader 用 `Mutex<File>` 下
   `seek + read_exact`，两个 reader 各持独立锁却共享偏移会竞态。若为此全面改
   `pread/read_at` 影响面更大，也与 PR #1 的语义不同。
3. **把整个 SST 缓存在内存里使句柄永生（弃）**——违反 PR #1 “按块、按需、
   内存有界”的初衷。
4. **采用**：保留路径优先（跨平台常规情况）；Linux 下若路径打不开，取当前
   `File` 的 raw fd，打开 `/proc/self/fd/<fd>` 得到**独立 open file
   description**，并调用统一的 `open_table_reader_handle(file, None)` 重新解析
   header；克隆得到的 reader 不记录可能随旧 reader 销毁而失效的 procfd 路径，
   下次 reopen 再从自己的 fd 走回退。

## 关键机制

- `open_table_reader_handle(file: File, path: Option<PathBuf>)`
  （`crates/furnacedb-kv/src/table_reader.rs` 约 207 行）：文件大小校验、header
  footer/filter/index 按需解析、装入 `Mutex<File>`；`open_table_reader_file()`
  只是它带上路径的薄包装。
- `TableReader::reopen()`（`table_reader.rs:253`）：memory reader 复制字节重开；
  file reader 先尝试 `open_table_reader_file(path)`；Linux 下失败则
  `lock(file).as_raw_fd()` → `File::open("/proc/self/fd/{fd}")` →
  `open_table_reader_handle(handle, None)`；其余平台仍返回 `Err(NotFound)`。
- 新回归测试 `table_reader_reopen_survives_unlink_on_linux`
  （`table_reader.rs:1128`）在删除 SST 路径后验证原 reader、一次 reopen、二次
  reopen 的 `get` 与 `BlockIterator` 都能读。
- 新端到端测试 `lazy_iterator_forward_backward_seek_clone_parity`
  （`db.rs:4519`）按 PR #1 的 Zig 测试移植并加强：多阶段写入（覆盖值、删除、
  merge、blob、prefix、flush、compact）、pinned snapshot 与 latest snapshot
  两套视角，对拍前向/后向全扫、`seek_ge`/`seek_lt` 后的 next/prev 跨组往返、
  定位克隆、prefix、`table_filter`、`set_bounds` 只收紧不放宽；最后在构造懒
  迭代器后继续写/删/flush/compact（旧 SST 被 unlink），验证原迭代器与克隆
  双层都仍读出构造时快照——这一步会实际走通 `/proc/self/fd` 回退。

## 过程中抓到的 bug

- **`TableReader::reopen` 在 unlink 后返回 NotFound**：原实现只看
  `self.inner.path`。在新增的 detached-snapshot 测试里，构造 `it` 后
  `flush + compact` 删除旧 SST，再 `it.clone_iter()` 会失败；改为 Linux
  `/proc/self/fd` 回退后通过。注意必须在 `Mutex<File>` 锁内取 raw fd 后释放锁
  再 `File::open` 新路径，避免重入锁；也不能把 `/proc/self/fd/N` 存成新
  reader 的 `path`，否则原 reader 释放后该 fd 编号可能失效/复用。
- 克隆 reader 若不经过统一 `open_table_reader_handle` 而是手写解析，容易漏掉
  `path=None` 与 header 不变量；已抽出单一构造路径并加二次 reopen 断言。

## 验证矩阵

- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets
  --all-features`（0 警告）、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace
  --no-deps` 通过。
- `cargo test --workspace`：**437 passed、0 failed**（新增 2 个测试：table
  reopen unlink + DB lazy parity）；debug/release 均全绿，
  `FURNACE_SEED=1..6` 种子矩阵各 437/437 通过。
- `TableReader::reopen` 的行为与 PR #1 `src/kv/sstable.zig:603`、Go 参考
  `kv/table_reader.go:83` 一致：非 Linux 无路径时明确返回 NotFound，不伪造
  成功。

## 诚实声明

- `/proc/self/fd` 回退仅在 `target_os = "linux"` 编译；其他 Unix/Windows 上
  删除路径后 reopen 仍会失败（原 PR #1 也只保证 Linux）。如果未来要跨平台，
  可把文件读取路径改成 `FileExt::read_at` 后再用 `try_clone()` 复制句柄。
- 当前 file reader 仍是“每个 reader 一把 Mutex + seek/read”，未改成 `pread`
  池化；PR #1 的按块读取/有界内存目标已达成，并发点查性能优化留待后续。
- 新增 parity 测试覆盖 PR #1 的核心语义，但不是 Zig 测试逐行翻译工具；Rust
  侧测试命名/结构遵循本 crate 既有风格，并额外覆盖了 unlink 后克隆。
