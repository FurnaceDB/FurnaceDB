# 清掉崩溃留下的半成品：启动时清理孤儿暂存 SST 与 MANIFEST.tmp

> 提交：`71c3bbe` —— `crates/furnacedb-kv/src/db.rs` 新增
> `cleanup_orphan_staged_files(dirname, manifest_next_file, version)`，`DB::open`
> 在非只读且已有 manifest 时调用；新增测试
> `open_cleans_orphan_staged_ssts_and_manifest_tmp`。

## 为什么做

flush 与 compaction 会先在 manifest `next_file` 之上分配 `<n>.sst` 文件名并写盘 /
fsync，全部成功后才持久化新 `Version`/`MANIFEST`。若进程在写完部分新 SST 到发布
manifest 之间被 kill：

- 编号 `>= manifest.next_file` 的 `*.sst` 永远不会被 `Version` 引用，成为磁盘孤儿；
- `persist_manifest_locked` 的 `MANIFEST.tmp` 也可能留在目录中。

原启动流程只读现有 manifest，不会扫描并清理这些半成品。反复崩溃会积累垃圾文件，
也让排障者难以判断哪些文件属于当前版本。

## 方案选择

- **启动时删除所有不在 Version 里的 `.sst`（弃）**：过于激进，可能误删用户放在目录里
  的非版本文件/低编号遗留文件；只删除满足暂存命名空间的孤儿更安全。
- **写入临时后缀再 rename（不在本提交展开）**：可进一步缩小崩溃窗口，但会改变文件
  落盘时序/测试夹具；本提交先补齐启动自愈清理。
- **只清理 `>= manifest.next_file && !live` 的数值 `.sst` + `MANIFEST.tmp`（采用）**：
  - 正常发布路径中所有 live file 编号都严格小于 `next_file`；
  - 崩溃时 flush/compaction 新分配的编号必然 `>= next_file`，且不可能是 live；
  - 低编号、非数字文件名、仍被 Version 引用的文件一律保留。
- **只在非只读打开时执行（采用）**：`read_only` 打开必须保持目录不变；清理在
  `error_if_exists` 检查之后、初始化状态之前执行，发现 `AlreadyExists` 直接返回不
  触碰目录。

## 关键机制

- `cleanup_orphan_staged_files` 先从 `version.levels` 收集所有 live `file_num`；
  遍历 `read_dir(dirname)`：
  - 文件名恰为 `MANIFEST.tmp` → 删除；
  - 否则只处理 `.sst` 后缀且 stem 能 `parse::<u64>()` 的纯数字文件；
  - `num >= manifest_next_file && !live.contains(&num)` 才删除；
  - 删除用 `let _ = fs::remove_file(...)`，清理失败不阻塞数据库启动。
- `DB::open` 在 `existing` 已加载且 `!opts.read_only` 时调用；`existing` 的
  `next_file` / `version` 来自崩溃前最后一次成功发布的 manifest。
- 测试 `open_cleans_orphan_staged_ssts_and_manifest_tmp`：创建 flush 后的库，植入
  `900000001.sst`、`MANIFEST.tmp`、低编号 `1.sst` 与非数字 `keep.sst`；先用
  `read_only=true` 打开确认全部保留；再正常打开确认孤儿与 tmp 被删，低编号/非数字/
  live SST 保留且 live 数据可读。

## 诚实声明

- 本 PR 仅做启动孤儿清理；不改 flush/compaction 的写入命名和发布顺序。若崩溃发生在
  删除旧输入后、发布新 manifest 前，仍存在既有数据可见性窗口，不在本提交范围。
- 清理失败被刻意忽略（best-effort），不会返回错误阻止打开；`read_only` 不清理。
- 不包含解码块缓存、reader 池、Blob 流式/SQL/Raft 等其它改动；相关文档只更新本
  功能点（compaction / ondemand-read / README / docs25 启动自愈说明）。

## 验证

- `cargo test -p furnacedb-kv --lib open_cleans_orphan_staged_ssts_and_manifest_tmp`：1/1。
- `cargo test --workspace --offline`：440 passed / 0 failed。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline` 通过。
