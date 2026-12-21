# 让文件背衬的 SST 同时被多线程翻页：从 `Mutex<seek+read>` 到位置读

> 提交：`94fed00` —— `crates/furnacedb-kv/src/table_reader.rs`：`TableReaderInner`
> 的 `file` 从 `Option<Mutex<File>>` 改为 `Option<File>`；新增 cfg 分派的
> `read_file_range`（Unix `FileExt::read_at` / Windows `FileExt::seek_read` /
> 其他平台 `try_clone + seek + read_exact`）；新增并发回归
> `file_reader_concurrent_positional_reads_are_independent`。

## 为什么做

`TableReader::get`/`BlockIterator` 这类点查与块扫描最终都要读一个 SST 数据块
（`decode_data_block` → `read_range_copy`）。旧实现把文件句柄包在 `Mutex<File>` 里，
每读一块就：

```text
lock(file) → seek(offset) → read_exact(len) → unlock → verify/decompress/decode
```

这有两个代价：

1. **共享光标 + 粗粒度互斥**：`seek` 改的是同一个打开文件描述的光标；为了不让两个
   并发读互相把光标拨歪，只能整段持锁。多个线程共享同一个 `TableReader` 克隆
   （`DB` 的 FileCache 共享 `Arc<TableReader>`、或调用方 clone 后并发点查）时，文件
   I/O 被串行化，锁还持到系统调用完成。
2. **多一次系统调用**：每次块读都 `seek` 再 `read`，而 OS 早就有按偏移读的接口
   （POSIX `pread` / Windows `seek_read`），不依赖光标，也不需要为光标上锁。

之前的文档已把它列为“下一步优化”之一；本次用 Rust 标准库的无 `unsafe` 接口落地。

## 方案是怎么选出来的

1. **继续用 `Mutex<File>` + `seek + read`（弃）** —— 最省改动的确是它，但并发点查
   仍在文件锁上排队；`FileCache` 本身都愿意共享 `Arc<TableReader>`，读取路径却在
   文件处重新串行化，优化收益被抵消。
2. **`Mutex<File>` 里调用 `read_at`（弃）** —— 去了 `seek` 系统调用，但没去掉锁，
   而且 `FileExt::read_at` 只需 `&File`，持锁只是为了满足所有权写法，不如直接存
   `File`。
3. **`mmap` 整个 SST（弃）** —— 平台差异、SIGBUS/截断风险、`unsafe` 与外部映射
   生命周期得不偿失；本项目坚持 `#![forbid(unsafe_code)]` 且已有严格 `Corruption`
   边界检查。
4. **每次都 `File::try_clone` 后独立 seek（作为非 Unix/Windows 回退，采用）** ——
   在 Linux/macOS/Windows 不是主路径；只有未知平台才退到此慢路径，保证能编译且语义
   安全。
5. **主路径：共享 `File` + 位置读（采用）** —— Unix `std::os::unix::fs::FileExt::read_at`、
   Windows `std::os::windows::fs::FileExt::seek_read` 只接收 `&File` 和偏移，不修改
   文件光标；多个线程自然并发读同一句柄，无需自行加锁。

## 关键机制

- `TableReaderInner.file` 改为 `Option<File>`；`File` 本身 `Send + Sync`，`TableReader`
  依旧通过 `Arc<TableReaderInner>` 廉价克隆共享；`entries`（整表 eager 解码缓存）
  仍由 `Mutex<EntriesState>` 保护，锁中毒用 `into_inner()` 恢复。
- `read_file_range(file: &File, off: u64, buf: &mut [u8]) -> io::Result<()>`：
  - `#[cfg(unix)]`：循环 `file.read_at(&mut buf[done..], off + done)` 直到缓冲读满；
    `Err(Interrupted)` 重试；`Ok(0)` 提前 EOF 返回 `UnexpectedEof`；偏移加法用
    `checked_add` 防溢出。
  - `#[cfg(windows)]`：同构使用 `FileExt::seek_read`。
  - `#[cfg(not(any(unix, windows)))]`：`try_clone()` 出独立句柄后 `seek` +
    `read_exact`，不依赖原句柄光标。
- `read_range_copy` 先做原有 `range_in` 溢出安全边界检查，再把 `UnexpectedEof` 映射为
  `Error::Corruption`、其他 I/O 错误保留 `Error::Io { kind, message }`。
- `open_table_reader_handle` 先 `parse_header(None, Some(&file), file_size)` 再移动
  `File` 进 `Some(file)`，无需再构造 `Mutex`；Linux `reopen` 直接 `file.as_raw_fd()`
  打开 `/proc/self/fd/<fd>`，没有文件锁需要获取。
- 回归测试 `file_reader_concurrent_positional_reads_are_independent`：一个 file-backed
  reader 的 4 个 clone 在 4 个线程各跑 25 轮，交错执行四次 `get`（含 `seq` 快照、
  不存在键 `NotFound`）和整表 `BlockIterator` 扫描，断言结果与内存镜像一致、无
  `Corruption`/错乱；若退回共享光标 seek 实现且没有锁，这个测试会抓住竞态。

## 过程中抓到的 bug / 文档漂移

- **README 仍写“两槽 scratch 环”**：实际 Rust 实现从来没有 scratch 环，点查按需解码；
  本次把根 README 的特性表与范围说明改成位置读 + 按需解码的真实行为，并同步
  `.algorithms/ondemand-read.md`、`.data-structures/sstable.md` 中旧的
  `Mutex<File> + seek + read_exact` 描述。
- **短读（partial read）不是异常**：POSIX `pread` 允许返回小于请求的字节数（信号、
  管道、特殊文件）；`read_file_range` 用 `done` 循环补齐，避免把合法短读误判成
  `UnexpectedEof`/错位解析。
- **偏移溢出与错位**：`off + done` 用 `checked_add`；外层 `range_in` 已保证请求范围
  不越过逻辑文件长度，因此不会超出 `u64` 正常范围，但防御保留。

## 验证矩阵

- `cargo test -p furnacedb-kv --lib`：143 passed、0 failed（新增并发位置读回归 1 个）。
- `cargo test --workspace` debug 与 release：**439 passed、0 failed、0 ignored**。
- `FURNACE_SEED=1..6 cargo test --workspace`：各 439/439 通过。
- `BIN=./target/release/furnacedb ./scripts/crash-loop.sh 10`：10/10 通过。
- 互操作脚本 `rs_interop_full.sh`：Rust/原 Zig CLI 双向 DB、SQL、SQ8 向量索引、
  checkpoint、none/snappy/lz4/zstd 压缩 SST/blob 全通过（文件背衬 reader 实测用上
  位置读）。
- `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets
  --all-features`（0 警告）、`RUSTDOCFLAGS="-D warnings" cargo doc --workspace
  --no-deps` 通过。

## 诚实声明

- 位置读移除的是“文件光标共享 + 文件互斥锁串行”；`TableReader` 的 `entries` 整表
  解码缓存仍用 `Mutex`，解码块缓存（decoded block cache）也未实现——点查仍会每次解码
  所需数据块，`BlockCache` 当前缓存原始镜像字节。若后续加解码块缓存，应按
  `(file_num, block_index)` 有界缓存并与压缩/校验语义一起测。
- 非 Unix/Windows 平台走 `try_clone + seek` 回退路径，每次读多一次文件描述符复制，
  正确性优先、性能次之；Unix/Windows 主路径无需额外 fd。
- Linux 的 `/proc/self/fd` reopen 路径仍保留（与 Go/Zig 参考行为一致）；虽然位置读已
  不依赖各 reader 的独立 seek 偏移，保留独立 open file description 对 unlink 后读取
  新 inode 仍然必要。
- 本次只改 `table_reader.rs` 与其测试；不改变 SST 文件格式、Manifest、WAL、SQL 或
  Raft 协议字节。
