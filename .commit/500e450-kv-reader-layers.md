# KV 读取与工具层拆分：门面保留、实现按职责落子模块

> 提交：`500e450` —— 接在 #36（Raft 网络/客户端硬化）与 #37（rustdoc 内链修复）之后。`furnacedb-kv` 中 `util.rs`、`table_reader.rs`、`iterator.rs`、`lazy_iter.rs` 四个大文件长期同时承载公开门面、内部实现与测试；本 PR 保留门面路径和平铺导出，把实现与测试拆入同名子目录。行为零变化，工作区测试保持 **519 passed**（KV 163 passed）。

## 为什么拆

1. **文件边界不清**：`util.rs` 原文件约 680 行，混合编码/CRC、Wyhash、Bloom、块缓存、路径工具和测试；`table_reader.rs` 约 1450 行，混合 footer/filter/index 解析、位置读、点查/版本链、全表缓存、两种游标与测试；`lazy_iter.rs`/`iterator.rs` 同样把选项、eager 后端和测试堆在门面里。
2. **门面与内部实现耦合**：公开路径 `furnacedb_kv::TableReader`、`LazyIterator`、`DbIterator`、`util::*` 被文档、测试和其他 crate 直接依赖，不能为拆文件改外部路径；因此采用“门面 `foo.rs` + 私有子模块 `foo/` + `pub use` 平铺重导出”的模式，与 `db.rs`/`node.rs`/`net.rs`/`ring.rs` 已落地的分层一致。
3. **测试与生产代码分离**：测试模块统一落到各自目录的 `tests.rs`，生产文件只保留职责明确的实现或门面装配。

## 拆分结果

| 门面 | 子模块 | 职责 |
|---|---|---|
| `util.rs` | `util/encoding.rs` | `get_u*_le`、uvarint、`checked_slice`、CRC32C/mask |
| | `util/hash.rs` | Wyhash（Zig 兼容） |
| | `util/bloom.rs` | 通用双哈希 Bloom filter |
| | `util/cache.rs` | 有界 `BlockCache` |
| | `util/misc.rs` | u64 排序、路径拼接、测试/随机种子 |
| | `util/tests.rs` | 原工具单测整体迁入 |
| `table_reader.rs` | `table_reader/header.rs` | `range_in`、位置读、`parse_header`（footer/filter/index） |
| | `table_reader/iter.rs` | `Stats`、`TableIterator`、`BlockIterator` |
| | `table_reader/tests.rs` | 原 reader/游标/恶意输入单测整体迁入 |
| `iterator.rs` | `iterator/eager.rs` | `EagerState`（排序折叠、可见项、二分定位） |
| | `iterator/tests.rs` | 原 eager/lazy 门面单测迁入 |
| `lazy_iter.rs` | `lazy_iter/options.rs` | `LazyIterOptions`、`ResolveFunc`、`prefix_successor`/`make_low_bound` |
| | `lazy_iter/tests.rs` | 原懒迭代器单测整体迁入 |

具体细节：

- **公开 API 不变**：`lib.rs` 继续 `pub use util::*`、`table_reader::*` 等；`TableReader`、`BlockIterator`、`TableIterator`、`Stats`、`DbIterator`、`IterOptions`、`BorrowedEntry`、`TableFilterFn`、`LazyIterator`、`LazyIterOptions`、`ResolveFunc` 路径与签名不变。
- **跨子模块最小可见性**：`table_reader/header.rs` 的 `range_in`/`read_range_copy`/`parse_header`/`ParsedHeader` 为 `pub(super)`；`table_reader/iter.rs` 的 `TableIterator::new`/`BlockIterator::new` 为 `pub(super)`；`iterator/eager.rs` 的 `EagerState` 与 `new_eager_state` 为 `pub(super)` 且只经 `iterator.rs` 使用。
- **可移植性细节**：Linux/Windows 以外的位置读 fallback 需要的 `std::io::{Read, Seek, SeekFrom}` 随 `read_file_range` 一起迁到 `table_reader/header.rs`，避免仅门面 import 导致非 Unix/Windows 平台编译失败。
- **文档同步**：`docs/26` §2 增加四个门面的模块职责表；`.algorithms/{ondemand-read,prefix-coding,crc,hostile}.md` 与 `.data-structures/{sstable,bloom-filter,block-cache,merging-iterator}.md` 更新源码锚点到实际子模块并补 `500e450` 演进记录；顺带把 `crc.md` 中 #36 后残留的 chunk 重组上限 `1 GiB` 改为实际的 `256 MiB`。

## 验证矩阵

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace --quiet`：**519 passed / 0 failed**（debug；KV 163）
- `cargo test --workspace --release --quiet`：**519 passed / 0 failed**
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`：通过（依赖前置 PR #37 的 rustdoc 内链修复）

## 诚实声明

- 纯结构重构，不改任何算法、锁顺序、持久化格式或错误映射；测试数没有增加。
- `TableReader` 与 `LazyIterator` 的公开方法实现仍分别留在 `table_reader.rs`（约 560 行）与 `lazy_iter.rs`（约 530 行）门面中；后续若继续增长，可按“打开/点查/全表缓存”和“正向/反向扫描”再拆，但本次不为拆而拆。
- `table_reader/iter.rs` 的 `Stats` 被 `table_reader.rs` 以 `pub use` 重导出；若外部曾通过 `furnacedb_kv::table_reader::Stats` 使用，路径保持不变。
