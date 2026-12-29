# 七层图书馆的楼层总图：Manifest、版本快照与原子换图

> 一句话：`crates/furnacedb-kv/src/manifest.rs` 定义 7 层版本 `Version`（`[Vec<FileMeta>; NUM_LEVELS]`）、表元数据 `FileMeta`、格式版本 `FormatMajorVersion` 与全量快照编解码 `encode_with_format/decode_version/load_version`；`crates/furnacedb-kv/src/db/open.rs:persist_manifest_locked` 负责 tmp+fsync+rename 的崩溃安全落盘，文件名解析在 `crates/furnacedb-kv/src/filenames.rs`。（符号以源码为准）

## 1 生活比喻

图书馆共 7 层（L0–L6）。新装订的书（flush 出来的 SST）先堆在 L0 暂存架——可以乱放、范围可以互相重叠，因为刚出炉还没整理。管理员定期把 L0 的书往 L1 搬：L1 以上是正式书架，每层内部的书按用户键范围**排好队、互不重叠**，越往下书越老、越大、越少动。

管理员手里那张“楼层分布图”就是 `Version`：每层有哪些书，每本书编号 `file_num`、大小 `size`、最小/最大内部键、`smallest_seq/largest_seq` 水位。现有分布图不是拿橡皮在旧图上改，而是把整张新图写进隔壁临时文件 `MANIFEST.tmp` 并刷到磁盘（fsync），再一口气 `rename` 覆盖 `MANIFEST`，同时写一个 `CURRENT` 指针文件标记“认这张 MANIFEST”。读者打开图书馆时只会看到完整的旧图或完整的新图，不会看到画到一半的分布图。

`Version` 还带着两个水位：`next_file`（下一个可分配文件号）和 `last_seq`（已分配的最大序列号）。恢复时管理员先读这张图，知道该从哪个文件号继续编号、哪些书属于本馆，再去重放 WAL 补齐图外的最新写入。

## 2 为什么需要它

SST 文件散在目录里，如果没有人记账，引擎不知道：

- **哪些文件属于当前数据库**：崩溃残留的临时文件、被淘汰的旧书不能算数；
- **点查该翻哪些文件**：L0 可能有多本候选（按新→旧逐个查），L1+ 每层按 `smallest/largest` 范围至多命中一本；
- **compaction 该搬哪些文件**：按层范围重叠选出输入，输出文件按层规则放回版本；
- **恢复从哪里继续**：`next_file` 防止新 WAL/SST 编号撞车，`last_seq` 决定下一条写入的序列号，`format_major_version` 记录格式只升不降；
- **崩溃一致性**：manifest 必须在任何会改变版本的操作（flush、compaction、ingest、excise、WAL 轮转、格式升级）后安全落盘，写完表先 fsync 表文件再更新 manifest。

本仓库的 manifest 不是增量编辑日志，而是**全量版本快照 + CRC**：每次持久化写完整 `Version`（简单、可校验、可原子换文件），代价是文件大小随表总数增长；对教学/嵌入级引擎，这个取舍足够诚实。`decode_version` 还兼容早期没有 `fmt_ver` 字段的旧布局，坏 CRC、截断、拖尾字节一律拒绝。

## 3 长什么样

```
逻辑结构：
Version {
  levels: [Vec<FileMeta>; 7],   // levels[0]=L0 可重叠；levels[1..6] 按 smallest 用户键升序
}
FileMeta {
  file_num: u64, size: u64,
  smallest_enc: Vec<u8>, largest_enc: Vec<u8>,   // owned 编码内部键
  smallest_seq: SequenceNum, largest_seq: SequenceNum,
}

磁盘格式 MANIFEST（全量快照，小端）：
┌────────────────┬──────────────┬───────────────┬──────────────────┐
│ next_file u64LE│ last_seq u64 │ fmt_ver u64LE │ "MANIFEST" magic │
├────────────────┴──────────────┴───────────────┴──────────────────┤
│ 对 level 0..7 依次：                                              │
│   count u32LE                                                     │
│   重复 count 次：                                                 │
│     file_num u64LE | size u64LE | sseq u64LE | lseq u64LE        │
│     uvarint(smallest_len) + smallest_enc 字节                     │
│     uvarint(largest_len)  + largest_enc 字节                      │
├───────────────────────────────────────────────────────────────────┤
│ masked_crc32c u32LE（覆盖前面所有字节）                           │
└───────────────────────────────────────────────────────────────────┘
```

| 符号/字段 | 定义 | 含义 |
|---|---|---|
| `NUM_LEVELS` | `pub const usize = 7` | L0 暂存层 + L1..L6 有序层 |
| `MANIFEST_MAGIC` | `0x4d41_4e49_4645_5354`（高字节拼出 ASCII `MANIFEST`，落盘按小端写） | 头部/尾部校验 magic |
| `FormatMajorVersion` | 枚举：`MostCompatible=1, Versioned=3, SetWithDelete=4, RangeKeys=8, ValueBlocks=12, FlushableIngest=13(默认), VirtualSStables=16, ColumnarBlocks=19, Unknown(u64)` | Pebble 风格单调格式版本；`as_u64/from_u64/name/Ord` |
| `FileMeta` | `{ file_num, size: u64, smallest_enc/largest_enc: Vec<u8>, smallest_seq/largest_seq: SequenceNum }` | 表编号/大小（用作 `<n>.sst` 文件名）、owned 边界内部键、版本 seq 水位 |
| `Version.levels` | `[Vec<FileMeta>; NUM_LEVELS]` | 每层文件集合；L0 追加，L1+ 按 `smallest` 用户键有序 |
| `Version` 方法 | `add_file -> Result<()>`、`remove_file -> bool`、`encode/encode_with_format/encode_into -> Vec<u8>`、`persist -> Result<()>` | 内存修改不落盘；编码生成带 masked CRC 的全量快照；`persist` 简单写 `MANIFEST`+`CURRENT`（无 tmp/fsync） |
| `decode_version` / `DecodedVersion` | `pub fn(&[u8]) -> Result<DecodedVersion>`；`{ version, next_file, last_seq, format }` | CRC/边界校验 + 兼容旧无格式布局；解码结果含四个水位字段 |
| `load_version` | `pub fn(dirname) -> Result<Option<DecodedVersion>>` | 读 `<dir>/MANIFEST`；缺失返回 `Ok(None)` |
| `filenames::parse_filename` / `format_sst` / `format_log` | `-> ParsedFile { file_type, file_num }` / `-> String` | 识别 `MANIFEST/CURRENT/OPTIONS/<n>.sst/<n>.log`（其余 `Unknown`），并格式化 `"{n}.sst"`/`"{n}.log"` |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `Version::add_file` | L0 O(1) 均摊；L1+ O(层内文件数) + 键长度 | L0 直接 push；L1+ 按 `smallest` 用户键找位置后 `Vec::insert`，解码失败则追加到尾部 |
| `remove_file` / `level_size` / `num_files` | O(层内文件数) / O(文件数) | 线性查找/求和 |
| `overlaps_user` / `FileMeta::overlaps` | O(边界键长度) | 只比较用户键，解码失败 fail-open 返回 `true` |
| `encode_into` / `decode_version` | O(文件总数 + 边界键总字节) | 一遍编码/解码，末尾 CRC32C 校验 |
| `DB::persist_manifest_locked` | O(Version 大小) + fsync + rename | 每次写全量快照，再用 `verify_manifest_locked`（paranoid 开时）复核 |

## 4 源码实现

`crates/furnacedb-kv/src/manifest.rs` 核心接口：

```rust
pub const NUM_LEVELS: usize = 7;
pub struct FileMeta { pub file_num: u64, pub size: u64,
    pub smallest_enc: Vec<u8>, pub largest_enc: Vec<u8>,
    pub smallest_seq: SequenceNum, pub largest_seq: SequenceNum }
pub struct Version { pub levels: [Vec<FileMeta>; NUM_LEVELS] }
impl Version {
    pub fn add_file(&mut self, level: usize, meta: FileMeta) -> Result<()>;
    pub fn remove_file(&mut self, level: usize, file_num: u64) -> bool;
    pub fn overlaps_level(&self, level: usize, smallest_enc: &[u8], largest_enc: &[u8]) -> bool;
    pub fn encode(&self, next_file: u64, last_seq: SequenceNum) -> Vec<u8>;
    pub fn encode_with_format(&self, next_file: u64, last_seq: SequenceNum, fmt_ver: FormatMajorVersion) -> Vec<u8>;
    pub fn persist(&self, dirname: impl AsRef<Path>, next_file: u64, last_seq: SequenceNum) -> Result<()>;
}
pub fn decode_version(data: &[u8]) -> Result<DecodedVersion>;
pub fn load_version(dirname: impl AsRef<Path>) -> Result<Option<DecodedVersion>>;
```

- **格式版本 `FormatMajorVersion`**：数值常量是 Pebble 对应版本的子集，`#[default]` 是 `FlushableIngest(13)`；`as_u64` 把 `Unknown(v)` 原样吐出，`from_u64` 遇到未知数字保留为 `Unknown(v)`，`name()` 返回与 CLI 兼容的 `"FormatFlushableIngest"` 等字符串（未知显示 `"Unknown"`），实现 `Display` 与按数值比较的 `Ord`。`Options::format_major_version` 在 `DB::open` 时只会向上棘轮：若磁盘 manifest 的 `existing.format.as_u64() > inner.format_ver.as_u64()` 就采用磁盘的更高版本；若请求版本更高则用 `opts.format_major_version` 并在 open 末尾持久化；反向降级由 `DB::ratchet_format_major_version` 拒绝并返回 `Error::InvalidDowngrade`。相关测试：`db_format_ratchet_forward_only`、`db_format_upgrades_on_open_never_downgrades`。
- **`FileMeta` 与范围判断**：`FileMeta::new` 拷贝边界键为 owned `Vec<u8>`；`overlaps` 委托 `overlaps_user(a_small, a_large, b_small, b_large)`：用 `decode_internal_parts` 解码四个内部键取**用户键**，若 `a_large < b_small` 或 `b_large < a_small` 则不相交，否则相交；注意比较完全忽略 seq/kind，因为文件范围是用户键空间的重叠判断，不是版本可见性判断。任一边界解码失败直接返回 `true`（fail-open，宁可多查一个文件，不可漏掉可能重叠的表）。`Version::overlaps_level(level, ...)` 对越界层返回 `false`，否则该层存在任一 `overlaps` 即真。
- **`Version` 的添加/删除与有序性**：`add_file(level, meta)` 先检查 `level >= NUM_LEVELS` 返回 `Error::Corruption`；L0 直接 `push`（允许重叠、无序）；L1+ 解码新文件的 `smallest_enc` 用户键，线性扫描层内文件，找到第一个 `cur_smallest < new_smallest` 之后的位置插入（保持按最小用户键升序）；若新文件或比较对象边界解码失败，保守地 `push` 到尾部并返回 `Ok(())`。`remove_file` 按 `file_num` 线性查找并 `Vec::remove`，不存在返回 `false`（对越界层也 `false`）。`add_file` 只负责排序，不主动拒绝重叠——重叠不变量由 compaction 规划与 `DB::check_levels` 验收把关（`db_check_levels_reports_corruption` 测坏表边界/乱序）。
- **编码与解码**：`encode_into` 依次写 `next_file`、`last_seq`、`fmt_ver.as_u64()` 三个 u64 LE，再写 `MANIFEST_MAGIC`，然后对 7 层写 `u32 count` 与每个 `FileMeta` 的 4 个 u64 LE 字段 + `uvarint len + bytes` 两次边界键，最后对**此前全部字节**算 `mask_crc(crc32c(dst, 0))` 追加 4 字节 LE。`decode_version` 先检查长度至少 `8+8+8+4 = 28`，取末 4 字节 CRC 并重算比对，不符返回 `Error::Corruption`；随后按位置读 `next_file/last_seq`；对旧布局做兼容：若剩下至少 16 字节且下一个 u64 不等于 `MANIFEST_MAGIC`，就把它当 `fmt_ver` 消费（`FormatMajorVersion::from_u64`），否则使用默认 `FlushableIngest`；然后必须匹配 `MANIFEST_MAGIC`。每层先读 `u32 count`，每条固定要求剩余至少 32 字节读 4 个 u64，再用 `decode_uvarint` + `checked_slice` 读两段边界键（溢出/越界都映射为 `Corruption`）。全部层读完后要求 `pos == end`，任何多余拖尾字节都报 `Corruption`；返回 `DecodedVersion { version, next_file, last_seq, format }`。
- **持久化与恢复路径**：`load_version(dirname)` 直接 `std::fs::read(dirname.join("MANIFEST"))`，`NotFound` 返回 `Ok(None)`，其他错误 `Error::from_io`，成功则 `decode_version(&data).map(Some)`。它并不解析 `CURRENT` 的内容——`CURRENT` 在当前实现中是固定写入 `"MANIFEST\n"` 的标记文件（`Version::persist` 与 DB 路径都会写它，CLI/兼容检查也读它），真相来源就是 `MANIFEST` 本身。`Version::persist` 是简单辅助方法：`std::fs::write("MANIFEST", &buf)` 再 `std::fs::write("CURRENT", b"MANIFEST\n")`，没有 tmp/fsync。真正生产路径是 `db/open.rs:DbInner::persist_manifest_locked`：用 `self.version.encode_with_format(self.next_file, self.last_seq, self.format_ver)` 得到字节，写入 `MANIFEST.tmp`，`fsync_path(&tpath)` 调 `sync_all`，`fs::rename(&tpath, &mpath)` 原子替换，再写 `CURRENT`，触发 `on_manifest_created` 事件，若 `opts.paranoid_checks` 为真则 `verify_manifest_locked()` 重新 `load_version` 比对 `next_file`、`last_seq` 与 `num_files`，不一致返回 `Error::Corruption`。`DB::open` 调 `load_version` 初始化内存 `Version/next_file/last_seq/format_ver`；`check_levels` 逐层检查表内有序、首尾与 `FileMeta` 边界一致、L1+ 不重叠；`DB::checkpoint` 把活表与 manifest/keyspan 复制到新目录；`CURRENT` 与 `MANIFEST` 文件类型由 `filenames.rs:parse_filename` 分类（`FileType::{Manifest, Current, WalLog, Sstable, Options, Unknown}`）。
- **所有权与并发**：`Version` 内所有边界键都是 owned `Vec<u8>`，`Clone` 可深拷贝（DB 读路径常克隆 `levels[lvl]` 的文件列表后再逐个查，避免长时间持有可变借用）；`DbInner.version` 只在 `Arc<Mutex<DbInner>>` 锁内修改，持久化失败会通过 `Result` 上抛，暂存文件清理策略与"失败不改版本"由调用方保证（`streaming_compaction_failure_leaves_version_and_disk_clean` 验证压缩失败路径）。
- **与旧实现差异**：Zig 版 `Version` 用动态数组 `ArrayList(FileMeta)` 数组，持久化在 `f74f507` 后改 tmp+fsync+rename；Rust 版用定长 `[Vec<FileMeta>; NUM_LEVELS]`（`std::array::from_fn` 构造）消除空槽分支，`FormatMajorVersion` 新增 `Unknown(u64)` 保留未知值，`decode_version` 兼容无格式旧布局且严格校验拖尾字节；错误处理从 Zig 错误联合变成 typed `Error::Corruption`/`InvalidDowngrade`/`Io`；`Version::persist` 自身也不再带 fsync，原子换图由 `persist_manifest_locked` 负责，这一点与旧文档“`Version.persist` 原子”表述不同，读代码时以 DB 路径为准。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交建立 `src/kv/manifest.zig` + `filenames.zig`，定下 7 层、`FileMeta`、`Version` 编解码与 `smallest/largest` 范围模型。
- **`b7ec730`**：新增只读守卫与 `checkLevels` 自检（逐层检查有序性、首尾边界、L1+ 重叠），同时让只读打开不再写目录/manifest。
- **`ab92fea`**：一致性 pass——`paranoid_checks` 真正接线（manifest 落盘后重载比对三水位）、事件与 `filenames` 路径收口、修正 range 段 seq 起算口径。
- **`f74f507`**：安全加固把 manifest 落盘改为 `MANIFEST.tmp` 写入 + `fsync` + `rename` 原子替换，WAL/blob 加 fsync，所有解析收敛到 `checkedSlice` 与边界检查；`4d1545a` 落地 CLI 的 `verify`/`dump`/`checkpoint` 动词，把楼层图变成可观测输出。
- **Rust 移植 `fbaf754`**：落地 `manifest.rs` 的 `NUM_LEVELS`、`FormatMajorVersion`（含 `Unknown`）、`FileMeta`/`Version`、`overlaps_user` fail-open、`decode_version` 旧布局兼容与拖尾拒绝、`load_version` 缺失返回 `Ok(None)`；`db/open.rs:DbInner::persist_manifest_locked` 保留 tmp+fsync+rename 与 paranoid 复核；`filenames.rs` 提供 `FileType`/`ParsedFile`/`parse_filename`/`format_sst`/`format_log`；测试 `zig_vector_manifest` 保证与 Zig 字节一致。
- **`c2c5a15`（PR #1 Rust 补齐）**：`TableReader::reopen` 的 Linux `/proc/self/fd` 回退与懒迭代器对拍，保证压缩换图删旧表后快照迭代器仍可读旧 inode；`80484c8` 合并 PR #1。
- **`807fb27`**：crash-loop 在 kill 后等待写进程组完全退出再 `verify`，修复残留写进程与新打开的检查进程争抢固定 `MANIFEST.tmp` 文件名的偶发 `ENOENT`（与 `persist_manifest_locked` 的固定临时名直接相关）。

## 6 动手玩

实验 1——manifest 编解码、真值与恶意输入：

```sh
cargo test -p furnacedb-kv --lib manifest::tests::manifest_encode_decode_and_persist
cargo test -p furnacedb-kv --lib manifest::tests::zig_vector_manifest
cargo test -p furnacedb-kv --lib manifest::tests::manifest_hostile_inputs
```

第一条验证 L0/L1+ `add_file` 排序、`remove_file`、`persist` 与 `CURRENT=="MANIFEST\n"`、CRC 损坏拒绝、缺失目录返回 `Ok(None)`；同模块 `manifest_hostile_inputs` 对每个前缀长度断言拒绝并验证尾部追加 1 字节被拒，`format_version_names_and_numbers` 与 `overlaps_semantics` 覆盖版本名/数值与重叠规则。

实验 2——DB 自检、格式棘轮与文件名：

```sh
cargo test -p furnacedb-kv --lib filenames::tests::filename_parse_and_format
cargo test -p furnacedb-kv --lib db::tests::db_corrupt_manifest_rejected
cargo test -p furnacedb-kv --lib db::tests::db_format_ratchet_forward_only
cargo test -p furnacedb-kv --lib db::tests::db_sstables_check_levels_checkpoint
```

另外 `db_check_levels_reports_corruption` 验证翻转表内容会被自检抓住。

实验 3——CLI 画楼层图：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-mani
./target/release/furnacedb put /tmp/ds-mani a 1
./target/release/furnacedb put /tmp/ds-mani b 2
./target/release/furnacedb compact /tmp/ds-mani    # 触发 flush/压缩并更新 MANIFEST
./target/release/furnacedb dump /tmp/ds-mani       # L? #file entries=... bytes=... [smallest..largest]
./target/release/furnacedb verify /tmp/ds-mani     # ok: 7 levels, N files, M entries
cat /tmp/ds-mani/CURRENT                           # MANIFEST
```

小 Rust 实验（手工构造版本并观察 L1 排序与拖尾拒绝）：

```rust
use furnacedb_kv::{decode_version, encode_key, FileMeta, Kind, Version};
let mut v = Version::new();
let kz = encode_key(b"z", 1, Kind::SET);
v.add_file(1, FileMeta::new(2, 100, &kz, &kz, 1, 1)).unwrap();
let ka = encode_key(b"a", 1, Kind::SET);
v.add_file(1, FileMeta::new(1, 100, &ka, &ka, 1, 1)).unwrap();
assert_eq!(v.levels[1][0].file_num, 1); // L1 按 smallest 用户键排序
let buf = v.encode(10, 20);
assert_eq!(decode_version(&buf).unwrap().next_file, 10);
let mut bad = buf.clone(); bad.push(0); // 拖尾字节被拒绝
assert!(decode_version(&bad).is_err());
```

思考：`decoded.version.levels[0]` 为什么允许乱序而 `levels[1]` 必须有序？如果 `overlaps_user` 在边界键解码失败时改成返回 `false`，最坏会发生什么？

## 7 自测 4 问

1. 为什么 L0 允许文件范围重叠，而 L1–L6 不允许？
   <details><summary>答案</summary>L0 是 flush 的直接落点，允许多本并存且范围重叠可以让 flush 只需写出新文件、写进 `Version.levels[0]` 并更新 manifest，不必即时搬运。L1+ 经 compaction 归并整理，保持每层按用户键范围不重叠且有序，点查每层至多命中一本，控制读放大。`check_levels` 会检查 L1+ 实际表内容与边界是否满足有序不重叠，`l0_compaction_threshold` 默认 4 本触发向 L1 压缩。</details>

2. 原子换图保证什么？`CURRENT` 在当前实现里扮演什么角色？
   <details><summary>答案</summary>`persist_manifest_locked` 把完整新快照写到 `MANIFEST.tmp` 并 fsync，然后 `rename` 原子替换 `MANIFEST`；崩溃发生在 rename 前则旧 MANIFEST 完整可读，发生在 rename 后则新 MANIFEST 完整可读，读者不会看到半张图。`CURRENT` 被写成固定内容 `"MANIFEST\n"`，用于标记/兼容检查，但 `load_version` 实际直接读取目录下的 `MANIFEST` 文件；`Version::persist` 是简单写两文件的辅助方法，不具备 tmp+fsync 保护，崩溃安全靠 DB 路径。</details>

3. `FileMeta.smallest_seq/largest_seq` 有什么用？为什么范围重叠比较忽略它们？
   <details><summary>答案</summary>它们记录该文件内版本的 seq 水位，供快照可见性分析、compaction 保留/GC 决策等参考；范围重叠判断只关心“这个文件可能包含哪些用户键”，所以 `overlaps_user` 只解码并比较用户键、忽略 seq/kind（同用户不同版本仍算同一范围）。解码失败时 fail-open 返回 true，宁可多打开一个文件，不可误判不相交而漏键。</details>

4. `decode_version` 怎么做到兼容旧布局又拒绝坏数据？
   <details><summary>答案</summary>先校验长度不少于 28 字节并验证末尾 4 字节 masked CRC32C；读 `next_file`、`last_seq` 后，若后续至少 16 字节且下一个 u64 不等于 `MANIFEST_MAGIC`，就把该 u64 当作 `fmt_ver` 读取，否则视为旧无格式布局并采用默认 `FlushableIngest`；随后必须读到 magic。层数固定 7，每条 FileMeta 固定 32 字节后跟两段 uvarint 长度前缀边界键，所有长度经 `decode_uvarint`/`checked_slice` 做边界检查，最后要求读到 CRC 之前的位置恰好用尽（`pos == end`），任何截断、溢出或多余尾字节都返回 `Corruption`。</details>

## 8 误区与扩展

- **误区 1：“Manifest 是增量 WAL 式编辑日志”** → 纠正：本仓库持久化的是**全量版本快照** `Version::encode_with_format`，每次覆盖写 `MANIFEST.tmp` 再 rename；没有逐条 replay edit 的记录格式，简单且易校验。
- **误区 2：“L0 文件还少就不用 compact”** → 纠正：L0 允许重叠，点查要按逆序逐个查，文件数线性放大读放大；默认 `l0_compaction_threshold = 4` 就在下次自动压缩检查时触发 L0→L1，手动 `furnacedb compact` 也会逐层搬运。
- **误区 3：“范围重叠比较要带 seq / kind”** → 纠正：`overlaps_user` 只解码用户键并按字节比较，seq 用于版本可见性而不是文件跨度；`FileMeta` 的边界键虽带 trailer，比较时被剥掉。
- **误区 4：“`Version::persist` 是崩溃安全的原子换图”** → 纠正：`manifest.rs:Version::persist` 只是直接写 `MANIFEST` 与 `CURRENT`；真正生产用的是 `db/open.rs:persist_manifest_locked` 的 `MANIFEST.tmp` + fsync + rename；同时注意 `load_version` 当前读取 `MANIFEST` 而非解析 `CURRENT` 内容，别假设存在多版本 MANIFEST 轮转目录。
- **下一步**：读 [SSTable](sstable.md) 看 `FileMeta` 边界如何从表头/尾得到 → [WAL](wal.md) 看恢复时 manifest 与日志如何配合 → [合并迭代器](merging-iterator.md) 看版本集如何转成扫描输入；扩展阅读 `../docs/05-Manifest-楼层管理员.md`、`../.algorithms/lsm-path.md`、`../.algorithms/compaction.md`、`../.commit/f74f507-security-hardening.md`、`../.commit/ab92fea-consistency-pass.md`、`../.commit/807fb27-raft-removal-and-crash-wait.md`。
