# 传送带上的多路归并：MergeIter、LazyIterator 与现场煮 Merge

> 一句话：`crates/furnacedb-kv/src/merge_iter.rs` 的 `MergeIter` 用最小堆把多个有序源（`OwnedCursor` 内存条目与 `TableCursor`/`BlockIterator` SST 块游标）按内部键归并；`crates/furnacedb-kv/src/lazy_iter.rs` 的 `LazyIterator` 在当前块/当前用户键组上做快照过滤、墓碑裁决、blob 解析与 `Merger` 现场折叠；`crates/furnacedb-kv/src/iterator.rs` 的 `DbIterator` 统一暴露 eager/lazy 两套后端，`crates/furnacedb-kv/src/merger.rs` 定义 `Merger` 与 `DEFAULT_MERGER`。（符号以源码为准）

## 1 生活比喻

图书馆同时开着几个书架：前台小黑板（当前 MemTable 快照）、待装订的旧黑板（immutables）、L0…L6 各层 SST，还有临时摆在桌上的草稿（eager batch/外部表）。同一本书名在各架都有不同年代版本。导游出发前先“咔嚓”拍一张全馆照片（快照 `snapshot`），宣布：只认拍照前出版的版本，之后的当没看见。

接着不把所有书倒在地上重新排（那是旧 eager 做法），而是摆一条**多路传送带**：每个书架是一条支线，各自已经按“书名升序、邮戳降序”排好；传送带用一个小顶堆每次挑出当前最小的内部键（`MergeIter`）。遇到同一书名的一组版本，导游按邮戳从新到旧看：最新可见的是销户章（`DEL`/`SINGLE_DEL`/`DELETE_SIZED`）→ 宣布“此书已下架”；是配料条（`MERGE`）→ 先揣进兜里继续看同组更旧的条目，直到见到锅底 `SET` 或整组只有配料，再把配料交给 `Merger` 现场煮成 `base,m1,m2`（`LazyIterator::collect_group`）。SST 数据块像活页纸，只有传送带真正翻到那一页才解码那一页（`BlockIterator`），不会为了扫描先拆整本书。

## 2 为什么需要它

各层各自有序，但放在一起并不是全局有序：点查需要知道哪个版本最新，范围扫描不能吐出重复旧版，墓碑不能被当成普通值，`MERGE` 配料不能永远夹生，快照之外的写入必须隐形。合并迭代器把这几件事收拢成一条流水线：

- **k 路归并**：`MergeIter` 用小顶堆按完整内部键比较，每次 `advance()` 只让堆顶源前进一步并 `sift_down`，成本 O(log k)，避免把全库条目收集起来排序；
- **懒读块**：SST 源用 `TableCursor { reader, iter: BlockIterator }` 按块推进，只有访问到的块才 `decode_data_block`，内存占用与当前块/当前用户键组相关，而不是全表；
- **快照与墓碑语义**：`LazyIterator` 只看 `seq <= snapshot`；`SET` 产出值、`DEL` 类隐藏键、`MERGE` 在新→旧配料表里累积，`Merger::assemble(Some(base), merges)` 或 `assemble(None, merges)` 现场折叠（`Ok(None)` 统一隐藏键）；
- **边界、前缀、过滤、blob**：`lower`（含）/`upper`（不含）、`prefix`、`table_filter`（用户键谓词）、`ResolveFunc`（把 blob handle 换成真实值）都在迭代器层统一处理；
- **两套后端**：DB 的 `new_iter` 返回懒迭代器（`DbIterator::new_lazy`），而 batch/外部 SST/旧兼容路径需要一次性物化时用 eager 后端（`DbIterator::new_eager` + `EagerState`）。Rust 版同时保留两者，行为对齐 PR #1 之前的 eager“拍照”语义与 PR #1 之后的 laziness。

## 3 长什么样

```
DB::new_iter(opts)（db/read.rs:build_lazy_iter_locked）
  当前 MemTable 快照（owned OwnedEntry，带 snapshot）─┐
  immutables 快照（owned OwnedEntry）────────────────┼─► MergeIter（min-heap by enc_key）
  L0..L6 中 file_relevant_for_iter 的表（file-backed  │        │ 堆顶：完整内部键最小者
  TableReader::open_file + BlockIterator）───────────┘        ▼
                                                     LazyIterator
  按 user_key 收集整组（同组 seq 降序、跨块/跨表）
     ├─ seq > snapshot：跳过
     ├─ 首个可见 SET：resolve blob → merger.assemble(Some(base), merges)
     ├─ 首个可见 DEL/SINGLE_DEL/DELETE_SIZED：输出 None（隐藏整组）
     └─ 组内全是 MERGE：merger.assemble(None, merges)
  再套 lower/upper/prefix/table_filter 剪枝与翻页
        │  next / prev / seek_ge / seek_lt（Result<()>）
        ▼
DbIterator { eager: Option<EagerState>, lazy: Option<LazyIterator> }
   .valid() .key() .value() .err() .seek_to_first() .seek_to_last()
   .seek_ge(user) .seek_lt(user) .next() .prev() .set_bounds() .clone_iter()

Eager 后端（Batch / 外部 SST / 测试输入）：
  Vec<BorrowedEntry> ──sort_by compare_encoded──► 按 user 分组、快照过滤、
  tombstone 隐藏、merge 折叠、bounds/prefix/table_filter ──► EagerState{items,pos,valid}
```

| 类型/字段 | Rust 定义 | 职责 |
|---|---|---|
| `IterOptions` | `{ lower/upper/prefix: Option<Vec<u8>>, table_filter: Option<TableFilterFn>, snapshot: Option<SequenceNum>, merger: Option<Merger> }` | 公开读选项；`snapshot: None` 表示最新（eager 解析为 `MAX_SEQUENCE_NUM`，DB 懒迭代解析为 `last_seq`），`Some(0)` 是合法固定快照 |
| `LazyIterOptions` | `{ snapshot: SequenceNum, merger: Option<Merger>, lower/upper/prefix, table_filter }` | 懒迭代器内部构造选项；`snapshot` 非 `Option`，直接调用者必须显式填（`default()` 为 0） |
| `BorrowedEntry` / `OwnedEntry` | `{ enc_key: Vec<u8>, value: Vec<u8> }` | eager 输入条目 / 归并源拥有的内部键值（名字沿用历史，实际均 owned） |
| `MergeIter` | `{ sources: Vec<MergeSource>, heap: Vec<usize> }` | 小顶堆多路归并；`MergeSource::{Owned(OwnedCursor), Table(TableCursor)}` |
| `TableCursor` | `{ reader: TableReader, iter: BlockIterator }` | SST 源，逐块解码；`try_clone` 调 `reader.reopen()` 并 seek 到当前键 |
| `LazyIterator` | `{ merge, resolver, merger, table_filter, snapshot, lower, upper, prefix, prefix_hi, cur_key, cur_value, valid, err }` | 懒归并 + 按组解析；延迟错误存 `err: Option<Error>` |
| `DbIterator`（别名 `DBIterator`） | `{ eager: Option<EagerState>, lazy: Option<LazyIterator> }` | 统一门面；`EagerState { items, pos, valid, opts }` 一次性物化用户键可见表 |
| `Merger` | `{ name: &'static str, assemble: fn(Option<&[u8]>, &[Vec<u8>]) -> Result<Option<Vec<u8>>> }` | 可插拔折叠算子；`merges` 为新→旧；返回 `Ok(None)` 隐藏键 |
| `DEFAULT_MERGER` / `SEMICOLON_MERGER` | `"furnace.DefaultAppend"` / `"test.SemicolonAppend"` | 默认逗号追加 / 分号测试算子；`resolve_merger` fail-open，`try_resolve_merger` 严格 |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `MergeIter::advance` | O(log k) 次键比较 | 堆顶源 `next()` 后 `sift_down`；空源出堆 |
| `MergeIter::seek_ge` / `seek_to_first` | 每源一次定位 + O(k) 建堆 | SST 源经 `BlockIterator::seek_ge` 只解首块及必要块 |
| `MergeIter::seek_all_lt` / `max_current_index` | O(k) 次源 `seek_lt` / O(k) 线性选最大 | 反向发现不用反向堆，k 为源数 |
| `LazyIterator::next/prev` | 每组 O(组大小 × log k) + 折叠成本 | `prev` 先反向发现前一组再用 `seek_ge` 正向物化并 `collect_group` |
| `new_eager_state` | O(n log n + 可见条目折叠) | 排序 + 分组一次物化，之后游标 O(1) 均摊 |
| 内存 | lazy：O(k + 当前块 + 当前组值)；eager：O(可见条目) | 懒读块的收益来自不拆整张表 |

## 4 源码实现

`merge_iter.rs` 与 `lazy_iter.rs` 核心签名（节选；`LazyIterator` 实现仍在门面，选项/`ResolveFunc` 在 `lazy_iter/options.rs`，eager 后端在 `iterator/eager.rs`，测试各自在 `*/tests.rs`）：

```rust
pub struct MergeIter { sources: Vec<MergeSource>, heap: Vec<usize> }
impl MergeIter {
    pub fn add_owned_entries(&mut self, entries: Vec<OwnedEntry>);
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R);
    pub fn seek_to_first(&mut self) -> Result<()>;
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()>;
    pub fn advance(&mut self) -> Result<()>;
    pub fn key(&self) -> &[u8]; pub fn value(&self) -> &[u8]; pub fn valid(&self) -> bool;
    pub fn seek_all_lt(&mut self, bound: &[u8]) -> Result<()>;
    pub fn max_current_index(&self) -> Result<Option<usize>>;
    pub fn source_prev(&mut self, idx: usize) -> Result<()>;
    pub fn try_clone(&self) -> Result<MergeIter>;
}
pub struct LazyIterator { /* 见上表 */ }
impl LazyIterator {
    pub fn new(opts: LazyIterOptions, resolver: Option<ResolveFunc>) -> Self;
    pub fn add_owned_entries(&mut self, entries: Vec<OwnedEntry>);
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R);
    pub fn seek_to_first(&mut self) -> Result<()>;
    pub fn seek_to_last(&mut self) -> Result<()>;
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()>;
    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()>;
    pub fn next(&mut self) -> Result<()>;
    pub fn prev(&mut self) -> Result<()>;
    pub fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>);
    pub fn clone_iter(&self) -> Result<LazyIterator>;
    pub fn err(&self) -> Option<&Error>;
}
```

- **`MergeIter` 的堆与错误传播**：`less_source(a, b)` 用 `compare_encoded_strict(self.sources[a].key(), self.sources[b].key())`，相等时用较小源下标 `a < b` 做确定性 tie-break；严格比较失败（坏编码键）返回 `Err(Error::Corruption)` 并一路从 `rebuild_heap`/`sift_down`/`advance` 上抛，不会 panic。`seek_to_first`/`seek_ge` 先让每个源定位，再 `rebuild_heap` 把有效源下标收进 `heap` 并从 `len/2-1` 倒序 `sift_down`。`advance` 取堆顶源 `sources[si].next()?`：仍有效就 `sift_down(0)`；无效就弹出堆尾补到根再 `sift_down(0)`。`key/value` 在堆空时返回 `&[]`；`close` 清空 `sources`（`TableReader` 随之 RAII 释放）与 `heap`。
- **反向与克隆**：反向迭代不维护大顶堆——`seek_all_lt(bound)`/`seek_all_last()` 清空 heap，让每个源 `BlockIterator::seek_lt(bound)` 或 `seek_to_last`；`max_current_index` 线性扫描所有有效源，用严格比较挑当前键最大者（并列取下标小者）。`TableCursor::try_clone` 调 `self.reader.reopen()?` 创建独立 reader（文件背衬在 Linux 上可走 `/proc/self/fd` 回退），新建 `block_iterator`，若原游标有效则 `seek_ge(self.iter.key())?` 恢复位置；`MergeIter::try_clone` 逐个克隆源并 `rebuild_heap`，失败路径调用 `out.close()` 清理；`LazyIterator::clone_iter` 复制选项/resolver/当前 `cur_key/cur_value/valid/err` 后替换 `merge`。
- **`LazyIterator` 的按组收集**：`new` 把 `opts.snapshot` 直接存下，预计算 `prefix_hi = prefix_successor(prefix)`（从末尾找第一个非 `0xff` 字节加一，全 `0xff` 则 `None`）；`effective_lower/upper` 把显式 bounds 与 prefix 区间合并（`lower = max(lower, prefix)`，`upper = min(upper, prefix_hi)`）。`collect_group(user_key)` 循环消耗 `merge` 中同用户键的所有条目：只有 `!terminated && seq <= snapshot` 才处理 kind——`SET` 先经 `resolve_value(user_key, raw, seq)` 解析可能的 blob handle，再 `merger.assemble(Some(&base), &merges)`，只有 `Some(v)` 才产出、`None` 隐藏键，随后置 `terminated=true`；`MERGE` 解析后 `merges.push(mv)`（新→旧）；`DEL | SINGLE_DEL | DELETE_SIZED` 置 `deleted=true; terminated=true`；其他 kind 忽略。遇到用户键变化就停。最后：若 `terminated`，`deleted` 返回 `Ok(None)`，否则返回 `Ok(result)`；若未终结且有 `merges`，调 `merger.assemble(None, &merges)`；否则 `Ok(None)`（整组隐藏）。注意 `merges` 传给 `Merger` 的顺序是**新→旧**，默认 `append_comma` 逆序消费输出 `base,m1,m2`（旧→新）。
- **懒迭代器的前进、反向与生命周期错误**：`advance_forward` 循环取堆顶用户键，若超过 `effective_upper` 立即置无效；不在 lower/prefix/table_filter 内则 `drain_group` 把同键整组吃掉（`merge.advance()`）再继续；通过过滤就 `collect_group`，产出 `cur_key/cur_value`（两者都是 owned `Vec<u8>`，不借用块缓冲）并置 `valid=true`。`seek_to_first` 把有效下界编码成 `make_low_bound(user)`（`user ++ trailer(MAX_SEQUENCE_NUM, Kind(0xff))`）调用 `merge.seek_ge` 后前进；`seek_ge(target)` 对 **用户键** 目标取 `max(target, effective_lower)` 做同样定位。`seek_to_last`/`seek_lt`/`prev` 走 `find_reverse`：用 `seek_all_lt(make_low_bound(bound))` 或 `seek_all_last` 进入反向发现模式，反复用 `max_current_index` 找最大当前键并处理 upper/prefix/filter 越界，然后用 `make_low_bound(cand)` 调 `merge.seek_ge` 正向定位，最后 `collect_group(cand)` 物化值；若该组不可见（被墓碑或合并结果 None）就 `seek_reverse_below(cand)` 继续往前找。`set_bounds` 只收紧不放宽：新 lower 必须大于当前 lower、新 upper 必须小于当前 upper 才采纳，并清空当前位置；出错后直接返回。每个公开移动方法开头 `check_err()` 若有历史错误就返回它；内部出错时 `fail(e)` 记录 `err = Some(e)`（保留第一个）、清空 `cur_*` 并置 `valid=false`，同时返回 `Err(e)`；`DbIterator::err()` 暴露该延迟错误（测试 `lazy_iter_surfaces_data_block_corruption_via_err`、`lazy_iter_surfaces_blob_resolution_errors` 锁定）。
- **blob 解析与回调所有权**：`LazyIterator::resolve_value` 先用 `decode_blob_handle_strict(raw)`：非 magic 直接复制，magic 损坏返回 `Corruption`，合法句柄调用 `resolver(user_key, raw, seq)`（`ResolveFunc` 带内部键 seq），若 `resolver` 为 `None` 返回 `Err(Error::Corruption)`。DB 在 `build_lazy_iter_locked` 传入 `make_external_resolver`，按 `BlobHandle` 读记录并校验长度/key/seq，失败返回 `Corruption`；`lazy_iter.rs` 测试里用自定义 resolver 模拟错误。类型别名都是 `Arc<dyn Fn ... + Send + Sync>`，克隆成本是 Arc 引用计数，闭包可安全跨线程（尽管 `DB` 本身用 Mutex 串行）。
- **DB 装配与 eager 后端**：`db/read.rs:build_lazy_iter_locked` 取 `merger = self.opts.merger()`，`snapshot = opts.snapshot.unwrap_or(self.last_seq)`，创建 `LazyIterator`；`add_memtable_snapshot` 把当前 `MemTable`（若非空）与每个 `immutables` 的全部条目克隆成 `OwnedEntry` 加入源（保证内存表后续变化不影响已构建迭代器）；对每个层的 `FileMeta` 用 `file_relevant_for_iter` 按 lower/upper/prefix 范围剪枝，可选 `prop_filter: &Filter` 经 `table_passes_filter` 过滤表属性，通过后 `open_file_table_for_iter_locked` 以 `TableReader::open_file` 打开独立文件 reader 并 `add_table_reader`。`DbIterator::new_iter`/`new_iter_with_property_filter` 返回 `DbIterator::new_lazy(lazy)`；`new_external_iter` 把外部 SST 读入内存 `TableReader` 后用 `DbIterator::new_eager`。Eager 的 `new_eager_state` 先把 `BorrowedEntry` 转成 `OwnedEntry` 并按 `compare_encoded` 排序，按用户键分组，先判 bounds/prefix/table_filter（不过整组跳过），组内 `seq > snapshot` 跳过，首个 SET 调 `merger.assemble(Some(base), &merge_parts)` 且 `None` 隐藏整组，DEL 隐藏整组，无终结但有 merge_parts 时 `assemble(None, &merge_parts)`；`opts.snapshot` 缺省用 `MAX_SEQUENCE_NUM`，`opts.merger` 缺省用 `DEFAULT_MERGER`。
- **`DbIterator` 门面**：`valid/key/value` 对两种后端分派；`key()` 返回用户键（eager 的 `VisibleItem.user_key` 或 lazy 的 `cur_key`），无效时返回 `&[]`；`value()` 同样，空值也是合法可见值；`seek_to_first/seek_to_last/seek_ge/seek_lt/first/last/next/prev/clone_iter` 返回 `Result<()>`/`Result<DbIterator>`，`set_bounds` 不返回结果；`Merger::assemble` 与 `resolve_merger`：`Options::validate` 用 `try_resolve_merger` 对未知 merger 名报 `Error::UnknownMerger`，而 `Options::merger()`（运行期解析）用 `resolve_merger` fail-open 回落默认，两者语义差别要记住。compaction 从不调用 `assemble`，只原样搬运 `MERGE` 操作数，所以换算子对历史数据“读时生效”。
- **与旧实现差异**：Zig 原版 `iterator.zig` 是构造时 `collect-sort-dedupe` 的 eager 快照表（Rust 的 `EagerState` 保留了它的语义），PR #1 后新增 `merge_iter/lazy_iter` 的懒归并（Rust `MergeIter` + `LazyIterator`，DB `new_iter` 默认走 lazy）；Rust 版把错误从错误联合变成 `Result` 并把延迟错误保存在 `LazyIterator.err`；源游标借用改为 owned/`Arc`，`TableCursor::try_clone` 通过 `reopen` 获得独立句柄；`Merger` 从 Zig 函数指针 vtable 改为 Rust `fn` 指针结构体，不引入 trait object；`IterOptions.snapshot` 是 `Option<SequenceNum>`，`LazyIterOptions.snapshot` 是具体数值且 `Default` 为 `MAX_SEQUENCE_NUM`（与 `IterOptions::default()` 一致，避免默认看到空快照）。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交 `src/kv/iterator.zig` 建立“收集输入 → 按内部键排序 → 按 user 分组 → 快照/tombstone/merge → 可见表”的 eager 快照迭代器，读路径先能用。
- **`e4c6e03`**：补齐 `first/last/seekLT/clone/setBounds`、`DeleteSized` 与索引 batch 自读，范围压与迭代器 API 成形；`870ba01` 给迭代构造加文件级范围/前缀剪枝，减少打开无关 SST。
- **`c8c1320`**：修复 `newIter` 借用缓存条目导致的 use-after-free（跨文件驱逐后悬垂），改为即用即拷贝并给 `materializeRangeDel` 扫描加界；`9130462` 修 `pruneRecentWrites` 边遍历边删除造成的残留假冲突。
- **`014ab8d`**：合并语义收归可插拔 `Merger`（Zig 版 `src/kv/merger.zig` + `Options.merger_name` + `IterOptions.merger`），compaction 从不折叠、读时统一调用 `assemble`。
- **原 Zig PR #1 方向**：引入懒 k 路归并迭代器与流式压缩，`BlockIterator` 按块读 SST、`FileRoller` 滚动输出；这是 Rust `MergeIter`/`LazyIterator`/`FileRoller` 的直接设计来源，Rust 版在 `fbaf754` 落地并由 `c2c5a15` 补齐安全 reopen 与端到端 parity。
- **Rust 移植 `fbaf754`**：落地 `merge_iter.rs`（`6286c5d` 统一 `Ok(None)` 隐藏语义、`ResolveFunc` 增加 seq 参数、`LazyIterOptions::default` 改为最新快照）（`MergeIter`/`OwnedCursor`/`TableCursor`/`MergeSource`/`OwnedEntry`）、`lazy_iter.rs`（`LazyIterator`/`LazyIterOptions`/`ResolveFunc`/`prefix_successor`/`make_low_bound`）、`iterator.rs`（`DbIterator`/`EagerState`/`IterOptions`/`BorrowedEntry`/`TableFilterFn`）与 `merger.rs`（`Merger`/`DEFAULT_MERGER`/`SEMICOLON_MERGER`/`resolve_merger`/`assemble_default`）；`db.rs:new_iter` 默认返回懒迭代器，eager 留给 batch 与外部表。
- **架构分层 `500e450`**：`lazy_iter.rs` 拆出 `lazy_iter/{options,tests}.rs`，`iterator.rs` 拆出 `iterator/{eager,tests}.rs`，`DbIterator`/`LazyIterator` 公开路径与行为不变。
- **`c2c5a15`（PR #1 Rust 补齐）**：为 `TableReader::reopen` 补 Linux `/proc/self/fd` 回退并新增 `lazy_iterator_forward_backward_seek_clone_parity`（`db.rs`）端到端测试：多阶段写/删/merge/blob/flush/compact + pinned/latest 快照 + 前向/后向/seek/prefix/table_filter/set_bounds/clone，覆盖构造懒迭代器后旧 SST 被 unlink 仍可克隆读取；`80484c8` 合并 PR #1。

## 6 动手玩

实验 1——归并核心与懒迭代器单测：

```sh
cargo test -p furnacedb-kv --lib merge_iter::tests::merge_iter_order_advance_and_clone
cargo test -p furnacedb-kv --lib merge_iter::tests::merge_iter_reverse_max_current_and_table_source
cargo test -p furnacedb-kv --lib lazy_iter::tests::lazy_iterator_forward_backward_and_seek
```

除第一条外，`merge_iter_reverse_max_current_and_table_source` 验证反向发现/克隆与 SST 源；`lazy_iter` 模块里还有 `lazy_iterator_bounds_prefix_filter_set_bounds`、`lazy_iterator_snapshot_and_empty_value`、`lazy_iterator_with_table_source` 覆盖边界、快照/空值与 `TableReader` 块源。

实验 2——eager vs lazy 与 DB 端到端：

```sh
cargo test -p furnacedb-kv --lib iterator::tests::eager_iterator_merge_tombstone_bounds_prefix_snapshot
cargo test -p furnacedb-kv --lib db::tests::db_custom_merger_semicolon
cargo test -p furnacedb-kv --lib db::tests::lazy_iterator_forward_backward_seek_clone_parity
```

另外 `eager_iterator_default_options_see_latest`、`lazy_iterator_surfaces_blob_resolution_errors`、`db_iterator_scans_bounds_prefix_filter`、`db_iterator_survives_cache_eviction` 分别守住缺省快照、blob 解析错误、DB 范围扫描与缓存驱逐。`db_custom_merger_semicolon` 把 `Options::merger_name` 设为 `"test.SemicolonAppend"`，写同一组 SET+MERGE 后应当读出分号拼接的结果；`lazy_iterator_forward_backward_seek_clone_parity` 会在懒迭代器存活时继续 flush+compact 让旧 SST 被删除，再验证原迭代器与 `clone_iter` 仍按构造时快照读出结果。

实验 3——CLI 扫描与 Rust 小实验：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-merge /tmp/ds-merge-demo
./target/release/furnacedb put /tmp/ds-merge a 1
./target/release/furnacedb put /tmp/ds-merge b 2
./target/release/furnacedb scan /tmp/ds-merge a
```

```rust
use furnacedb_kv::{DB, IterOptions, Options};
let db = DB::open("/tmp/ds-merge-demo", Options::for_tests()).unwrap();
db.set(b"a", b"base").unwrap();          // seq=1
db.merge(b"a", b"m1").unwrap();          // seq=2
db.merge(b"a", b"m2").unwrap();          // seq=3
db.delete(b"b").unwrap();                // seq=4，不存在的键写墓碑应被隐藏
let mut it = db.new_iter(IterOptions::default()).unwrap();
it.seek_to_first().unwrap();
assert_eq!((it.key(), it.value()), (&b"a"[..], &b"base,m1,m2"[..]));
it.next().unwrap(); assert!(!it.valid());
let mut old = db.new_iter(IterOptions { snapshot: Some(1), ..Default::default() }).unwrap();
old.seek_to_first().unwrap(); assert_eq!(old.value(), &b"base"[..]);
db.close().unwrap();
```

思考：把 `snapshot` 设为 `Some(0)` 与 `None` 分别看到什么？如果把 `LazyIterator::collect_group` 里 `MERGE` 的 `merges.push` 改成头插，默认 `append_comma` 的输出会变成什么？

## 7 自测 4 问

1. `lower`/`upper`/`prefix`/`table_filter` 的包含关系与判定顺序是什么？
   <details><summary>答案</summary>`lower` 含（`>= lower`），`upper` 不含（`< upper`）；`prefix` 是用户键前缀匹配，并与 `lower/upper` 合并成有效区间（`prefix_successor` 计算排他上界）。在 `LazyIterator` 中先判上界（超过直接无效）、再判下界/前缀/表过滤（不过就 `drain_group` 整组跳过），`EagerState` 则在分组前用同一组用户键谓词整组跳过。`set_bounds` 只允许收紧，不能放宽或清空已有边界。</details>

2. `LazyIterator` 的反向迭代为什么比前向贵？它如何得到正确的前一组值？
   <details><summary>答案</summary>`MergeIter` 只有按最小键的小顶堆，没有大顶堆；`prev`/`seek_lt`/`seek_to_last` 走 `find_reverse`：先让所有源 `seek_lt(bound)`（或 `seek_to_last`）进入反向发现模式，每步用 `max_current_index` 线性扫描 k 个源找最大当前键，处理 bounds/prefix/filter 剪枝；找到候选用户键后用 `make_low_bound(cand)` 让所有源 `seek_ge` 正向定位，再 `collect_group` 把该用户键的所有版本收集折叠；若该组不可见（墓碑/全被过滤），再 `seek_reverse_below` 继续向前。所以反向每一步可能多一次正向 seek 与整组收集，成本高于前向一次堆推进。</details>

3. `MERGE` 链在迭代器里如何收尾？`Merger` 收到的 `merges` 顺序是什么？compaction 会提前折叠吗？
   <details><summary>答案</summary>`collect_group` 遇到 `MERGE` 就按遇到的顺序（同组内部键 seq 降序，即新→旧）压入 `merges`，继续看同组更旧条目；若遇到可见 `SET`，把 `SET` 值解析 blob 后作为 `base`，调用 `merger.assemble(Some(&base), &merges)`；若遇到 DEL 类就隐藏整组；若整组没有终结者但有配料，调用 `assemble(None, &merges)` 生成无锅底版本。默认 `append_comma` 把新→旧的 `merges` 逆序拼成 `base,m1,m2`（旧→新）。compaction 从不折叠，只原样保留操作数，因此才可以在读时换用不同 `Merger` 并追溯既往。</details>

4. 为什么迭代器可以是“懒”的又保证快照隔离？克隆一个懒迭代器时 SST 源怎么处理？
   <details><summary>答案</summary>DB 在 `build_lazy_iter_locked` 构造迭代器时把当前/不可变 MemTable 的条目克隆成 owned `OwnedEntry` 源，并为 SST 文件打开独立 `TableReader`（按 `file_num` 而非缓存共享句柄），同时固定 `snapshot = opts.snapshot.unwrap_or(last_seq)`；之后继续写入/flush/compaction 不会改变已加入源的旧条目与旧表文件，快照之外的版本由 `seq <= snapshot` 过滤掉。SST 文件被压缩删除后，原 `TableReader` 仍持有打开的 fd，`clone_iter` 时 `TableCursor::try_clone` 调 `TableReader::reopen()`——Linux 下路径不存在会走 `/proc/self/fd/<fd>` 创建独立文件描述并重新定位到当前键，所以克隆仍读到旧 inode 的内容。</details>

## 8 误区与扩展

- **误区 1：“迭代器能看到构造之后的实时写入”** → 纠正：迭代器是 detached 快照视角，`snapshot` 固定（DB 默认取 `last_seq`）；后续写入的 seq 更高被过滤，内存表源在构造时就克隆成 owned 条目，不随 MemTable 更新变化。
- **误区 2：“`MERGE` 会在 compaction 时提前煮好”** → 纠正：compaction 只搬运原始操作数并保留 `MERGE` kind，折叠永远发生在读时的 `Merger::assemble`；也正因此换 `Options::merger_name` 会影响旧数据的读出结果。
- **误区 3：“`DbIterator::new_eager` 就是 `DB::new_iter` 的实现”** → 纠正：Rust 版 DB 的 `new_iter`/`new_iter_with_property_filter` 返回 `DbIterator::new_lazy`（`LazyIterator` + `MergeIter` + `BlockIterator` 按块读）；eager 后端只用于 batch、`new_external_iter` 或显式 `new_eager` 调用，两者共享 `IterOptions`、`Merger` 与快照/墓碑语义但构造代价不同。
- **误区 4：“`Merger::assemble` 返回 `Ok(None)` 会把键当不存在”** → 纠正：`Ok(None)` 是算子语义“隐藏该键”（例如自定义算子丢弃所有配料），迭代器据此跳过输出；`Err` 才是读取/解析错误，会通过方法返回值和 `LazyIterator::err()` 暴露。此外 `resolve_merger` 未知名 fail-open 回落默认，严格校验由 `Options::validate` 的 `try_resolve_merger` 负责，别混用。
- **下一步**：读 [内存表](memtable.md) 与 [SSTable](sstable.md) 看两类源如何产生有序版本 → [内部键](internal-key.md) 理解堆比较全序 → [块缓存](block-cache.md) 看 DB 点查与迭代器为何走不同 reader 路径；扩展阅读 `../docs/06-Batch与Iterator-打包员与导游.md`、`../docs/pluggable-merger.md`、`../docs/parallel-subcompaction.md`、`../.algorithms/compaction.md`、`../.algorithms/ondemand-read.md`、`../.commit/014ab8d-pluggable-merger.md`、`../.commit/c8c1320-iterator-use-after-free.md`、`../.commit/c2c5a15-pr1-rust-parity.md`。
