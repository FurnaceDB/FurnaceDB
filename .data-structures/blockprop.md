# 门卫名单与书架字典：表属性过滤和比较器

> 一句话：它是“整表先看门牌区间，没可能含目标前缀就不进门”的表级过滤（`TableProperties/PrefixFilter/Filter`）加“按什么序排书架”的可插拔比较器（`Comparer`）；Rust 源码在 `crates/furnacedb-kv/src/blockprop.rs` 与 `crates/furnacedb-kv/src/comparer.rs`，解析与校验在 `crates/furnacedb-kv/src/options.rs`，读路径接线在 `crates/furnacedb-kv/src/db.rs`（`file_relevant_for_iter/table_passes_filter`），行号漂移，以符号名为准。

## 1 生活比喻

小区有若干栋楼（SST 文件），每栋门口贴着一张“本栋住户 key 的最小～最大值”门卫名单（`TableProperties { smallest_user, largest_user }`）。你想找 `app/7` 时，门卫只放行区间可能与 `app/` 相交的楼（`PrefixFilter::intersects`），其余整栋跳过，不用开门翻每一户。名单缺失（某侧 `None`）或判断不了时，门卫一律放行——误放最多多开一栋楼，误杀会丢数据。

另一本册子是“书架排序字典”（`Comparer`）：同样一组字节，按什么规则比较大小。字典本身是 `name + compare: fn(&[u8], &[u8]) -> Ordering` 的函数指针结构，当前内置默认字节序 `leveldb.BytewiseComparator` 与示例 `test.Fixed4Prefix`（目前比较函数同样是字节序，`fixed4_prefix/fixed4_split` 是独立的 4 字节前缀辅助函数）。配置里名字拼错时有两套策略：读旧数据的 `resolve_comparer` 回退默认（fail-open 保可开库），而 `DB::open` 首先执行的 `Options::validate` 会返回 `UnknownComparer` 大声拦截（fail-loud 保不拿脏配置跑全库）。关键边界：当前 Rust 版的 `compare_user` 核心排序仍是字节序，`Options.comparer()` 在 `excise` 等路径使用并作为公开缝隙暴露；不要把 `FIXED4_COMPARER` 当成已经改变全库排序的能力。

## 2 为什么需要它

- 没有表级过滤：按前缀扫描时要对每个 SST 文件 `open` 并解码块，I/O 与 CPU 放大；
- 没有显式 `Filter`/`TableProperties` 缝：自定义表级统计（条目数、数据字节数、首尾键）无处挂，调用方只能自己扫表；
- 没有比较器解析与校验：排序规则一旦在不同模块或不同配置里分叉，SST 索引、迭代器、合并和事务冲突都会静默错乱。

`PrefixFilter` 是确定性的区间判断：只依据 `smallest_user/largest_user` 与目标前缀的字节关系，不做概率猜测；块级 Bloom filter 是另一层（有假阳性、无假阴性）的概率结构，两者叠加使用。

## 3 长什么样

```text
表属性（来自 FileMeta 或读表统计）：
  TableProperties{ num_entries, data_bytes, smallest_user: Option<Vec<u8>>, largest_user: Option<Vec<u8>> }

PrefixFilter::table_filter：
  缺 lo 或 hi ──────────────────────────────► true（fail-open）
  hi < prefix ──────────────────────────────► false（整表跳过）
  lo.starts_with(prefix) || hi.starts_with ─► true
  其余情况返回 lo < prefix ─────────────────► 跨档为 true，其余为 false

DB 读路径：
  new_iter(IterOptions) ──► file_relevant_for_iter(FileMeta, lower, upper, prefix)
                                   │ 用 PrefixFilter 剪整表
                                   ▼
  new_iter_with_property_filter(..., &Filter) ──► table_passes_filter(reader, &Filter)
                                   │ 读表构造 TableProperties 后 intersects
                                   ▼
                            LazyIterator 只挂被放行的表
```

| 符号 / 方法 | 语义 | 错误 / 代价 |
|---|---|---|
| `TableProperties` | 单表聚合统计：条目数、数据字节、最小/最大 user key | 全字段 owned / `Option`，可 `Default` |
| `Collector`（别名 `BlockPropertyCollector`） | 建表/观察期回调集合：`on_add/on_finish/on_reset` | `Arc<dyn Fn + Send + Sync>`；未设回调的行为是 no-op / 空 blob |
| `Filter { name, matcher: Option<FilterCallback> }` | 表级谓词，`intersects(&TableProperties)->bool` | `matcher=None` 一律 `true`（fail-open） |
| `PrefixFilter::new/table_filter/filter` | 按前缀生成表级过滤器 | 缺界放行；名称 `"test.PrefixFilter"` |
| `Comparer { name, compare }` | `equal/less/compare` 包装函数指针 | `Copy`；`resolve_comparer` 未知名回落默认 |
| `try_resolve_comparer` | 严格名字查找 | 未知名返回 `None`，供 `Options::validate` 使用 |
| `fixed4_prefix/fixed4_split` | 取前 4 字节 / 截断后长度 | 短键自动钳位，不越界 |

不变量：过滤谓词只允许“误放”（false positive）不允许“误杀”（把可能有关的表判 false）；`Options.validate` 必须拒绝未知名 `comparer_name`/`merger_name`；表属性过滤不得改变读结果，只减少候选表。

## 4 源码实现

- **属性与回调**（`crates/furnacedb-kv/src/blockprop.rs:TableProperties/BlockPropertyCollector/Collector/Filter/PrefixFilter`）：`TableProperties` 用 `Option<Vec<u8>>` 表达“未知边界”，`num_entries: usize`、`data_bytes: u64` 便于统计；`AddCallback/FinishCallback/ResetCallback/FilterCallback` 都是 `Arc<dyn Fn... + Send + Sync>`，因此闭包可捕获 `Arc<Mutex<...>>` 等共享状态（Rust 用闭包替代 Go 的 `Ctx` 指针）。`BlockPropertyCollector::add/finish/reset` 在回调缺省时分别 no-op、返回空 `Vec`、no-op；`Filter::intersects` 在 `matcher=None` 时返回 `true`，这是表级过滤器的 fail-open 兜底。
- **前缀判断**（`blockprop.rs:PrefixFilter::table_filter`）：先 `let (Some(lo), Some(hi)) = (...) else { return true; }`；`hi < prefix` 判无关返回 false；`lo.starts_with(prefix)` 或 `hi.starts_with(prefix)` 返回 true；否则返回 `lo < prefix`（覆盖“lo 在 prefix 前、hi 跨过 prefix”的跨档情形）；空前缀的 `starts_with` 总为真，因此默认空过滤器放行所有表（测试 `prefix_filter_intersections`、`collector_callbacks`）。
- **比较器**（`crates/furnacedb-kv/src/comparer.rs:Comparer/DEFAULT_COMPARER/FIXED4_COMPARER/resolve_comparer/try_resolve_comparer/fixed4_prefix/fixed4_split`）：`Comparer` 只含 `&'static str` 名称与函数指针，`compare/equal/less` 都是薄包装；`bytewise_compare` 直接 `a.cmp(b)`；`resolve_comparer(name)` = `try_resolve_comparer(name).unwrap_or(DEFAULT_COMPARER)`，因此读旧数据能 fail-open 到字节序；`try_resolve_comparer` 只认两个名字，其余 `None`。
- **配置校验与入口**（`crates/furnacedb-kv/src/options.rs:Options::comparer/Options::validate`）：`Options.comparer()` 委托 `resolve_comparer(&self.comparer_name)`，`Options::merger()` 结构相同；`Options::validate()` 用 `try_resolve_comparer`/`try_resolve_merger` 校验名字并返回 `Error::UnknownComparer`/`UnknownMerger`，同时拒绝零值尺寸与零并发配置；`DB::open` 第一行 `opts.validate()?`。`DB::excise_locked` 等少数路径实际调用 `self.opts.comparer().compare`；核心 user-key 比较 `compare_user` 仍是字节序，修改排序语义需要同步改内部键编码与所有比较点，不能只换一个名字。
- **读路径接线**（`crates/furnacedb-kv/src/db.rs:file_relevant_for_iter/table_passes_filter/DB::new_iter_with_property_filter/DB::build_lazy_iter_locked`）：`file_relevant_for_iter` 从 `FileMeta.smallest_enc/largest_enc` 解出 user key，先按 `lower/upper` 做交叉判断，再用 `PrefixFilter` 构造 `Filter` 和 `TableProperties` 判前缀；解码失败时返回 `true` 保守放行。`table_passes_filter` 用 `TableReader::block_iterator()` 扫完整张表，累计首尾 user key、条目数与字节数构造 `TableProperties`，再 `flt.intersects(&props)`——所以这是“读表算属性再投票”的显式 opt-in 缝，不是已经序列化在 SST footer 里的持久属性。`build_lazy_iter_locked` 在开表前先 `file_relevant_for_iter` 剪枝，若调用者传入 `Filter` 再 `table_passes_filter`，通过才 `lazy.add_table_reader(r)`。
- **错误与所有权**：表属性与比较器操作返回 `bool`/`Ordering` 或 `Result<()>`；`Filter`/`Collector` 用 `Clone` 共享 `Arc` 回调，不要求调用方手工释放；读表过滤出错会经 `DB::new_iter*` 返回 `Result`，不会静默把坏表当空表。`Options::validate` 的 fail-loud 与 `resolve_*` 的 fail-open 分工明确：建库/改配置卡死，读旧库保兼容。

## 5 在本仓库的演进

- **原 Zig 阶段**：`.commit/68f5aed-lsm-foundation.md` 记录 `blockprop`/`comparer` 随初版 LSM 地基加入；`.commit/e4c6e03-delete-sized-caches.md` 记录 `Collector/Filter` 接口定型与表级剪枝接线；`.commit/870ba01-perf-caches-pruning.md` 记录 `PrefixFilter` 在 `fileRelevantForIter` 构造期剪枝、避免打开无关 SST，并把表统计缓存下来；`.commit/014ab8d-pluggable-merger.md` 记录 comparer/merger 同构的函数指针 + `resolve/tryResolve` 双策略；`.commit/5e6ecd3-decouple-storage-layers.md` 记录 typo 从静默回退升级为 `Options.validate` fail-loud（`DB.open` 首行执行）。
- **Rust 完全移植 `fbaf754`**：重写为 `crates/furnacedb-kv/src/blockprop.rs` 与 `comparer.rs`，把回调改为 `Arc<dyn Fn + Send + Sync>`，用 `Option<Vec<u8>>` 表达无界表属性；`Options::validate` 在 `DB::open` 首行强制，错误升级为 typed `Error::{UnknownComparer,UnknownMerger,InvalidOptions}`（`.commit/fbaf754-rust-port.md`）。`Filter::intersects` 与 `PrefixFilter::table_filter` 保持 fail-open，测试 `prefix_filter_intersections`、`collector_callbacks`、`comparer_resolution_and_order`、`validate_rejects_bad_config` 与 DB 侧 `db_property_filtered_iterator`、`db_iterator_scans_bounds_prefix_filter` 覆盖了剪枝与属性过滤。
- **相关存储缝**：`5e6ecd3`（git 历史可查）的解耦与 `6d28f21` 的 `KvStore` 迁移为上层提供窄接口；本手册与 `storage-seam.md` 的 `Options` 投影共享同一份 `crates/furnacedb-kv/src/options.rs`，PR #1 补齐 `c2c5a15` 加强了 `DB::new_iter` 背后的懒迭代器与安全 reopen（旧快照在旧 SST 被删后仍能读）。

## 6 动手玩

```sh
cargo test -p furnacedb-kv --lib prefix_filter_intersections
cargo test -p furnacedb-kv --lib collector_callbacks
cargo test -p furnacedb-kv --lib comparer_resolution_and_order
cargo test -p furnacedb-kv --lib validate_rejects_bad_config
cargo test -p furnacedb-kv --lib db_property_filtered_iterator
cargo test -p furnacedb-kv --lib db_iterator_scans_bounds_prefix_filter
```

小实验：手造 `TableProperties` 观察 prefix 过滤三段判定，并对比严格解析/宽松解析：

```rust
use furnacedb_kv::{
    resolve_comparer, try_resolve_comparer, Filter, PrefixFilter, TableProperties,
};

fn props(lo: Option<&[u8]>, hi: Option<&[u8]>) -> TableProperties {
    TableProperties {
        smallest_user: lo.map(|b| b.to_vec()),
        largest_user: hi.map(|b| b.to_vec()),
        ..Default::default()
    }
}

fn main() {
    let flt = PrefixFilter::new(b"app/").filter();
    assert_eq!(flt.name, "test.PrefixFilter");
    assert!(flt.intersects(&props(Some(b"app/a"), Some(b"app/z"))));
    assert!(flt.intersects(&props(Some(b"a"), Some(b"bzz")))); // 跨档放行
    assert!(!flt.intersects(&props(Some(b"zzz"), Some(b"zzzz"))));
    assert!(flt.intersects(&props(None, None)));               // 缺界 fail-open

    let passthrough = Filter::default();
    assert!(passthrough.intersects(&props(Some(b"x"), Some(b"y")))); // 无 matcher 也放行

    assert_eq!(resolve_comparer("typo").name, "leveldb.BytewiseComparator");
    assert!(try_resolve_comparer("typo").is_none());
}
```

再把 `Options.comparer_name` 改成 `"typo"` 调 `Options::validate()`，应看到 `Err(Error::UnknownComparer)`，体会“读 fallback、写配置大声报错”的分工。

## 7 自测 3 问

1. 过滤器为什么只允许误放、不允许误杀？如果边界缺失应返回什么？
   <details><summary>答案</summary>误放只会多读一张表（变慢），误杀会把可能含目标 key 的表跳过，导致查询结果缺数据（变错）。因此 `PrefixFilter::table_filter` 在 `smallest_user` 或 `largest_user` 为 `None` 时返回 `true`，`Filter::intersects` 在 `matcher` 为 `None` 时也返回 `true`；`file_relevant_for_iter` 解不开 `FileMeta` 边界时同样保守放行。</details>

2. `Options::comparer()` 与 `Options::validate()` 为什么一个 fail-open 一个 fail-loud？
   <details><summary>答案</summary>`resolve_comparer` 是读路径遗留名称的兼容策略：遇到不认识的字符串回退到默认字节序，保证旧数据仍能打开；`Options::validate` 在 `DB::open` 首行用 `try_resolve_comparer` 严格判断，拼错就返回 `UnknownComparer`，避免新库在错误配置下悄悄按别的顺序排序。两者共享同一张名字表，只是调用场景不同。</details>

3. 块属性过滤和 Bloom filter 是一回事吗？`table_passes_filter` 为什么不是免费的？
   <details><summary>答案</summary>不是。Bloom filter 是块/SST 内的概率结构，用位数组回答“key 是否可能在表里”，有假阳性、无假阴性；`PrefixFilter` 是基于表首尾键的确定性区间判断，整表跳过或放行。`table_passes_filter` 要遍历整张表的 `BlockIterator` 才能算出 `TableProperties`，因此代价是读表；O(1) 的廉价路径是 `file_relevant_for_iter` 直接利用 `FileMeta` 首尾键。</details>

## 8 误区与扩展

- **误区 1：“`PrefixFilter` 就是块级 Bloom filter”** → 纠正：前缀过滤是表级、确定性的首尾键区间判断，不做哈希位数组；Bloom 在 `TableReader` 的块/表读路径上单独工作。两者可以叠加：先用元数据剪整表，再用 Bloom 剪未命中 key。
- **误区 2：“比较器只是排序函数，随便换个名字不影响”** → 纠正：比较器是 SST 索引、迭代器、合并和事务冲突判定的全局序契约。当前 Rust 版 `Options::validate` 拒绝未知名字，`resolve_comparer` 仅对旧配置 fail-open；而 `FIXED4_COMPARER` 目前与字节序同序，核心 `compare_user` 也仍是字节序，不要假设换名就能启用前缀分区排序。
- **误区 3：“`BlockPropertyCollector` 生成的属性会自动写进 SST footer 并持久化”** → 纠正：Rust 版 `blockprop.rs` 提供的是回调式 collector 与表级 `Filter` 缝；`TableProperties` 在 `table_passes_filter` 里通过读取表条目现算，SST 构建器本身只写 Bloom/索引/footer 与 `FileMeta` 首尾键，并未序列化通用块属性。需要使用 `DB::new_iter_with_property_filter` 传入自定义 `Filter`。
- **误区 4：“`file_relevant_for_iter` 漏表了也没关系，迭代器会兜底”** → 纠正：迭代器只挂载通过 `file_relevant_for_iter` 的表，前缀/bounds 剪枝若判错会直接漏结果；因此所有解码失败与边界缺失都选择放行，且前缀判断专门用 `PrefixFilter::table_filter` 的三段逻辑并测试了跨档/空界/空 prefix 用例。
- **下一步读**：[sstable.md](./sstable.md)（`FileMeta` 首尾键与文件格式）→ [bloom-filter.md](./bloom-filter.md)（块级概率过滤）→ [storage-seam.md](./storage-seam.md)（`Options` 校验与事件）→ [.algorithms/ondemand-read.md](../.algorithms/ondemand-read.md)（按需读与剪枝）→ [.commit/870ba01-perf-caches-pruning.md](../.commit/870ba01-perf-caches-pruning.md) → [.commit/fbaf754-rust-port.md](../.commit/fbaf754-rust-port.md)。
