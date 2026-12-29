# 总写最新的小黑板：MemTable 的双后端与版本链折叠

> 一句话：`crates/furnacedb-kv/src/memtable.rs` 的 `MemTable` 把最新写入按内部键攒在有序索引（`SkipList` 或 `RBTree`，由 `MemtableBackend` 选择）里，提供 `put/set/delete/merge/apply_batch`、`get_chain/is_shadowed/get` 与统一 `MemTableIterator`；写满后由 `db.rs` 冻结并 flush 成 L0 SSTable。（符号以源码为准）

## 1 生活比喻

咖啡馆柜台有块只记“今天新单”的小黑板。同一道菜被反复修改，黑板上就留下几行：`宫保鸡丁@9(加辣)`、`@10(免辣)`、`@11(销户：今日售罄)`。客人问“现在还有吗”，店员从最新一行往下看：先见到销户章就直接答“没了”，哪怕下面还有更早的“加辣”版本；见到配料条（`MERGE`）就先揣兜里继续往下翻，直到找到锅底（`SET`）再按顺序叠起来；只有配料没有锅底的单子，要跑去后厨（更深的 SST 层）继续问。

黑板写满了怎么办？店员“刺啦”把整块黑板撕下来，按现有顺序装订成册（flush 成 SSTable）搬进仓库，换一块空黑板继续记。担心撕黑板时停电？每写一笔之前，收银台已经先在 WAL 小票本上记了一行。至于黑板本身的“骨架”，默认是跳表，也可以旋钮切到红黑树——**排序、可见性、版本链规则一模一样**，换的只是底层结构。

## 2 为什么需要它

如果每次 `put` 都直接写一个 SSTable 文件，小写入会被放大成大量小文件，compaction 永远追不上。MemTable 把随机写先攒成内存里的有序结构，攒满后一次性顺序刷盘，把“多次随机写”变成“一次顺序写”。它还承担三件读侧核心语义：

1. **版本链折叠**：同一用户键的多条内部键记录按 seq 降序排列，读取时通过 `snapshot` 过滤，`SET` 终结、`DEL` 盖帽、`MERGE` 继续向旧版本或下一层收集配料。
2. **原子批量应用**：`apply_batch` 把 `Batch` 的点操作按 `base_seq + i` 顺序插入，保证同一批次内每个操作都有确定 seq。
3. **可切换索引后端**：默认 `MemtableBackend::SkipList`；`Options::memtable_backend` 可切 `MemtableBackend::RbTree`，通过同一组公开方法和统一迭代器保持契约一致。

它不是跨层读取的终点：生产点查在 `db/read.rs:get_at_locked` 里拿 `MemTable::get_chain`（不再用 1,048,576 次迭代的静默截断上限，seq 严格递减天然有界；返回的 `Chain` 携带 `base_seq/merge_seqs`；`entry_count` 与后端 `len()` 同步；每键 seek 使用 `Kind(0xff)` 以覆盖 `MAX_SEQUENCE_NUM` 上 kind 大于 SET 的条目） 的结果继续向 immutables、L0…L6 折叠，直到某一层给出终结。MemTable 自己只负责“我这一层看到了什么”。

## 3 长什么样

```
put / delete / merge
        │  拼出内部键 user ++ trailer(seq, kind)，墓碑值强制为空
        ▼
MemTable.put(seq, kind, key, value)
        │
        ├─ backend == SkipList ──► skip: Option<SkipList>.put(enc, v)
        └─ backend == RbTree   ──► rb:   Option<RBTree>.put(enc, v)
        │
        ├─ track_seq(seq)：更新 min_seq / max_seq
        └─ entry_count += 1

get_chain(key, snapshot=99)：
  backend.get(key, cur_seq) ──► 命中 (seq, kind, value)
    SET   → base=value, has_base=true, terminated=true, 停
    MERGE → merges.push(value), cur_seq = seq - 1, 继续
    DEL / SINGLE_DEL / DELETE_SIZED → deleted=true, terminated=true, 停
    其他   → cur_seq = seq - 1, 继续
```

| 字段/方法 | Rust 签名/类型 | 含义 |
|---|---|---|
| `MemTable.log_num` | `pub u64` | 绑定的 WAL 编号，flush 后据此清理旧 WAL |
| `MemTable.min_seq` / `max_seq` | `pub SequenceNum`，初始 `MAX_SEQUENCE_NUM` / `0` | 本表见过的 seq 水位 |
| `MemTable.entry_count` | `pub usize` | 写入次数计数（含同编码替换；`count()` 以索引长度为准） |
| `MemTable.backend` | 私有 `MemtableBackend` | `SkipList` 或 `RbTree` |
| `MemTable.skip` / `rb` | `Option<SkipList>` / `Option<RBTree>` | 只有一个为 `Some`，按后端二选一 |
| `MemTable::new` | `pub fn new(log_num: u64, backend: MemtableBackend) -> Self` | 绑定日志号并选底座 |
| `MemTable::put` | `pub fn put(&mut self, seq, kind, key: &[u8], value: &[u8])` | 统一写入口；墓碑 kind 强制空值 |
| `MemTable::set/delete/merge` | `(&mut self, seq, key, value)` | 三种便捷写入 |
| `MemTable::apply_batch` | `pub fn apply_batch(&mut self, b: &Batch, base_seq) -> SequenceNum` | 逐点操作写入，返回下一个可用 seq |
| `MemTable::get_chain` | `pub fn get_chain(&self, key: &[u8], snapshot) -> Result<Option<Chain>>` | 单层版本链段 |
| `MemTable::get` | `pub fn get(&self, key: &[u8], snapshot) -> Result<Vec<u8>>` | `get_chain` + 默认 merger 的便捷包装 |
| `MemTable::is_shadowed` | `pub fn is_shadowed(&self, key: &[u8], snapshot) -> bool` | 可见链是否终结于墓碑 |
| `MemTable::count/approx_size/is_empty` | `-> usize / usize / bool` | 版本数（后端 len）/ 近似占用 / 是否为空 |
| `MemTable::iterator` | `pub fn iterator(&self) -> MemTableIterator<'_>` | 全版本（含墓碑）有序前向游标 |
| `MemTable::rb_tree` | `pub fn rb_tree(&self) -> Option<&RBTree>` | 诊断/测试访问底层红黑树 |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| `put` / `set` / `delete` / `merge` | O(log n)（跳表期望 / 红黑树最坏） | 编码内部键 + 后端插入；墓碑强制值空 |
| `get_chain` | O(链长 × log n) | 每找到一个版本后用 `seq - 1` 再查，最多循环 1,048,576 次防呆 |
| `get` | O(`get_chain` + 链长) | `assemble_default` 折叠配料 |
| `is_shadowed` | O(可见链长 × log n) | 委托后端扫描可见版本 |
| `iterator` / `apply_batch` | O(n) / O(batch × log n) | 游标借用 MemTable 本体 |

## 4 源码实现

`crates/furnacedb-kv/src/memtable.rs` 关键片段（节选签名与核心逻辑）：

```rust
pub struct MemTable {
    pub log_num: u64, pub min_seq: SequenceNum, pub max_seq: SequenceNum,
    pub entry_count: usize, backend: MemtableBackend,
    skip: Option<SkipList>, rb: Option<RBTree>,
}
impl MemTable {
    pub fn new(log_num: u64, backend: MemtableBackend) -> Self;
    pub fn put(&mut self, seq: SequenceNum, kind: Kind, key: &[u8], value: &[u8]);
    pub fn get_chain(&self, key: &[u8], snapshot: SequenceNum) -> Result<Option<Chain>>;
}
```

- **构造与后端分派**：`MemTable::new` 按 `MemtableBackend` 只初始化对应容器（另一个为 `None`）；`count()`/`approx_size()`/`get_hit()`/`is_shadowed()`/`iterator()` 逐个 `match self.backend` 分派。与 Zig 原版 `Store` union 相比，Rust 版用枚举 + 两个 `Option` 字段，避免 `unsafe` union；`MemtableBackend` 定义在 `crates/furnacedb-kv/src/backend.rs`，派生 `Default = SkipList`。
- **写入与墓碑**：`put` 在栈上分配 8 字节 trailer 数组拼出 `Vec<u8>` 编码键；对 `Kind::DEL | SINGLE_DEL | RANGE_DEL | DELETE_SIZED` 强制 `v = &[]`，其余 kind 存传入值。随后调后端 `put(&enc, v)`（内部会拥有拷贝），再 `track_seq` 更新 `min_seq/max_seq`，`entry_count += 1`。`set/delete/merge` 只是不同 kind 的薄封装；`delete` 传空值。
- **批量应用**：`apply_batch(&Batch, base_seq)` 遍历 `b.ops`，第 `i` 个点操作用 `base_seq + i` 调 `put`，返回 `s` 作为下一个空闲 seq。range-del/range-key 不在这里展开——`db/write.rs:apply_locked` 用 `b.point_len()` 算出 range 段起始 seq，再写入 `RangeDelStore`/`RangeKeyStore`。
- **`get_chain` 的循环与终止**：`cur_seq` 初始为 `snapshot`，`get_hit(key, cur_seq)` 返回该层可见的最新版本。遇到 `SET` 记录 `base`、`has_base = true`、`terminated = true` 并结束；`MERGE` 把值推入 `merges`（新→旧），若 `seq == 0` 结束否则 `cur_seq = seq - 1`；点墓碑设 `deleted/terminated` 并结束；其他 kind（含未知字节）收窄 `cur_seq` 后继续。循环上限 `1024 * 1024` 防止损坏数据造成死循环。收尾时若 `!terminated && merges.is_empty()` 返回 `Ok(None)`（本层无贡献），否则返回 `Ok(Some(chain))`——只有配料、未终结的链让调用方继续向更深层找。
- **`get` 与 `is_shadowed`**：`get` 调 `get_chain`，`None` 或 `deleted` 都返回 `Err(Error::NotFound)`；有 `base` 时传 `Some(base)`、否则传 `None`，交给 `crate::merger::assemble_default(base, &merges)`，折叠结果 `None` 也转成 `NotFound`。`is_shadowed` 直接委托后端，合并操作数不能复活被 DEL 盖帽的键。注意 `get` 只是单层便捷函数，生产跨层读取由 `db/read.rs:fold_level_chain_locked` 用配置的 `Merger` 自己折叠，不走这里。
- **迭代器与所有权**：`MemTableIterator<'a>` 同时持有 `skip: Option<SkipListIterator<'a>>` 与 `rb: Option<RBTreeIterator<'a>>`，`valid/next/key/value` 按哪个为 `Some` 分派；它只读借用 `&MemTable`，不复制数据，生命周期内不能修改 MemTable。`MemTable` 自身没有内部可变性，线程安全由外层 `DB { inner: Arc<Mutex<DbInner>> }` 的互斥锁提供；`Drop` 自动释放两个后端。`get_chain` 返回的 `Chain` 拥有自己的 `Vec<u8>`，离开 MemTable 借用也有效。
- **错误与不变式**：`put` 不返回 `Result`（内存索引不会出现可恢复 I/O 错误）；`get_chain` 当前实现总是返回 `Ok(...)`（`get_hit` 是 `Option`，坏内部键被后端保守当作未命中），签名使用 `Result<Option<Chain>>` 是为了与 `TableReader::get_chain` 及上层 `db.rs` 的 `?` 传播保持统一；`Ok(None)` 表示“本层没有可见版本”，不是错误。`min_seq` 初值 `MAX_SEQUENCE_NUM` 是哨兵，只有写入后才会更新；`max_seq=0` 对空表无意义。历史对照：Zig 原版 `MemTable.init` 带显式 allocator、`getChain` 返回借用 `Chain`；Rust 版去掉分配器参数，依靠所有权与 `Drop`，并把 `Chain` 变成 owned。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：Zig 首提交同时立起 `memtable.zig` 与 `skiplist.zig`，`getChain` 雏形、`set/delete/merge` 与单测一次到位，确定“写只存配料、读时折叠”的方向。
- **`e4c6e03`**：DeleteSized kind 接入 MemTable 的墓碑空值分支与读链，主改动在 iterator/batch。
- **`7a4bcbe`**：Zig 风格 pass，补全 pub 文档、把 kind 分支显式穷举。
- **`014ab8d`**：合并语义从五处内联实现收归 `Merger` 可插拔接口（Zig 版 `src/kv/merger.zig` + `Options.merger_name`），`MemTable.get` 改为走配置/默认可插拔折叠；确立 compaction 从不折叠、只有读时装配的铁律。
- **`1626c68`**：加入红黑树后端与双后端一致性单测，`MemTable` 用 `Store` 联合体按后端分派、`init` 增加显式 backend 参数；默认仍是跳表。
- **Rust 移植 `fbaf754`**：落地 `memtable.rs` 与 `backend.rs`，`MemtableBackend::{SkipList, RbTree}` 替代 union；`Chain` 增加 `has_base` 并改为 owned；`get_chain` 返回 `Result<Option<Chain>>`；`get` 改用 `merger::assemble_default`；统一 `MemTableIterator` 同时包装两种后端游标；`apply_batch` 保留按 `base_seq + i` 分配 seq 的语义。
- **`c2c5a15`**：PR #1 的 Rust 懒迭代器对拍测试在 DB 级构造内存表快照源（`add_memtable_snapshot` 克隆条目），验证 flush/compact 后 MemTable 与 SST 混合视图的前后向定位与克隆；合并 `80484c8` 收口。

## 6 动手玩

实验 1——盖帽、时光机与双后端：

```sh
cargo test -p furnacedb-kv --lib memtable::tests::memtable_semantics
cargo test -p furnacedb-kv --lib memtable::tests::memtable_backends_iterate_in_order
cargo test -p furnacedb-kv --lib memtable::tests::memtable_apply_batch
```

第一条覆盖：`set(1,"a","1")`、`set(2,"b","2")`、`delete(3,"a")` 后 `get(a,99)` 为 `NotFound` 而 `get(a,2)` 为 `"1"`；`set(1,"k","base")+merge(2,"k","m1")+merge(3,"k","m2")` 读出 `"base,m1,m2"`；`delete` 后再 `merge` 仍被盖帽。

实验 2——换底座不改行为：

```sh
cargo test -p furnacedb-kv --lib db::tests::db_rbtree_memtable_backend
cargo test -p furnacedb-kv --lib db::tests::db_custom_merger_semicolon
```

```rust
use furnacedb_kv::{Error, Kind, MemTable, MemtableBackend};
let mut m = MemTable::new(1, MemtableBackend::RbTree);
m.set(1, b"k", b"base");
m.merge(2, b"k", b"m1");
assert_eq!(m.get(b"k", 99).unwrap(), b"base,m1");
m.delete(3, b"k");
assert_eq!(m.get(b"k", 99), Err(Error::NotFound));
assert_eq!(m.get(b"k", 2).unwrap(), b"base,m1"); // 时光机仍看得到旧版本
assert!(m.is_shadowed(b"k", 99));
```

实验 3——黑板写满触发 flush：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-mem
./target/release/furnacedb bench /tmp/ds-mem 5000
./target/release/furnacedb check /tmp/ds-mem   # 看 keys / sst_files / flushes / compactions
```

想手调阈值，可在 Rust 测试里用 `Options { memtable_size_bytes: 4096, ..Options::for_tests() }` 打开 `DB`，写几百个小键后观察 `db.get_metrics().flushes` 与 `db.sstables().unwrap().len()` 增长；再换 `memtable_backend: MemtableBackend::RbTree` 跑同一负载，flush 边界与可见结果应保持一致。

## 7 自测 3 问

1. `get_chain` 遇到 `SET`、`DEL`、`MERGE` 分别怎么处理？
   <details><summary>答案</summary>`SET` 把值放入 `base`、置 `has_base=true` 与 `terminated=true` 后立即结束；点墓碑 `DEL/SINGLE_DEL/DELETE_SIZED` 置 `deleted=true/terminated=true` 并结束；`MERGE` 把值按新→旧压入 `merges`，若 `seq>0` 则令 `cur_seq = seq-1` 继续向旧版本找。</details>

2. 如果整条可见链只有 `MERGE`、没有任何 `SET`/`DEL`，`get_chain` 返回什么？调用方要做什么？
   <details><summary>答案</summary>返回 `Ok(Some(chain))` 且 `terminated=false`、`deleted=false`、`has_base=false`、`merges` 非空。调用方（如 `db/read.rs:fold_level_chain_locked`）必须把这一层的配料累积起来，继续向更旧的 immutable 或 SST 层找，直到某层给出 SET/DEL 或所有层找完，最后用配置的 `Merger::assemble` 折叠；若完全没有可见版本则返回 `Ok(None)`。</details>

3. `count()`、`entry_count` 和 `approx_size()` 有什么区别？为什么两个后端的 `approx_size` 不能直接比？
   <details><summary>答案</summary>`count()` 读取底层索引的 `len`（版本节点数）；`entry_count` 是 `MemTable::put` 调用次数，遇到完全相同编码键替换时两者会分叉（正常写入 seq 唯一，不会触发替换）。`approx_size()` 是 `key + value + 节点结构体大小` 的估算，用于 flush 轮转判满，不是分配器真实字节数；跳表节点带 `[Option<usize>; 12]` 而红黑树节点带父/子/颜色，`SKIP_NODE_OVERHEAD` 与 `RB_NODE_OVERHEAD` 不同，只保证同量级，不能跨后端直接断言相等。</details>

## 8 误区与扩展

- **误区 1：“`delete` 立刻把数据从内存里抹掉”** → 纠正：它只是插入一条 `DEL` kind 的空值内部键；旧版本还在，只是被墓碑遮蔽，物理清除要等 compaction 掉不再被快照需要的数据。
- **误区 2：“`MemTable::get` 就是生产读路径”** → 纠正：`MemTable::get` 是单层便捷包装，固定用默认 merger；生产跨层读取由 `db/read.rs:get_at_locked` → `fold_level_chain_locked` 拿着 `get_chain` 的结果逐层累积，并用 `Options::merger_name` 解析出的 `Merger` 折叠，换用分号 merger 时结果会不同。
- **误区 3：“`Chain` 的借用切片不能活过 MemTable”** → 纠正：Rust 版 `Chain` 拥有 `Vec<u8>` 数据，可以独立于 MemTable 存在；但 `MemTableIterator` 仍然借用 `&MemTable`，别在迭代期间尝试可变借用（编译器会拦住你）。
- **误区 4：“换红黑树后端要迁移磁盘格式”** → 纠正：后端只是内存索引；flush 读的是 `MemTableIterator` 按内部键顺序吐出的条目，写出的 SSTable 与后端无关，重启后按 `Options::memtable_backend` 重建即可。
- **下一步**：读 [跳表](skiplist.md) 与 [红黑树](rbtree.md) 对比底座 → [内部键](internal-key.md) 理解排序与 `Chain` → [合并迭代器](merging-iterator.md) 看读时折叠；扩展阅读 `../docs/02-跳表与内存表-小黑板.md`、`../docs/pluggable-merger.md`、`../.commit/014ab8d-pluggable-merger.md`、`../.commit/1626c68-rbtree-memtable-backend.md`。
