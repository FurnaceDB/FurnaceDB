# 多层点单架：跳表的确定性塔高与竞技场布局

> 一句话：`crates/furnacedb-kv/src/skiplist.rs` 用竞技场 `Vec<SkipNode>` 实现确定性跳表 `SkipList`（`SKIP_LIST_MAX_HEIGHT = 12`），按编码内部键全序存放 MemTable 的版本，是 `MemtableBackend::SkipList` 的默认底座；可选红黑树见 `rbtree.rs`。（符号以源码为准）

## 1 生活比喻

早餐店早上八点，二十张点单全别在一根铁丝上：`豆浆-8:01`、`油条-8:02`、`豆浆-8:05`……老板要找“豆浆最新的一单”，沿铁丝一张张翻太慢。于是店里搭起多层高架铁丝：最底层串起**全部**点单，每往上一层只留下“个子高”的抽样单，像高速公路的匝道。找单时先在最高层大步跨——名字比“豆浆”小？整段跳过；落到豆腐脑再降到下一层——最终在底层精确定位到目标。

新单子挂上来前先掷骰子决定塔高：本仓库不用系统随机数，而是固定种子的确定性 xorshift64*；每层以 1/4 概率继续向上（`(r & 3) != 0` 即停）。塔顶最高 12 层。高塔只占少数，却让平均查找步数降到期望 O(log n)；矮塔老实待在底层，保持链表顺序。关键点：**上层只是抽样索引，底层 L0 才是全集**——顶层丢了只会变慢，不会丢单。

## 2 为什么需要它

MemTable 需要一个“内存中按内部键严格有序、插入和定位快、能沿底层向右做范围扫描、支持多版本”的容器：

- 数组插入要 O(n) 搬家，还很难原地维护多版本；
- 哈希表点查虽快，却丢了有序性，flush 成 SSTable 和 k 路归并都无从谈起；
- 普通链表插入 O(1) 但查找 O(n)，范围扫描有顺序却没定位速度；
- 跳表实现短、无旋转、期望 O(log n)，天然支持插入新版本和保持有序迭代。

从 `68f5aed` 起跳表就是内存层唯一后端；`1626c68` 加入可选红黑树后端后，`Options::memtable_backend` 默认仍选 `MemtableBackend::SkipList`。跳表的核心职责没有变：把最新写入按内部序暂存在内存黑板里，等 flush 时顺序吐给 `TableBuilder`。

## 3 长什么样

```
SKIP_LIST_MAX_HEIGHT = 12，head 是 nodes[0] 哨兵
L3: head ─────────────────────────→ [foo@10] ─────────→ None
L2: head ─────────→ [bar@100] ────→ [foo@10] ─────────→ None
L1: head ─────────→ [bar@100] ────→ [foo@10] ─────────→ None
L0: head → [a@3] → [bar@100] → [foo@10] → [foo@9] → None
                                              ▲
找 "foo"@MAX：顶层向右跨到 foo 区，再下钻到底层第一个可见版本
```

每个节点不存裸指针，而是存 `Option<usize>` 索引指向 `nodes` 数组；哨兵 `nodes[0]` 的 key/value 为空，`height` 至少为 1：

```
nodes: Vec<SkipNode>                // 竞技场，索引稳定
  [0] head  next[level] = Option<usize>
  [1] SkipNode { key: Vec<u8>, value: Vec<u8>, next: [Option<usize>; 12] }
  [2] ...
```

| 符号/字段 | 类型/值 | 含义 |
|---|---|---|
| `SKIP_LIST_MAX_HEIGHT` | `usize = 12` | 塔高上限；每层晋升概率 1/4 |
| `SkipNode.key` / `.value` | `Vec<u8>` / `Vec<u8>` | owned 编码内部键 / 值（墓碑存空） |
| `SkipNode.next` | `[Option<usize>; 12]` | 每层后继在 `nodes` 中的下标 |
| `SkipList.nodes` | `Vec<SkipNode>` | 竞技场；下标 0 为 head 哨兵 |
| `SkipList.height` | `usize` | 当前已启用的最高层 |
| `SkipList.len` | `pub usize` | 存储的版本节点数（同编码键替换不加） |
| `SkipList.prng` | `u64` | xorshift64* 状态，固定种子 `0x9e37_79b9_7f4a_7c15` |
| `SkipList.approx_size` | `pub usize` | `key + value + SKIP_NODE_OVERHEAD` 的近似内存账 |
| `SkipListIterator<'a>` | `{ list: &'a SkipList, cur: Option<usize> }` | 前向游标，`seek/valid/next/key/value` |

复杂度：

| 操作 | 期望/最坏 | 说明 |
|---|---|---|
| `put(enc_key, value)` | 期望 O(log n) | 先 `find_greater_or_equal_with_prev`，再掷高挂链；同编码键替换 O(log n) |
| `get(user_key, snapshot)` | 期望 O(log n + 跳过版本数) | 用 `encode_user_seek` 定位第一个 `>=` 目标，沿 L0 找首个 `seq <= snapshot` |
| `is_shadowed` | 期望 O(log n + 链长) | 沿 L0 找可见首个终结：MERGE 继续、DEL 类返回 true、SET 返回 false |
| `iterator()` 全扫 | O(n) | 沿底层 `next[0]` 推进 |
| 空间 | O(n) | 每节点固定 12 格下标数组（`SKIP_NODE_OVERHEAD`） |

## 4 源码实现

核心签名（`crates/furnacedb-kv/src/skiplist.rs`）：

```rust
pub struct SkipList { nodes: Vec<SkipNode>, height: usize, pub len: usize,
                      prng: u64, pub approx_size: usize }
impl SkipList {
    pub fn new() -> Self;
    pub fn put(&mut self, enc_key: &[u8], value: &[u8]);
    pub fn get(&self, user_key: &[u8], snapshot: SequenceNum) -> Option<VersionHit>;
    pub fn is_shadowed(&self, user_key: &[u8], snapshot: SequenceNum) -> bool;
    pub fn iterator(&self) -> SkipListIterator<'_>;
}
```

- **竞技场与所有权**：Rust 版不用 `*Node` 裸指针和手动 `deinit`，所有节点按插入顺序推进 `Vec<SkipNode>`，用 `Option<usize>` 下标互相链接；`Drop` 自动释放。`SkipNode` 的 key/value 都是 owned `Vec<u8>`，`put` 拷贝输入。`SKIP_NODE_OVERHEAD = std::mem::size_of::<SkipNode>()` 被计入 `approx_size`，对应 Zig 的 `@sizeOf(Node)` 口径，使 flush 轮转看到接近真实的内存占用。
- **定位**：私有 `find_greater_or_equal_with_prev(key, prev_out)` 从当前最高层向下逐层向右跳，遇到 `compare_encoded(node.key, key).is_ge()` 就停，顺手把每层前驱写进 `prev_out`；`find_greater_or_equal` 只取结果下标。`put` 拿到候选后先做**原始字节相等**判断：若 `nodes[ci].key.as_slice() == enc_key`，只替换 value 并调整 `approx_size`（先减旧值长度、加新值长度），`len` 不变；否则调用 `rand_height()` 生成塔高，若超过 `height` 把新增层的 `prev` 槽补成 head 下标 0，再依次改写 `node.next[i]` 和前驱的 `next[i]`，最后 `len += 1`、`approx_size += key.len() + value.len() + SKIP_NODE_OVERHEAD`。
- **确定性塔高**：`rand_height` 每次循环执行 xorshift 三次异或（`>>12`、`<<25`、`>>27`）并乘常数 `2685821657736338717` 取高 32 位；`(r & 3) != 0` 即停，否则 `h += 1`，封顶 `SKIP_LIST_MAX_HEIGHT`。种子固定，测试完全可重现，没有外部随机源。
- **点查与遮蔽**：`encode_user_seek(user_key)` 拼出 `user_key ++ trailer(MAX_SEQUENCE_NUM, Kind::SET)`，借内部键全序直接定位到该用户键的第一个版本（seq 最大值附近）。`get` 从这里沿 L0 走：解码失败直接返回 `None`（`ok()?`），user 不同就停，`seq <= snapshot` 的第一个节点打包成 owned `VersionHit`（克隆 `enc_key` 与 `value`）返回。`is_shadowed` 同样扫可见版本：`SET` 返回 false，`MERGE` 继续，`DEL | SINGLE_DEL | DELETE_SIZED` 返回 true，其余继续；底层解码失败也安全返回 false。
- **游标与借用**：`SkipListIterator<'a>` 持有 `&'a SkipList` 和当前下标，`seek_to_first/seek/valid/next/key/value` 全是对底层节点的只读借用。因为 Rust 借用检查，迭代期间不能 `&mut SkipList`；`MemTable::iterator` 返回统一游标后也一样。
- **不变式与错误边界**：`height >= 1`；每个节点的 `next[i]` 只可能指向更高（下标更大）的节点；`len` 等于非哨兵节点数；`nodes[0].next[0]` 是底层首节点。`put` 不返回 `Result`（内存操作不会失败到可恢复错误；OOM 由 Rust 运行时中止）；查找遇到坏编码键只做保守返回，不会 panic。与 Zig 版相比，`get` 从返回借用的匿名命中结构改为拥有数据的 `VersionHit`，调用方不再受迭代器生命周期约束。

## 5 在本仓库的演进

- **原始设计 `68f5aed`**：`src/kv/skiplist.zig` 与 `memtable.zig` 一起出生，定下 `max_height = 12`、xorshift 固定种子、`put/findGreaterOrEqual/randHeight` 与 `user asc, seq desc` 排序。
- **`e4c6e03`**：DeleteSized/迭代器/批量读接线时跳表仅做两行级配合，核心不动。
- **`7a4bcbe`**：Zig 0.16 风格 pass，补公开文档与显式 kind 分支，语义不变。
- **`1626c68`**：引入红黑树备选后端，`MemTable` 改为按 `MemtableBackend` 分派（Zig 侧是 `Store` union），跳表仍是默认；后续的按需读、缓存与压缩优化（`870ba01`、`c64527f` 等）都长在上层，跳表底座保持稳定。
- **Rust 移植 `fbaf754`**：落地 `crates/furnacedb-kv/src/skiplist.rs`，把指针链表改写为 `Vec<SkipNode>` 索引竞技场，新增 `SKIP_NODE_OVERHEAD` 与 `approx_size` 记账测试，`SkipListIterator` 借用底层表；`backend.rs` 把后端选择抽成 `MemtableBackend { SkipList, RbTree }`（默认 `SkipList`）。
- **`c2c5a15`**：PR #1 的懒迭代器对拍测试覆盖多阶段 flush/compact 后的内存表快照源，间接验证跳表有序输出与 `MemTable` 快照拷贝一致。

## 6 动手玩

实验 1——跳表单测（含替换与 `approx_size`）：

```sh
cargo test -p furnacedb-kv --lib skiplist::tests::skiplist_put_get_order_and_overhead
```

读测试里的 `put(foo@1, foo@2, bar@1)`、`get(foo, MAX)` 得 `v2`、`get(foo, 1)` 得 `v1`；再 `put` 一个更长的同编码键值，`len` 不变而 `approx_size` 变大。

实验 2——双后端行为一致：

```sh
cargo test -p furnacedb-kv --lib memtable::tests::memtable_backends_iterate_in_order
cargo test -p furnacedb-kv --lib memtable::tests::memtable_approx_size_includes_node_overhead
```

第一条用同一个脚本分别跑 `SkipList` 与 `RbTree`，断言 `count()` 与内部键升序迭代一致；第二条验证 `approx_size` 恰好含各自节点结构体开销。

实验 3——CLI 看有序扫描与换底座：

```sh
cargo build --release --workspace
rm -rf /tmp/ds-skiplist
./target/release/furnacedb put /tmp/ds-skiplist b 2
./target/release/furnacedb put /tmp/ds-skiplist a 1
./target/release/furnacedb put /tmp/ds-skiplist c 3
./target/release/furnacedb scan /tmp/ds-skiplist
# 输出 a\t1、b\t2、c\t3：有序性来自跳表底层 L0
```

小 Rust 实验（不依赖 DB，直接玩 `SkipList`）：

```rust
use furnacedb_kv::{encode_key, Kind, SkipList, MAX_SEQUENCE_NUM};
let mut s = SkipList::new();
s.put(&encode_key(b"foo", 1, Kind::SET), b"v1");
s.put(&encode_key(b"foo", 2, Kind::SET), b"v2");
assert_eq!(s.get(b"foo", MAX_SEQUENCE_NUM).unwrap().value, b"v2");
assert_eq!(s.get(b"foo", 1).unwrap().value, b"v1");
let mut it = s.iterator();
it.seek_to_first();
let mut n = 0;
while it.valid() { n += 1; it.next(); }
assert_eq!(n, 2);
```

思考：固定种子让每次运行的塔形完全一样；如果换成系统随机数，哪类测试可能变得偶发？把 `SKIP_LIST_MAX_HEIGHT` 临时改成 4 对 100 个键的查找步数有什么影响？

## 7 自测 3 问

1. 跳表层与层之间是什么关系？高层指针损坏会丢数据吗？
   <details><summary>答案</summary>上层是下层的子集抽样，底层 L0 串起全部节点。高层只是加速通道，丢了或漏了某个节点最多让查找退化为多走几步，不会丢底层数据；`find_*` 最终总落在 L0 校验真实后继。</details>

2. `len` 是用户键数量吗？同编码键重复 `put` 会怎样？
   <details><summary>答案</summary>不是，`len` 是内部键版本节点数（含旧版本与墓碑）。`put` 若发现完全相同编码的节点，只替换 `value` 并调整 `approx_size`，`len` 不增加；不同 seq 或不同 kind 会生成不同内部键，挂新节点并 `len += 1`。</details>

3. 为什么不用系统随机数而用固定种子的 xorshift？`max_height = 12` 会不会太小？
   <details><summary>答案</summary>固定种子让单测与种子矩阵完全可复现，不会 flaky；xorshift64* 无外部依赖、无全局状态。每层晋升概率 1/4，12 层对内存表规模已足够（期望顶层节点数约 n/4^11），同时把每节点 `next` 数组固定为 12 格，避免高塔无界膨胀内存。</details>

## 8 误区与扩展

- **误区 1：“跳表查找是 O(1)”** → 纠正：是期望 O(log n)，最坏由 `SKIP_LIST_MAX_HEIGHT = 12` 封顶；点查还要沿同 user 版本链检查 `seq <= snapshot`，成本与链长有关。
- **误区 2：“塔越高越好”** → 纠正：每加一层都增加 `next[12]` 之外的固定开销和更新工作；1/4 的概率与 12 层上限是 LevelDB 系实现久经使用的折中。
- **误区 3：“跳表存的是用户键”** → 纠正：存的是 `user ++ trailer` 的编码内部键，同一用户键的多个版本是底层相邻节点，按 seq 降序排列。
- **误区 4：“跳表支持删除节点释放内存”** → 纠正：当前 `SkipList` 没有 `remove`/`delete` 接口；MemTable 从不物理删除，删除写墓碑，旧版本等 flush + compaction 回收。
- **下一步**：读 [红黑树](rbtree.md) 对比严格平衡备选 → [内存表](memtable.md) 看 `MemTable` 如何按后端分派 → [内部键](internal-key.md) 复习排序；扩展阅读 `../docs/02-跳表与内存表-小黑板.md`、`../.commit/68f5aed-lsm-foundation.md`、`../.commit/1626c68-rbtree-memtable-backend.md`。
