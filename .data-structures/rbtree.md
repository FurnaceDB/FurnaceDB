# 严格调平的书架：红黑树如何做 MemTable 的最坏 O(log n) 备选

> 一句话：`crates/furnacedb-kv/src/rbtree.rs` 的 `RBTree` 是 `MemTable` 的可选有序后端（`MemtableBackend::RbTree`），用竞技场 `Vec<RbNode>` + 下标实现 CLRS 式插入修复，保证最坏 O(log n)，并提供 `check_invariants() -> Result<()>` 在线体检；默认后端仍是跳表。（符号以源码为准）

## 1 生活比喻

图书馆把新书插进书架，规矩是“左边比中间小、右边比中间大”。可如果每天来的书越来越大，所有书都堆到右边，书架会退化成一条长队（普通二叉搜索树最坏 O(n)）。红黑树给每本书夹一枚红或黑的袖标，并立下五条馆规：红书不能挨着红书、从任何一个位置走到叶子，路过的黑袖标数量必须相同；根节点必须戴黑袖标；空叶子也算黑；每本书非红即黑。谁坏了规矩，管理员就做一两次“整架挪位”（旋转）再换几枚袖标。

插入时多花几步整理，换来的是**任何查找最多走两倍于最短路径的步数**——书架永远不会变成长队。MemTable 的黑板默认用跳表（给链表修高速公路），红黑树是另一副骨架：换了骨架，“新盖旧、按内部键排序、墓碑遮蔽、merge 链语义”这些馆规一字不改。因为 MemTable 只增不删（旧版本靠 flush + compaction 清理），这棵树只需要插入与替换值，不需要实现红黑树的删除分支——这也是它比教科书版本短得多的原因。

## 2 为什么需要它

跳表的 O(log n) 是**期望值**：塔高由固定种子 xorshift 掷出，理论上存在退化到最坏情况的概率（虽然极低），且每个节点都背着 `next[12]` 下标数组与一份 PRNG 状态。红黑树把这两笔账清掉：

- **最坏 O(log n) 保证**：树高 ≤ 2·log₂(n+1)，完全由红黑性质和黑高决定，与输入顺序无关；
- **每节点 3 个链接**（left/right/parent）加 1 个颜色位，没有 12 格塔数组；
- **完全确定性**：没有随机状态，同样输入序列得到同一棵树形，调试可复现到节点级；
- **行为与跳表逐项一致**：同一套 `put/get/is_shadowed/iterator` 契约，由 `MemTable` 统一分派。

代价也如实摆出：旋转 + 变色代码比跳表长；范围扫描靠 `successor` 中序遍历，没有跳表底层链那么直白。所以本仓库默认 `SkipList`，用 `Options::memtable_backend` 把选择权交给使用者与实验者。原始设计见 `1626c68`（Zig 版新增红黑树后端并接入 `MemTable`；历史细节见第 5 节）。

## 3 长什么样

```
            [b] M
           /     \
       [r] G      [r] T
       /   \         \
    [b] C  [b] P     [b] X        [b]=Black  [r]=Red

CLRS 五条性质（`RBTree::check_invariants` 逐条核对）：
1. 每个节点非红即黑（RbColor::{Red, Black}）
2. 根节点必须为 Black，父指针为 None
3. 空叶子（None）视为 Black，黑高为 1 的基线
4. 红节点的左右孩子都必须为 Black（无红红相邻）
5. 任一节点到其所有后代叶子的路径黑节点数相同（黑高一致）
⇒ 最长路径 ≤ 2 × 最短路径 ⇒ 树高 ≤ 2·log₂(n+1)
```

底层用竞技场存节点，`Option<usize>` 是“可能为空的孩子/父链接”：

```
nodes: Vec<RbNode>                  // 只 push，不在中间搬移
  RbNode { key: Vec<u8>, value: Vec<u8>, color: RbColor,
           left: Option<usize>, right: Option<usize>, parent: Option<usize> }
root: Option<usize>                 // 根部下标
len: usize                          // 版本节点数
approx_size: usize                  // key+value+RB_NODE_OVERHEAD 累加
```

| 字段/类型 | 定义 | 含义 |
|---|---|---|
| `RbColor` | `pub enum RbColor { Red, Black }` | 节点颜色 |
| `RbNode` | `{ key, value: Vec<u8>, color, left/right/parent: Option<usize> }` | 私有节点；key/value owned |
| `RBTree.nodes` | `Vec<RbNode>` | 竞技场；节点下标稳定 |
| `RBTree.root` | `Option<usize>` | 根节点下标，空树为 `None` |
| `RBTree.len` | `pub usize` | 版本节点数（同编码键替换不增加） |
| `RBTree.approx_size` | `pub usize` | key + value + `RB_NODE_OVERHEAD`（`size_of::<RbNode>()`） |
| `RB_NODE_OVERHEAD` | `pub(crate) const usize` | 与跳表 `SKIP_NODE_OVERHEAD` 口径对应 |
| `RBTreeIterator<'a>` | `{ tree: &'a RBTree, cur: Option<usize> }` | 中序前向游标，`seek/valid/next/key/value` |

复杂度：

| 操作 | 最坏复杂度 | 说明 |
|---|---|---|
| `put(enc_key, value)` | O(log n) | BST 下降定位 + 最多 2 次旋转 + O(log n) 变色；等编码键直接替换值 |
| `get(user_key, snapshot)` | 最坏 O((1 + 链长)·log n)，均摊 O(log n + 链长) | `find_greater_or_equal_idx` 后沿 `successor` 扫描可见版本（`successor` 单次最坏 O(log n)，遍历全树均摊 O(1)） |
| `is_shadowed` | 最坏 O((1 + 可见链长)·log n)，均摊 O(log n + 可见链长) | 沿 `successor` 找第一个可见终结 |
| `find_greater_or_equal` | O(log n) | 返回最小 `>= enc_key` 的键切片 |
| `iterator()` 全扫 | O(n) | 从最左节点起反复 `successor`，中序即内部键全序 |
| `check_invariants()` | O(n) | 一次中序校验 BST 序、黑高、父指针、`len`/`approx_size` |
| 空间 | O(n) | 每节点 3 个下标 + 颜色 + 两个 `Vec` |

## 4 源码实现

`crates/furnacedb-kv/src/rbtree.rs` 关键接口：

```rust
pub struct RBTree { nodes: Vec<RbNode>, root: Option<usize>,
                    pub len: usize, pub approx_size: usize }
impl RBTree {
    pub fn new() -> Self;
    pub fn put(&mut self, enc_key: &[u8], value: &[u8]);
    pub fn get(&self, user_key: &[u8], snapshot: SequenceNum) -> Option<VersionHit>;
    pub fn is_shadowed(&self, user_key: &[u8], snapshot: SequenceNum) -> bool;
    pub fn find_greater_or_equal(&self, enc_key: &[u8]) -> Option<&[u8]>;
    pub fn iterator(&self) -> RBTreeIterator<'_>;
    pub fn check_invariants(&self) -> Result<()>;
}
```

- **插入与修复**：`put` 从 `root` 沿 `compare_encoded(enc_key, node.key)` 下降到 `None`，途中记下 `parent`；若遇到 `Ordering::Equal` 直接替换 value 并只调整 `approx_size`（先减旧值长度再加新值长度），`len` 不变。新节点初始颜色固定为 `Red`、挂到父节点左/右或成为根，然后进入 `insert_fixup`。修复循环与 CLRS 一致：父为红时看叔叔节点——叔叔红则“父与叔染黑、祖父染红”并把问题上推到祖父（零旋转）；叔叔黑则根据当前节点是“内侧/外侧”先做一次三角旋转（`rotate_left`/`rotate_right`），再给父/祖父换色并做一次直线旋转，随后结束。循环退出后无条件把根染黑。全程最多 2 次旋转，变色 O(log n) 次。
- **旋转的防御式实现**：`rotate_left(x)` 先 `let Some(y) = self.nodes[x].right else { return; }`，`rotate_right` 对称；更新 `y` 的父指针、`x` 的父指针、祖父指向（或 `root`），再把 `x` 挪到 `y` 的另一侧。所有链接都是 `Option<usize>`，越界防御靠调用点不变式保证，不会出现裸指针或 `unsafe`。
- **查找与版本语义**：`find_greater_or_equal_idx` 用标准 BST 下界搜索（候选向左、否则向右）返回下标；`get` 用 `encode_user_seek(user_key)`（`user ++ trailer(MAX_SEQUENCE_NUM, Kind::SET)`）找到起点，再用 `successor` 逐个查看同 user 版本：跳过 `seq > snapshot`，返回首个可见版本的 owned `VersionHit`（克隆 key/value）。`is_shadowed` 与跳表逐行同语义：`SET` 返回 false、`MERGE` 跳过继续、`DEL | SINGLE_DEL | DELETE_SIZED` 返回 true、其他继续，未命中返回 false。`successor` 先看右子树的最小节点（`minimum_from`），没有则沿 `parent` 上溯到第一个“从左孩子上来”的祖先。
- **迭代器**：`RBTreeIterator<'a>` 持有 `&'a RBTree` 与 `cur`，构造时 `minimum_from(self.root)` 定位最左节点；`seek(enc_key)` 调 `find_greater_or_equal_idx`，`next` 调 `successor`，`key/value` 返回节点字段借用，无效时返回空切片。与 `SkipListIterator` 一样只读借用，生命周期内不可变借用 `RBTree`。
- **不变式体检**：`check_invariants(&self) -> Result<()>` 在空树时要求 `len == 0 && approx_size == 0`；否则检查根为黑且无父节点，再 `check_node` 递归校验：每个节点的 `parent` 指回预期父节点、红节点的左右孩子不能红、中序遍历严格满足 `compare_encoded` 递增、左右黑高相等、节点数等于 `len`、累计字节等于 `approx_size`。任何违反返回 `Err(Error::RbInvariant)`。该函数只在测试/诊断调用（`rbtree_fuzz_small_invariants_and_order` 每 32 次写入体检一次），生产写路径不做全树扫描。与 Zig 版的 `checkInvariants` 等价，但 Rust 版返回 `Result` 而不是断言 panic。
- **错误与所有权**：`put` 无 `Result`（内存结构不会出现可恢复 I/O 错误）；`get/is_shadowed` 遇坏内部键做保守返回（`ok()?`/`false`），不 panic；`find_greater_or_equal` 返回借用切片，`get` 返回 owned `VersionHit`；没有删除接口。节点 key/value 均为 `Vec<u8>`，`Drop` 自动释放整棵竞技场；`RBTree` 派生 `Clone` 会深拷贝节点数组。历史对照：Zig 原版用 `?*Node` 指针与显式 allocator，`deinit` 递归释放整棵子树；Rust 版用下标竞技场，避免递归 Drop 与裸指针。

## 5 在本仓库的演进

- **`68f5aed`**（原始设计）：内存层只有跳表，`MemTable` 直接内嵌跳表结构，尚未考虑备选后端。
- **`1626c68`**（红黑树入伙）：Zig 版新增 `src/kv/rbtree.zig`（约 572 行，CLRS 插入 + `checkInvariants` + 随机写入差分模型测试），`MemTable` 改为 `store: Store` union 按 `MemtableBackend` 分派，`init` 增加显式 backend 参数；默认仍 `.skiplist`，配套“双后端逐项一致”单测与 DB 端到端 rbtree 用例。
- **`fa4a1e5` / `9d6c86c`**：文档与设计手记同步，记录双后端取舍与 `approx_size` 口径差异。
- **Rust 移植 `fbaf754`**：新增 `crates/furnacedb-kv/src/rbtree.rs`，把指针树改写为竞技场 `Vec<RbNode>` + `Option<usize>`；`RB_NODE_OVERHEAD` 显式计入 `approx_size`；`check_invariants` 返回 `Result<(), Error::RbInvariant>`；`backend.rs` 定义 `MemtableBackend::{SkipList, RbTree}` 并由 `Options::memtable_backend` 选择（默认 `SkipList`）；`memtable.rs` 用两个 `Option` 容器分派并共享 `VersionHit`。
- **后续**：`c2c5a15` 的懒迭代器对拍测试与 `80484c8` 合并 PR #1 未改变树核心；`furnacedb-kv` 的 `db_rbtree_memtable_backend`、`memtable_backends_iterate_in_order`、`rbtree_fuzz_small_invariants_and_order` 共同守住双后端一致性。

## 6 动手玩

实验 1——红黑树体检与排序：

```sh
cargo test -p furnacedb-kv --lib rbtree::tests::rbtree_fuzz_small_invariants_and_order
cargo test -p furnacedb-kv --lib rbtree::tests::rbtree_get_snapshot_and_shadowed
```

第一条用 500 次带 seq 的写入对照 `HashMap` 模型，每 32 次调 `check_invariants()`，最后按内部序全扫比对；第二条验证 `foo@1/foo@2` 的快照读以及 `set+delete+merge` 仍被 `is_shadowed` 判为遮蔽。

实验 2——双后端一致性：

```sh
cargo test -p furnacedb-kv --lib memtable::tests::memtable_backends_iterate_in_order
cargo test -p furnacedb-kv --lib memtable::tests::memtable_approx_size_includes_node_overhead
cargo test -p furnacedb-kv --lib db::tests::db_rbtree_memtable_backend
```

第三条通过 `Options { memtable_backend: MemtableBackend::RbTree, ..Options::for_tests() }` 打开 DB，验证写/删/flush/compact/迭代与默认跳表一致。

实验 3——换种子复现；CLI 暂无后端开关：

```sh
FURNACE_SEED=3 cargo test -p furnacedb-kv --lib rbtree
cargo build --release --workspace
# CLI 固定用 Options::default()（SkipList）；要试红黑树请在 Rust 测试/程序里改 opts.memtable_backend
```

小 Rust 实验：

```rust
use furnacedb_kv::{encode_key, Kind, RBTree};
let mut tr = RBTree::new();
for i in 0..100u64 {
    tr.put(&encode_key(format!("k{i:03}").as_bytes(), i + 1, Kind::SET), b"v");
}
tr.check_invariants().unwrap();
let probe = encode_key(b"k050", u64::MAX, Kind::SET);
assert!(tr.find_greater_or_equal(&probe).is_some());
```

思考：如果把新节点初始颜色从 `Red` 改成 `Black`，哪条不变量最先被破坏？`is_red(None)` 为什么返回 false？

## 7 自测 3 问

1. 红黑树凭什么保证**最坏** O(log n)？
   <details><summary>答案</summary>性质 4（无红红相邻）与性质 5（所有根到叶路径黑高相同）推出任意路径长度不超过最短路径的 2 倍；最短路径至少包含约 log₂(n+1) 个节点，因此树高 ≤ 2·log₂(n+1)，与插入顺序无关。</details>

2. 一次插入最多做几次旋转？变色多少次？
   <details><summary>答案</summary>最多 2 次旋转。叔叔红时只把父/叔染黑、祖父染红并把问题上推，零旋转但可能逐层变色 O(log n) 次；只有叔叔黑的三角+直线两种情形会旋转，且做完立即收尾，所以总旋转次数上限是 2。</details>

3. 为什么红黑树没有实现删除？`approx_size` 为什么不能和跳表直接比？
   <details><summary>答案</summary>MemTable 的生命周期里只追加版本或对完全相同编码键替换值，从不物理删除；旧版本靠整表 flush 与 compaction 清理，所以只需要插入修复，不必写红黑树删除。`approx_size` 把节点结构体大小也算进账：跳表节点是 `[Option<usize>; 12]` 塔数组，红黑树节点是颜色 + 3 个下标，两者 `SKIP_NODE_OVERHEAD`/`RB_NODE_OVERHEAD` 不同，只保证与真实内存同量级，一致性测试特意不比较这一项。</details>

## 8 误区与扩展

- **误区 1：“红黑树更高级，应该默认用”** → 纠正：严格平衡换来旋转和变色代码；跳表实现短、无旋转、锁粒度/并发改造更直观。默认谁取决于场景，本仓库保留跳表为默认，把红黑树作为 `Options::memtable_backend` 的可选项。
- **误区 2：“切红黑树后端需要迁移磁盘格式”** → 纠正：后端只是内存有序索引；flush 后写出的都是同一种 SSTable 格式，重启时按 `Options::memtable_backend` 重新构建内存结构即可。
- **误区 3：“`check_invariants` 在生产写路径上跑，所以插入很慢”** → 纠正：它只在测试与诊断里调用（如模糊测试每 32 次写入一次），生产 `put` 只做标准 CLRS 修复；把它当作差分测试可信的底气，而不是运行时开销。
- **误区 4：“Rust 版用 `Option<usize>` 下标竞技场一定比指针版慢/更不安全”** → 纠正：下标竞技场避免裸指针与 `unsafe`，节点连续存放对缓存更友好；代价是旋转时需要额外数组索引访问，但正确性边界由借用检查器守住。
- **下一步**：读 [跳表](skiplist.md) 对比随机平衡 → [内存表](memtable.md) 看统一分派 → [内部键](internal-key.md) 复习排序；扩展阅读 `../docs/02-跳表与内存表-小黑板.md`、`../.commit/1626c68-rbtree-memtable-backend.md`、`../.commit/9d6c86c-rbtree-round-notes.md`。
