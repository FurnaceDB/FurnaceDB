# 红黑树：给内存黑板换一副自我平衡的骨架

> 一句话：它是 MemTable 的**可选有序索引**（跳表的替代后端），像一棵戴红黑袖标、自己保持平衡的二叉搜索树；源码在 `src/kv/rbtree.zig`（`RBTree/Node/Color/put/insertFixup/checkInvariants`），切换开关 `Options.memtable_backend = .rbtree`，落地于 `1626c68`。（行号漂移，以符号名为准）

## 1 生活比喻

图书馆把新书插进书架：规矩很简单——左边的书比中间小，右边的比中间大。可如果每天来的书都越来越大，所有书都会堆到右边，书架变成一条长队，找一本书要走到头（这就是普通 BST 退化成链表）。红黑树给每本书夹一个红或黑的袖标，并约定：红书不能挨着红书、从任何一格出发走到尽头，路过的黑袖标一样多。谁坏了规矩，管理员就做一两次“整架挪位”（旋转）再换个袖标颜色。代价是插入时多几步整理，收益是**任何一次查找最多只走两倍于最短路径的步数**——书架永远不会变成长队。

MemTable 的“书架骨架”默认是跳表（给链表修高速公路，见跳表篇），红黑树是可选的另一副骨架：换骨架，不改“新盖旧、按内部键排序”的馆规。

## 2 为什么需要它

跳表的 O(log n) 是**期望值**，靠固定种子的 xorshift 掷骰子决定塔高；最坏情况理论上会退化（概率极低，但存在），而且每个节点都要背 `next[12]` 指针数组和一份 PRNG 状态。红黑树把风险清零：

- **最坏 O(log n) 保证**：树高 ≤ 2·log₂(n+1)，不靠运气；
- **每节点 3 个指针**（left/right/parent），没有 12 格塔数组；
- **无随机状态**：行为完全由输入顺序决定，调试时可复现到节点级。

代价也诚实写在脸上：旋转 + 变色的实现复杂度高于跳表；范围扫描靠 `successor` 中序走，没有跳表底层链表那么“顺脚”。所以本仓库**默认跳表、提供红黑树开关**，让两种“随机平衡 vs 严格平衡”的取舍都能在真实引擎里跑一跑。对应提交：`1626c68`（新增后端 + 双后端一致性测试，默认行为零变化）。

## 3 长什么样

```
            [b] M
           /      \
       [r] G       [r] T
       /   \          \
    [b] C  [b] P      [b] X        [b]=黑节点, [r]=红节点

五条红黑性质（CLRS）：
1. 每节点非红即黑
2. 根必黑
3. 空叶（null）算黑
4. 红节点的孩子必黑（红红不相邻）
5. 任一节点到其所有叶子的路径上，黑节点数相同（黑高一致）
⇒ 最长路径 ≤ 2 × 最短路径，树高 ≤ 2·log₂(n+1)
```

字段表（`Node` / `RBTree`，以符号名为准）：

| 字段 | 含义 |
|---|---|
| `Node.key` / `Node.value` | 编码后内部键（owned） / opaque 值（墓碑为空，owned） |
| `Node.color` | `.red` 或 `.black` |
| `Node.left/right/parent` | 左右孩子与父指针（三指针，无塔数组） |
| `RBTree.root/len/approx_size` | 树根、版本总数、字节估算（用于判 flush） |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| 点查/定位 `get`/`findGreaterOrEqual` | 最坏 O(log n) | 二叉下降，无概率成分 |
| 插入 `put` | 最坏 O(log n) | BST 定位 + 至多 2 次旋转 + O(log n) 变色 |
| 中序后继 `successor` | 最坏 O(log n) | 范围扫与版本链回溯靠它 |
| 全量遍历 `iterator` | O(n) | 中序即内部键全序 |
| 空间 | O(n) | 每节点 3 指针 + 颜色位 |

## 4 源码实现

- `src/kv/rbtree.zig: Color`：`pub const Color = enum { red, black };`
- `src/kv/rbtree.zig: Node`：`{ key: []u8, value: []u8, color: Color, left/right/parent: ?*Node }`，key/value owned，`deinit` 递归释放整棵子树。
- `src/kv/rbtree.zig: RBTree`：`{ allocator, root, len, approx_size }` 加 `init/deinit/put/get/isShadowed/iterator`。
- `src/kv/rbtree.zig: rotateLeft/rotateRight`：只改三组指针（父、孩子、自己的子树），调用点保证旋转方向的子树存在。
- `src/kv/rbtree.zig: insertFixup`：CLRS 三态循环——叔叔红则“变色上推”，叔叔黑则“三角先转、直线变色再转”，循环收尾把根染黑。
- `src/kv/rbtree.zig: put`：先 BST 下降找位；等键（同编码内部键）走**替换 value** 分支并更新 `approx_size`；新节点红色挂上后 fixup，`len += 1`。
- `src/kv/rbtree.zig: minimum/successor/findGreaterOrEqual`：最左节点（`iterator` 起点）、中序后继（范围扫推进）、下界（seek 定位）。
- `src/kv/rbtree.zig: get/isShadowed`：与跳表后端逐行同语义——`userSeekKey` 用 1024 字节栈缓冲拼 `(user_key, maxSeq)` 定位版本链起点，超大 key 回退堆分配；`seq <= snapshot` 可见性、MERGE 续找、DEL 终结。
- `src/kv/memtable.zig: Store`：`union(enum) { skiplist, rbtree }`，`MemTable.init(allocator, log_num, backend)` 三参选定后端；`getChain/isShadowed/iterator` 内部 switch 分派，外部只看到统一的 `MemTable.Iterator`。
- `src/kv/rbtree.zig: checkInvariants`：测试专用在线体检——根黑、父指针一致、无红红、黑高一致、中序严格有序、`len`/`approx_size` 与重算值相等。差分模糊测试每 32 次写入就体检一次。

## 5 在本仓库的演进

- `68f5aed` first commit：内存层立起，**跳表是唯一后端**；`MemTable` 直接内嵌 `list: SkipList`。
- `7a4bcbe` style pass：收窄错误、补 pub 文档，行为不变。
- `c64527f` 按需读块、`8b69c1e` MVCC 收官等：改的是读路径/事务层，内存索引保持不动——底座稳定是企业级信号。
- `1626c68` red-black tree backend（本篇主角）：新增 `src/kv/rbtree.zig`（572 行，CLRS 插入 + 不变量检查 + fuzz vs 有序模型），`MemTable` 改 `store: Store` union、init 加第三参、迭代器统一；新增三件验证：`src/kv/memtable.zig` 双后端逐项一致性单测、`src/kv/db_test.zig` 端到端 rbtree 用例、`src/kv/metamorphic.zig` seed 4242 对参考模型跑 600 步。默认仍 `.skiplist`，旧行为一字不变。

## 6 动手玩

实验 1——体检红黑树（3 分钟）：

```sh
# 单测 + 1500 次随机写入 vs 有序模型差分（含不变量体检）
zig test src/root.zig --test-filter "rbtree"
```

实验 2——换种子换命运（确定性可复现）：

```sh
FURNACE_SEED=3 zig test src/root.zig --test-filter "rbtree"
```

实验 3——把 DB 换到红黑树后端（代码里切换，CLI 暂无开关）：

```zig
var opts = Options.forTests();
opts.memtable_backend = .rbtree;   // 默认是 .skiplist
var db = try DB.open(gpa, io, "test-demo", opts);
// 写/删/flush/compact/扫，断言与跳表后端完全一致
```

再跑 `zig test src/root.zig --test-filter "backends agree"` 看两后端逐项比对。

## 7 自测3问

1. 红黑树凭什么保证最坏 O(log n)？
   <details><summary>答案</summary>五条性质推出黑高一致 + 红红不相邻 ⇒ 最长路径 ≤ 2×最短路径 ⇒ 树高 ≤ 2·log₂(n+1)，与插入顺序无关。</details>

2. 插入一次最多做几次旋转？
   <details><summary>答案</summary>最多 2 次。叔叔红的情形只变色并把问题上推（O(log n) 次变色但零旋转）；只有叔叔黑的两种情形需要旋转，且做完立即收尾。</details>

3. 两个后端的 `approx_size` 为什么不能直接比？
   <details><summary>答案</summary>记账口径含节点结构体大小：跳表节点带 `next[12]` 塔数组，红黑树节点带 color/left/right/parent。两者都只保证“与真实占用同量级”，一致性测试特意不比这一项。</details>

## 8 误区与扩展

- 误区 1：“红黑树比跳表高级，就该默认用” → 纠正：严格平衡换来了旋转复杂度；跳表实现短、无旋转、并发改造友好。默认谁取决于场景，本仓库把选择权交给 `Options.memtable_backend`。
- 误区 2：“切后端要改数据文件格式 / 需要迁移” → 纠正：后端只是**内存索引**，flush 后都是同样的 SSTable；重启时按 Options 重建内存结构即可，磁盘格式与后端无关。
- 误区 3：“`checkInvariants` 生产也在跑，肯定慢” → 纠正：它只在测试与差分模糊里调用，生产路径零开销；它是“差分测试可信”的底气。
- 下一步：CLRS 第 13 章（红黑树） → `.commit/1626c68-rbtree-memtable-backend.md`（设计手记） → `docs/02-跳表与内存表-小黑板.md`（双后端故事版） → 对比 `.data-structures/skiplist.md`。
