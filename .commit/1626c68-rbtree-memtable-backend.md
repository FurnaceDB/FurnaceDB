# 红黑树入伙：给内存黑板两副可换的骨架

> 提交：`1626c68` —— `src/rbtree.zig` 新增（572 行）、`src/memtable.zig`
> （`Store` union + 三参 init + 统一 Iterator）、`src/options.zig`
> （`MemtableBackend` + `memtable_backend`）、`src/keys.zig`（`VersionHit`）
> 等 11 文件 +844 −26。
> 对应需求：除 skiplist 外，还可以通过配置支持使用红黑树。

## 为什么做

MemTable 的有序索引从 `68f5aed` 起只有跳表：期望 O(log n)，靠固定种子 xorshift
掷塔高。它够用，但把两个问题一直留在桌上——最坏情况无保证（概率极低但存在），
每节点背 `next[12]` 塔数组 + PRNG 状态。红黑树把这两笔账还掉：树高 ≤
2·log₂(n+1) 是**最坏**保证、每节点 3 指针、行为完全确定。把选择权做成配置，
学习者能在真实引擎里对比“随机平衡 vs 严格平衡”，而不是读两篇论文各自想象。

## 方案是怎么选出来的

1. **直接替换跳表（毙）**——默认行为一变，全仓 240+ 测试与用户数据路径回归面爆炸；
   “可配置”需求本来就要求两后端共存，替换是反需求。
2. **新建两个完整 MemTable 类型（毙）**——`db.zig` 数十处 `*MemTable` 调用点，
   泛化/双胞胎任一方案都要么大面积改写要么代码重复；风险与收益不成比例。
3. **`Store union(enum)` 运行时分派 + 统一 `MemTable.Iterator`（采用）**——
   `MemTable` 公开方法内部 switch，外部只见同一接口；`init` 加一个 backend 参数，
   5 处调用点由编译器逐个点名，漏一个都编译不过。
4. **rbtree 用 CLRS 插入（采用，而非 AVL/替罪羊）**——MemTable 只“插入新版本 /
   同键替换值”，**从不物理删除**（清除靠 flush+compaction），所以只需插入路径；
   CLRS 是最标准的插入实现，两处旋转收尾，验证材料最厚。

## 关键机制

- **一副馆规、两副骨架**：两后端都按“user 升序、seq 降序”存 owned 内部键，
  都提供 `put/get/findGreaterOrEqual/isShadowed/iterator`；`MemTable` 用
  `store: Store`（`src/memtable.zig:24`）分派，语义务必逐项一致。
- **CLRS 插入三步**：BST 下降找位（等键替换 value）→ 新节点红色挂上 →
  `insertFixup`：叔叔红则变色上推，叔叔黑则“三角先转、直线变色再转”，
  收尾根染黑，全程旋转 ≤ 2 次（`src/rbtree.zig: insertFixup/rotateLeft/rotateRight`）。
- **接口类型化防漏**：Zig 匿名 struct 不能跨函数匹配，把点查命中提成
  `keys.VersionHit` 具名类型（`src/keys.zig`），skiplist/rbtree/memtable 三处一次对齐；
  否则 union switch 直接编译失败。
- **在线体检**：`checkInvariants`（`src/rbtree.zig:326`）核对根黑、父指针一致、
  无红红、黑高一致、中序严格有序、`len`/`approx_size` 重算相等；差分模糊测试每
  32 次写入体检一次——红黑树的正确性不靠“看起来对”。
- **兼容性护栏**：`memtable_backend` 默认 `.skiplist`，`Options` 其余字段全默认值，
  旧调用零改动；`MemTable.init` 第三参用显式枚举（不做默认参数），编译器强迫所有
  调用点表态（db.zig 3 处、batch.zig 1 处、测试 6 处，共 10 处）。

## 过程中抓到的 bug（都是编译期现形）

1. **匿名 struct 跨函数不兼容**：`switch (self.store){ .skiplist => s.get(...), .rbtree => t.get(...) }`
   两侧返回各自匿名 struct，编译器报 incompatible types。修法：`keys.VersionHit`
   具名化（测试 helper 的 `ModelHit`/`DumpEnt` 同理）。
2. **fmt 拒绝 doc comment 挂 test**：`///` 注释直接贴 `test` 声明报错，改普通注释。
3. **签名变更的连锁**：`MemTable.init` 加第三参后 10 处调用点全红——这正是“显式参数”
   想要的效果，逐个过目没有漏网。

## 验证矩阵

- `src/rbtree.zig` 原生三测：put/get 排序、替换、seek 下界；另 1500 次随机写
  （set/merge/del 混合、24 键域）vs 有序数组参考模型，每个 op 级 dump 全等 +
  `checkInvariants` 在线（`--test-filter "rbtree"`）。
- 双后端一致性：`memtable backends agree (skiplist vs rbtree)`——同脚本 400 op，
  count/全量中序 dump/7 个快照点的 get/isShadowed 逐项相等（`approx_size` 除外）。
- DB 端到端：`db rbtree memtable backend`（写/删/flush/compact/迭代）。
- 对参考模型：`metamorphic seed 4242 (rbtree memtable)` 600 步。
- 种子矩阵：`FURNACE_SEED=1..6` 下 rbtree 全组通过；`zig build test` 全绿；
  `zig fmt --check src/ build.zig` 干净；`zig build` 正常。
- 默认路径零变化：10 个既有文件里 8 个只是签名/类型接线，语义未动。

## 诚实声明

- **CLI 暂无开关**：只能在代码里 `opts.memtable_backend = .rbtree`；加
  `--memtable-backend` 是下一步的顺手活，本轮先保正确性。
- **rbtree 无删除**：MemTable 场景不需要（同键替换 + 版本追加），未实现 CLRS 删除；
  若未来把它挪作他用需补删除与相应不变量测试。
- **`approx_size` 口径不同**：节点布局不同（塔数组 vs 3 指针），只保证同量级；
  一致性测试特意不比它，谁拿它做跨后端断言谁错。
- **无性能基准**：本轮只证明“行为一致”，没跑吞吐对比；红黑树常数未必赢跳表，
  选型请以自己 workload 实测为准。
