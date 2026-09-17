# 跳表：给链表修高速公路的点单架

> 一句话：它是有序链表的加速版，像咖啡馆按“名字+时间”插好的多层点单架，源码在 `src/kv/skiplist.zig`（`max_height`/`Node`/`SkipList`），最早见 `68f5aed` first commit。本仓库另有可选 MemTable 后端红黑树（见 `rbtree.md`）。（行号漂移，以符号名为准）

## 1 生活比喻

早餐店早上 8 点，20 张点单全别在一根铁丝上：`豆浆-8:01`、`油条-8:02`、`豆浆-8:05`……老板要找“豆浆最新的一单”，沿着铁丝一张张翻要翻 20 次，客人早跑了。

于是老板加了 3 根高架铁丝：最顶层只别几张“高个单”，底层才是全部。找单时先在顶层大步跨——“a 开头的？跳过！bar 开头的？跳过！”——落到豆浆区再下到底层精确定位。这就是跳表：底层是完整有序链表，每往上一层都是下一层的“抽样 stern 稀疏索引”，塔越高跨得越远。新单子插进来时掷骰子决定它有多高（本仓库用确定性 xorshift，种子固定，测试可重现），高塔大跳定位快，矮塔只待底层。

## 2 为什么需要它

不用它会怎样？MemTable 需要一个**内存中有序、支持多版本、插入和点查都快、范围扫描能向右走**的结构。数组插入 O(n) 搬家太贵；跳表是默认（实现短、并发友好）；红黑树作为可选后端由 `src/kv/rbtree.zig` 封装，最坏 O(log n)，经 `Options.memtable_backend` 切换；哈希表 O(1) 点查虽快，却丢了“有序”和“范围扫描”，而 LSM 恰恰靠有序才能 flush 成 SSTable、做归并。

对应本仓库需求：`68f5aed` 第一版就要 `src/kv/skiplist.zig + src/kv/memtable.zig` 搭出 LSM 内存层；`7a4bcbe` 做 Zig 0.16 风格 pass 时给它补全 pub 文档与 exhaustive switch。没有跳表，内存表就没有“黑板”。

## 3 长什么样

```
max_height=12（src/kv/skiplist.zig: `max_height`）
L3: HEAD ─────────────────────→ [foo@10] ──→ nil
L2: HEAD ───────→ [bar@100] ──→ [foo@10] ───→ nil
L1: HEAD ───────→ [bar@100] ──→ [foo@10] ───→ nil
L0: HEAD → [a@3]→ [bar@100] ──→ [foo@10]→[foo@9]→ nil
找 "foo"@99：顶层大跳过 a、bar，落到 foo@10（seq<=99 可见的首版）
```

字段表（`Node` / `SkipList`，以符号名为准）：

| 字段 | 含义 |
|---|---|
| `Node.key` | 编码后内部键（user_key ++ trailer），owned |
| `Node.value` | opaque 字节，tombstone 存空，owned |
| `Node.height` / `next[max_height]` | 塔高与每层后继 |
| `SkipList.head/height/len` | 哨兵头、当前最高层、版本总数（含旧版） |
| `SkipList.prng/approx_size` | xorshift 状态；`key+value+Node` 累加，决定黑板满没满 |

复杂度：

| 操作 | 复杂度 | 说明 |
|---|---|---|
| 插入 `put` | 期望 O(log n) | 先 `findGreaterOrEqual` 定位前驱，再挂链 |
| 点查/定位 | 期望 O(log n) | 从顶层向右跳、向下钻 |
| 范围扫描 | O(k + log n) | 定位起点后沿 L0 向右走 |
| 空间 | O(n) | 每节点常数塔指针开销 |

## 4 源码实现

- `src/kv/skiplist.zig: max_height`：`pub const max_height: usize = 12;`，塔高上限，期望层数由 `p=1/4` 几何分布决定。
- `src/kv/skiplist.zig: Node`：`pub const Node = struct { key: []u8, value: []u8, height: usize, next: [max_height]?*Node }`，key/value 都是 owned 拷贝，`deinit` 沿 L0 逐个 free。
- `src/kv/skiplist.zig: SkipList`：`pub const SkipList = struct { head, height, len, prng, approx_size, ... }`，含 `init/deinit/put/findGreaterOrEqual/randHeight`。
- `src/kv/skiplist.zig: randHeight`：xorshift64*，`(r & 3) != 0` 即停，注释写明 `p=1/4 branching like LevelDB`。
- `src/kv/skiplist.zig: findGreaterOrEqual`：定位第一个 `>=key` 节点，顺手经 `prev_out` 记下每层前驱，供 `put` 挂链。
- `src/kv/skiplist.zig: put`：`pub fn put(self: *SkipList, enc_key: []const u8, value: []const u8)`，输入 dupe 后拥有；等键则替换 value；否则掷高挂链，`len+=1`，`approx_size += nk.len+nv.len+@sizeOf(Node)`。
- 排序键：`orderEncoded` 调 `keys.InternalKey.compareEncoded`，即“user 升序、同 user 按 seq 降序”。
- `src/kv/skiplist.zig: UserSeek`（seek 编码）：`(user_key, maxSeq)` 排在该 user 所有版本之前，点查/迭代起点就靠它。

## 5 在本仓库的演进

- `68f5aed` first commit：新建 `src/kv/skiplist.zig`（约 300 行）+ MemTable 底座，LSM 内存层立起来。
- `e4c6e03` cover DeleteSized/iterator/batch APIs：skiplist 侧仅 2 行级小改（`--stat` 显示 `src/kv/skiplist.zig | 2 +-`），主战场在上层 iterator/batch。
- `7a4bcbe` zig-0.16 style pass：exhaustive kind switch、收窄 error、补全 pub 文档，跳表注释与文档字符串被补齐。
- 后续（`870ba01`/`c64527f` 等优化与按需读）：改的是 DB/SST/缓存层，跳表核心 `put/findGreaterOrEqual/randHeight` 保持稳定——侧面证明选型对了：底座不动，上层随便长。
- `1626c68` red-black tree backend：新增 `src/kv/rbtree.zig` 作为可选 MemTable 后端（CLRS 插入 + `checkInvariants`），并落地“双后端逐项一致”的一致性单测（`src/kv/memtable.zig: backends agree`）——跳表仍是默认，多了一种换挡选择。

## 6 动手玩

实验 1——塔高真是随机的吗（读代码 5 分钟）：

```sh
# 读 src/kv/skiplist.zig 的 randHeight 与 max_height
zig test src/root.zig --test-filter "skiplist"
```

看 prng 种子 `0x9e3779b97f4a7c15` 是否固定；思考：固定种子对测试重现有何好处？

实验 2——等键替换 vs 新版本（参考 `docs/17实验手册 Lab1` 风格）：

```zig
// 在测试里加：
var m = try MemTable.init(gpa, 1, .skiplist);
defer m.deinit();
try m.set(1, "k", "base");
try m.set(1, "k", "base2"); // 同 seq 同 key 会发生什么？
// 问：skiplist.put 走的是“替换 value”分支还是“新节点”分支？
```

实验 3——CLI 看有序扫描：

```sh
zig build
./zig-out/bin/furnacedb put /tmp/ds-skiplist b 2
./zig-out/bin/furnacedb put /tmp/ds-skiplist a 1
./zig-out/bin/furnacedb put /tmp/ds-skiplist c 3
./zig-out/bin/furnacedb scan /tmp/ds-skiplist
# 预期：a,b,c 有序输出——有序性正是跳表给的
```

## 7 自测3问

1. 跳表每层之间是什么关系？顶层丢了数据会怎样？
   <details><summary>答案</summary>上层是下层的子集（抽样）。顶层只是“高速公路”，丢了只会变慢，不会丢数据——底层 L0 才是全集。</details>

2. `len` 是用户 key 的个数吗？
   <details><summary>答案</summary>不是。是版本号总数，含旧版本和 tombstone。`put` 每次新 internal key 都 `len+=1`，等键替换才不加。</details>

3. 为什么本实现不用系统随机数而用固定种子的 xorshift？
   <details><summary>答案</summary>测试可重现、无 flaky（`docs/02` 原话）。p=1/4 让塔更矮，指针开销更小，期望仍是 O(log n)。对比可选后端红黑树：最坏 O(log n)、省掉塔指针、也不依赖 PRNG，但旋转调色代码更长。</details>

## 8 误区与扩展

- 误区 1：“跳表是 O(1) 的”→ 纠正：期望 O(log n)，最坏可退化（概率极低），靠 `max_height=12` 封顶。
- 误区 2：“层数越高越好”→ 纠正：层高增加指针内存与常数，12 层已覆盖约 4^12 量级，够内存表用了。
- 误区 3：“跳表存的是用户键”→ 纠正：存的是**编码后内部键**（user ++ trailer），同 user 多版本在跳表里是多个相邻节点，按 seq 降序排。
- 下一步：读 `docs/02-跳表与内存表-小黑板.md`（故事版）→ 论文 *Pugh 1990 Skip Lists* → `.commit/68f5aed-lsm-foundation.md` 看第一版取舍 → 可选后端 [红黑树](rbtree.md)。
