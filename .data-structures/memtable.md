# 内存表：咖啡馆那块总写最新的小黑板

> 一句话：它是“最新版本暂存区”，像咖啡馆只记今天新单的小黑板；有序索引默认跳表、可切红黑树（`store: Store` 分派），源码在 `src/kv/memtable.zig`（`MemTable/getChain/isShadowed`，底座 `src/kv/skiplist.zig` / `src/kv/rbtree.zig`），最早见 `68f5aed`，merger 接线见 `014ab8d`。（行号漂移，以符号名为准）

## 1 生活比喻

咖啡馆有块小黑板：今天所有新点单都往上写，字越新越往前凑。一道菜被改了三次，黑板上有三行：`宫保鸡丁@9点(加辣)`、`@10点(免辣)`、`@11点(销户：今日售罄)`。客人问“现在有啥”，店员从最新往旧翻：先看到销户章就说“没了”，管你之前多香；看到配料条（MERGE）就先揣兜里继续往下找锅底（SET）。黑板写满了，店员“刺啦”撕下来装订成册搬进仓库（flush 成 SSTable），换块新黑板——仓库的书再也不会改，黑板却永远记录“最新”。MemTable 就是这块黑板：写放大最小、读最新最快，代价是掉电就没，所以前面还要有个 WAL 小票本。至于黑板的“底座”，默认是跳表，也可以换成红黑树——记新盖旧的规矩和读法完全不变，由 `store: Store` 分派。

## 2 为什么需要它

不用会怎样？每次 put 都直接写 SSTable 文件：小写放大成灾、文件数爆炸、compaction 永不停。内存表把随机小写先攒成有序内存结构（有序索引默认跳表，可换红黑树；都经 `store: Store` 分派），攒满一次性顺序刷盘，把“多次随机写”变成“一次顺序写”。对应 commit：`68f5aed` 第一版就建 `src/kv/memtable.zig`（约 200 行）+ 跳表底座；`1626c68` 加入红黑树后端与双后端一致性单测；`014ab8d` 把 merger 接线（`MemTable.get` 注释提醒生产读走 `getChain` + 配置 merger，而非便捷 `get`），读时才“煮”merge 链，写时只存配料。

## 3 长什么样

```
put("b","2") seq=2 ──┐
put("a","1") seq=1 ──┼──→ MemTable.put → store.put(内部键, 值)
del("a")    seq=3 ───┘         store 按后端分派：跳表或红黑树；tombstone 存空值，种类记在键里

get("a", snap=99) → getChain 新→旧扫：
  seq=3 DEL  → 终结，返回 null（被盖帽）
get("a", snap=2)  → 只看 seq<=2：
  seq=1 SET  → 返回 "1"（时光机）
```

字段/函数表：

| 符号 | 含义 |
|---|---|
| `MemTable{min_seq, max_seq, store: Store}` | min/max seq 用于 flush 边界，store 是有序索引底座（union：skiplist/rbtree），`init(allocator, log_num, backend)` 三参 |
| `put/set/delete/merge` | 四种写入，统一调 `put(seq, kind, k, v)` |
| `getChain(key, snapshot)` | 返回 borrowed `Chain`，最多 1M 步防呆 |
| `get` | `getChain` + 默认 merger 煮锅的便捷包装 |
| `isShadowed` | 链终结于 DEL 即被遮蔽 |
| `approxSize/len/iterator` | 黑板满没满 / 版本数 / 全表遍历 |

复杂度：写入 O(log n)（跳表期望 / 红黑树最坏，两后端同阶）；点查 O(版本数 × log n)；判满 O(1)；遍历 O(n)。

## 4 源码实现

- `src/kv/memtable.zig: MemTable`：`pub const MemTable = struct { min_seq, max_seq, store: Store, ... }`，`store` 是 `union(enum){ skiplist, rbtree }`，`init(allocator, log_num, backend)` 三参选定后端；`trackSeq` 维护 seq 水位。
- `src/kv/memtable.zig: put`：`pub fn put(self: *MemTable, seq, kind, key, value)`，短 key 走栈上 4KB 缓冲、长 key（>4KB-8）切堆分配，tombstone value 存空。
- `src/kv/memtable.zig: getChain`：`pub fn getChain(self: *MemTable, key, snapshot, allocator) !?keys.Chain`，`store.get(key, cur)` 按后端分派，找 `<=cur` 最新版；`switch(kind){ .set收锅底终结, .merge收配料cur=seq-1继续, .del/singledel/deletesized盖帽终结, .rangedel跳过 }`。
- `src/kv/memtable.zig: get`：注释明说生产跨层读走 `getChain` + 配置 merger，别走这个。
- `src/kv/memtable.zig: isShadowed`：链终结于 DEL 即 true，上面的 MERGE 救不活。
- 接线点 `014ab8d`：`src/kv/memtable.zig` 2 行改动——把默认煮锅换成可配置 merger（详见合并迭代器篇）。

## 5 在本仓库的演进

- `68f5aed` first commit：新建 `src/kv/memtable.zig`，`getChain` 雏形 + `set/delete/merge` + 单测。
- `e4c6e03`：`src/kv/memtable.zig | 4 +-` 小改（DeleteSized kind 接线），主改 iterator/batch。
- `7a4bcbe` style pass：文档与 exhaustive switch，语义不变。
- `014ab8d` pluggable merger：`src/kv/memtable.zig | 2 +`，`get` 从写死默认煮锅改为走配置 merger 注释/接线，compaction 从不煮、读时才煮的架构定型。
- `1626c68` red-black tree backend：新增 `src/kv/rbtree.zig`（CLRS 插入 + `checkInvariants`），`MemTable` 改用 `store: Store` union 分派，默认仍是跳表；`src/kv/memtable.zig: backends agree` 单测保证两后端排序/可见性/owned 拷贝逐项一致。
- 后续 flush/恢复（`src/kv/db.zig` flush、WAL 重放）都以 MemTable 为交汇点，但 MemTable 本体保持精简——“黑板只记新，装订归别人”。

## 6 动手玩

实验 1——盖帽与时光机（`docs/17 Lab1` 原题）：

```sh
zig test src/root.zig --test-filter "memtable"
```

```zig
try m.set(1, "k", "base");
try m.merge(2, "k", "m1");
try m.delete(3, "k");
// 问：get(k,2)=? get(k,99)=? isShadowed(k,99)=?
// 预期：base+m1 / null / true
```

实验 2——配料救不活销户：`set(1)+delete(2)+merge(3)`，`get(k,99)` 仍是 null。找到 `getChain` 里哪一行决定了 DEL 终结。

实验 3——黑板满了：

```sh
./zig-out/bin/furnacedb bench /tmp/ds-mem 5000
./zig-out/bin/furnacedb check /tmp/ds-mem  # 看 flushes/sst
```

改 `Options.memtable_size_bytes` 再 bench，看 flush 次数变化。

换底座重跑：把 `Options` 里的 `memtable_backend` 改成 `.rbtree`（或在测试里 `opts.memtable_backend = .rbtree`）再跑同一组实验——flush 边界与点查/范围扫行为应与默认跳表一致，因为两后端共享同一契约。

## 7 自测3问

1. `getChain` 遇到 SET / DEL / MERGE 各干嘛？
   <details><summary>答案</summary>SET 收锅底终结；DEL 盖帽（deleted=true）终结；MERGE 收配料、cur=seq-1 继续往旧找。RANGEDEL 点查跳过。</details>

2. merge-only 链为什么叫“未终结”？调用方还要干嘛？
   <details><summary>答案</summary>本层没锅底。调用方必须继续去 SST 层找，直到某层终结或全找完。</details>

3. `len` 和 `approxSize` 区别？
   <details><summary>答案</summary>len 是版本号计数；approxSize 是字节估算（key+value+Node），用来判“黑板满了没”。注意跳表与红黑树的 `approx_size` 口径不同，只保证同量级，别拿两后端的数值直接比较。</details>

## 8 误区与扩展

- 误区 1：“delete 把数据删了”→ 纠正：只是写了个 DEL 墓碑，物理清除要等 compaction。
- 误区 2：“`get` 就是生产读路径”→ 纠正：生产跨层读走 `getChain` + 配置 merger，`get` 只是单层便捷包装。
- 误区 3：“Chain 切片可长期持有”→ 纠正：全是 borrowed，底层索引（跳表/红黑树）释放/mutate 前必须用完或 dupe。
- 下一步：读 `docs/02-跳表与内存表-小黑板.md` → `.data-structures/rbtree.md`（备选后端）→ `src/kv/merger.zig`（煮锅逻辑）→ `.commit/014ab8d-pluggable-merger.md`。
