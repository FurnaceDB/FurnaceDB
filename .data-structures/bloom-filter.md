# 布隆过滤器：宁可错杀一千的试纸

> 一句话：它是用几 KB 位数组回答“肯定没有 / 可能有”的概率试纸，像图书馆门口的“本书无此人名”速查条，源码在 `src/kv/sstable.zig`（`filter_bytes/filter_probes`）+ `src/kv/util.zig`（`BloomFilter.mayContain`）+ `TableReader.mayContainPrefix`，最早见 `68f5aed`，优化见 `870ba01/c64527f`。（行号漂移，以符号名为准）

## 1 生活比喻

图书馆每本书末都夹一张试纸，上面是 8192 个小格（1024B×8）。书里每来一个人名，管理员用 7 种不同姿势往试纸上涂 7 个点（7 探针）。读者问“这本书有‘张伟’吗”，管理员按同样 7 个姿势查：只要有一个点没涂——“肯定没有”，连书都不用翻；7 个点全有——“可能有，进去翻吧”，偶尔白跑一趟（误判），但永远不会把“有”说成“没有”。`c64527f` 还立了个省钱规矩：试纸说没有，lığına连草稿纸（scratch 解码槽）都不许动——一分钱不花直接走人。

## 2 为什么需要它

不用会怎样？点查 `get` 要从 MemTable 一路找到 L0、L1……每个 SSTable 都打开二分，磁盘 I/O 爆炸。Bloom 让“不在这个文件”的判定只花几次内存哈希，不碰数据块。对应 commit：`68f5aed` 建格式即带 filter 块；`870ba01` 做 cached stats 与剪枝（先过滤再解码）；`c64527f` 把“bloom 未中 scratch 不动”写成契约——只失败 Bloom 的表只花 index 字节，不做全解码。

## 3 长什么样

```
filter块：bits_len u32 + bits(1024B) + probes u8(7) [+5B封条]
add(key)：h=Wyhash(key)；delta=rot(h,15)；7次：bit[h%nbits]=1，h+=delta
查(key)：7个位全1 → 可能有；任一位0 → 肯定没有
```

| 参数 | 值 | 含义 |
|---|---|---|
| `filter_bytes` | 1024 | 每表固定 1KB（本仓库简化版，非按 key 数缩放） |
| `filter_probes` | 7 | 每 key 置 7 位 |
| `nbits` | 8192 | 试纸总格数 |
| 点查代价 | O(7) 哈希+内存访问 | 不碰盘 |
| 语义 | 无假阴性、有假阳性 | 反向两句必须背熟 |

误判率公式（标准 Bloom，`m` 位数、`n` 键数、`k` 探针数）：

```
p ≈ (1 - e^(-kn/m))^k，最优 k = (m/n)·ln2
```

本仓库每表固定 m=8192：表内 key 越多误判越高（key 少时极准）；`src/kv/util.zig: bitsPerKeyToProbes` 即 `k≈bpk·0.69` 的落点，通用 `BloomFilter` 可按 key 数选大小，SST 内嵌版取固定 1KB 简化。

## 4 源码实现

- `src/kv/sstable.zig: filter_bytes/filter_probes`：`1024` / `7`，Builder `filterAdd` 与 Reader 探针数同源。
- `src/kv/sstable.zig: TableBuilder.filterAdd`：Wyhash→折叠→`delta=(h>>17)|(h<<15)`，7 次置位。
- `src/kv/sstable.zig: TableReader.mayContain`：`pub fn mayContain(self: *const TableReader, user_key)`，空 filter 返回 true（fail-open）；否则 7 探针全 1 才 true。
- `src/kv/sstable.zig: mayContainPrefix`：带 `prefix_extractor` 的前缀版（前缀 Bloom 思想，`870ba01` 剪枝链路上）。
- `src/kv/util.zig: BloomFilter`：通用版，`initForKeys/initWithBytes/add/mayContain/bitsPerKeyToProbes/hashKey`；`mayContain` 空 filter 返回 true，与 SST 语义一致。
- `src/kv/sstable.zig: getChain` 点查链：先 Bloom→再 index→最后 scratch 解块；`c64527f` 后 Bloom 未中直接返回，scratch 环不动。

## 5 在本仓库的演进

- `68f5aed`：filter 块格式 + `filterAdd/mayContain` 一起出生（`src/kv/sstable.zig` 首版）。
- `e4c6e03`：`src/kv/util.zig | 30 +++`（BlockCache 等基础件），Bloom 本体未大改。
- `870ba01` optimize：cached table stats + iterator file pruning（`mayContainPrefix` 参与剪枝：前缀不命中整文件跳过）+ blob cache。
- `c64527f` on-demand：Bloom 未中路径显式不碰 scratch/`ensureEntries`（`--stat: src/kv/sstable.zig 533 行`大改的核心收益之一）。
- `014ab8d` 后：`src/kv/util.zig` 通用 Bloom 被 merger 相关整理小幅改动（`46 ---`），SST 内嵌 1KB 版保持不动。
- 以符号名为准：搜 `filterAdd`、`mayContain`、`filter_probes` 即到。

## 6 动手玩

实验 1——试纸两句话（单测）：

```sh
zig test src/root.zig --test-filter "bloom"
zig test src/root.zig --test-filter "mayContain"
```

构造命中 key 与随机 key，看“肯定没有”从不误报。

实验 2——前缀剪枝：

```sh
zig test src/root.zig --test-filter "prefix"
```

读 `mayContainPrefix`：prefix_extractor 为 null vs 非 null 时行为差在哪？

实验 3——量误判（手算+实测，`docs/17` 风格）：往一表写 100 / 1000 / 5000 个 key，随机查不存在的 key，统计 `mayContain` 误报率，对照公式 `p≈(1-e^(-7n/8192))^7` 看趋势。

## 7 自测3问

1. Bloom 的正反两句语义是什么？
   <details><summary>答案</summary>说“没有”一定没有（无假阴性）；说“可能有”可能没有（有假阳性）。只能用来跳过，不能用来确认。</details>

2. 空 filter 查什么都返回什么？为什么？
   <details><summary>答案</summary>返回 true（fail-open）。没试纸就不敢跳过，只能进去翻——正确优先。</details>

3. 删了 key 需要从 Bloom 里删位吗？
   <details><summary>答案</summary>不需要也不可能（位是共享的）。DEL 墓碑照样 add 进 filter；过期数据靠 compaction 扔整文件。</details>

## 8 误区与扩展

- 误区 1：“Bloom 说有就一定有”→ 纠正：有假阳性，确认必须读块。
- 误区 2：“探针越多越好”→ 纠正：k 过大填满位图反而更差，最优 `k=(m/n)ln2`。
- 误区 3：“前缀查和点查一个东西”→ 纠正：前缀版对 extractor 后的前缀置位/查询，适合 `scan(prefix=...)` 剪枝。
- 下一步：读 `docs/11-边角关键`（前缀过滤节）→ `docs/16-概念地基`（布隆公式节）→ `.commit/870ba01-perf-caches-pruning.md`。
