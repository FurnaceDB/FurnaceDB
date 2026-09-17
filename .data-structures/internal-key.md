# 内部键：给每条记录盖时间邮戳的信封

> 一句话：它是“用户键 + 8 字节 trailer（seq+kind）”的编码，像信封上的邮戳+印章，源码在 `src/kv/keys.zig`（`SequenceNum/Kind/trailer_len/InternalKey/Chain`），最早见 `68f5aed`，rangedel 重放修复见 `f74f507`。（行号漂移，以符号名为准）

## 1 生活比喻

邮局有个怪规矩：同一个收件人（用户键 `foo`）可以收到很多封信，邮戳时间不同（seq），印章种类不同（SET= normal 信、DEL=销户通知、MERGE=配料包、RANGEDEL=片区拆迁令）。分拣员排序时只看两条：先按收件人名字 A→Z，再按**邮戳倒序**——最新的排最前面。同一个人名下，`foo@10` 永远站在 `foo@9` 前面。查信时说“只看 8 号之前到的”（snapshot=8），分拣员就跳过邮戳 >8 的信，第一封 ≤8 的就是你要的版本。这就是内部键：把“名字”和“时间+种类”焊死成一个可比较的键，LSM 全库都按这个顺序存、找、归并。

## 2 为什么需要它

不用会怎样？只存用户键，旧版本会被覆盖——快照读、MVCC、删除（tombstone 先记后清）、合并（merge 链）全都无从谈起。三个具体需求对应两次 commit：其一，并发写要**全序**：`DB` 每次写分配单调递增 seq（`docs/00总览`“拿号”一步），没有 seq 就没有“谁新谁旧”；其二，删除不能真删：DEL 只是另一种 kind 的键值对，等 compaction 才物理清除；其三，`f74f507` 修的 rangedel replay——区间删除在恢复/重放时必须按 seq 重建，否则复活已删数据。

## 3 长什么样

```
编码：user_key ++ trailer(8B LE)，trailer = (seq << 8) | kind
+-------+------------------+
| "foo" | seq=10, kind=SET |
+-------+------------------+
排序：user asc → seq desc → kind desc
foo@10(SET) < foo@9(SET) < foobar@...(user 不同先比 user)
```

字段表（`src/kv/keys.zig`）：

| 符号 | 含义 |
|---|---|
| `SequenceNum = u64` | 逻辑时间戳，单调递增 |
| `kMaxSequenceNum/kZero` | 上界 `maxInt(u64)>>8`（只用 56 位）/零 |
| `Kind` | `set=1, merge=2, del=4, singledel=5, rangedel=6, deletesized=7` |
| `trailer_len = 8` | trailer 固定 8 字节 LE |
| `InternalKey{user_key, seq, kind}` | owned 结构，`encode/decode/compare/visible` |
| `Chain{merges, base, deleted, terminated}` | 一层内攒出的版本链段，merges  newest-first、切片借用 |

复杂度：`packTrailer/unpackTrailer/compare/compareEncoded` 全是 O(key_len) 字节比较 + 常数位运算；`visible(seq<=snapshot)` O(1)。

## 4 源码实现

- `src/kv/keys.zig: SequenceNum / kMaxSequenceNum / kZeroSequenceNum / kMaxVisibleSeq`：时间类型与哨兵，快照默认 `kMaxSequenceNum` 即“看到一切”。
- `src/kv/keys.zig: Kind`：`pub const Kind = enum(u8) { set=1, merge=2, del=4, ... _, pub fn fromInt }`，非穷举，未知值落 `._`。
- `src/kv/keys.zig: trailer_len`：`pub const trailer_len: usize = 8;`。
- `src/kv/keys.zig: packTrailer/unpackTrailer/encodeTrailer`：`packTrailer(seq,kind)=(seq<<8)|kind`，`unpackTrailer` 反之（低 8 位是 kind）。
- `src/kv/keys.zig: InternalKey`：`init/deinit/clone/encodedLen/encode/decode/decodeBorrowed/compare/compareEncoded/visible` 全套；`compare` 先 `compareUser`，seq 大者排前（`lt`），kind 大者排前。
- `src/kv/keys.zig: Chain`：`merges: ArrayList([]const u8)`（borrowed operand，newest-first）+ `base/deleted/terminated`；点查把各层 Chain newest-level-first 折叠，merge-only 段继续下探，SET/DEL 终结。

## 5 在本仓库的演进

- `68f5aed` first commit：新建 `src/kv/keys.zig`（约 200 行），定下 trailer 编码与 `user asc, seq desc` 全序，配套单测 `trailer pack/unpack`、`ordering: user asc, seq desc`、`encode/decode roundtrip`。
- `e4c6e03`：`src/kv/keys.zig` 仅 1 行级改动（`--stat` 显示 `src/kv/keys.zig | 1 +`），主改动在上层 DeleteSized 接线——说明编码层已稳定。
- `7a4bcbe` style pass：`src/kv/keys.zig` 补文档与 exhaustive switch 相关小改（`5 ++++-`）。
- `f74f507` security hardening：rangedel replay + overflow-safe parsing（`src/kv/batch.zig/sstable.zig` 大改，`--stat` 共 10+ 文件），内部键的比较/可见性语义是这次修复的判定基准。
- `ab92fea` consistency pass：`src/kv/keys.zig | 4 ----` 删死代码，语义不变。
- 以符号名为准：若行号对不上，直接搜 `packTrailer`、`InternalKey.compare`、`Chain`。

## 6 动手玩

实验 1——邮戳倒序（单测 2 分钟）：

```sh
zig test src/root.zig --test-filter "internal key ordering"
```

看 `foo@10 < foo@9` 的断言；改个 seq 再跑，确认顺序翻转。

实验 2——编解码往返（参考 `docs/17 Lab1`）：

```sh
zig test src/root.zig --test-filter "trailer pack"
zig test src/root.zig --test-filter "encode/decode roundtrip"
```

思考：`decodeBorrowed` 为什么不分配？迭代器热路径省了什么？

实验 3——可见性时光机：

```zig
// memtable 实验：set(1)+delete(3)，snapshot=1 vs 99
// get(k,1) → base；get(k,99) → null
// 背后就是 InternalKey.visible: seq <= snapshot
```

## 7 自测3问

1. 同 user key 的两个版本谁排前面？为什么？
   <details><summary>答案</summary>seq 大的排前面（compare 里 seq 大返回 lt）。这样一次定位就拿到最新可见版，旧版自然跟在后面。</details>

2. DEL 是怎么存的？value 里有东西吗？
   <details><summary>答案</summary>DEL 是 kind 不同的内部键，value 存空。种类在键里，不在值里——查 `memtable.put` 注释。</details>

3. `Chain.terminated=false` 意味着什么？调用方还要干嘛？
   <details><summary>答案</summary>本层只有 MERGE 配料、没见到 SET/DEL 锅底/盖帽，未终结。调用方必须继续去更深层找。</details>

## 8 误区与扩展

- 误区 1：“seq 是墙钟时间”→ 纠正：是 DB 分配的逻辑序号，单调递增即可，与系统时间无关。
- 误区 2：“kind 小的排前面”→ 纠正：kind 也是**降序**（大者在前），看 `compare` 最后三行。
- 误区 3：“Chain 拥有数据”→ 纠正：`merges/base` 全是 borrowed 切片，层存储释放前不得用，迭代器 `init` 会 dupe。
- 下一步：读 `docs/01-内部键-时间邮戳.md` → `docs/16-概念地基`（序/MVCC 节）→ `.commit/f74f507-security-hardening.md` 看 rangedel 重放根因。
