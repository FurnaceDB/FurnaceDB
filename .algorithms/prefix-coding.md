# 前缀压缩编码：restart + varint（省纸术）

> 一句话：解决“有序 key 存全字太浪费”——像记名单只写与上行的不同处，每 16 行重写一行全名；源码 `src/kv/sstable.zig:restart_interval=16` + `src/kv/util.zig:encodeUvarint/decodeUvarint/checkedSlice`，修复见 `104d6f2`、`f74f507`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

班级名单全是 `zhangsan001…zhangsan999`，笨办法每行抄全名。新办法：第一行抄全名，之后只写“与上一行相同几字 + 剩下几字 + 值多长”。每 16 行（`restart_interval=16`）重抄一次全名插个书签（restart 点）。查 `zhangsan500` 先跳书签再顺序比几行，不用从头翻。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 存全 key | SSTable 膨胀数倍，磁盘/缓存全浪费 | `68f5aed` 即带前缀压缩地基 |
| 无 restart | 查 key 要从块头顺序解到尾，O(n) | `restart_interval=16` 折中 |
| varint 无界/溢出 | 恶意长度导致 panic/越界读 | `104d6f2` 修十字节延续 panic、`f74f507` 溢出安全解析 |
| 越界不 fail-closed | 脏水可让解码器读出块外 | `f74f507` 全链 `checkedSlice + Corruption` |

## 3 怎么做（步骤 + 图 + 代价表）

块内每条记录：

```
[shared:varint][non_shared:varint][value_len:varint][key_suffix][value]
shared = 与上条 key 公共前缀长
```

restart 表在块尾：

```
[records...][restart_offsets: u32×N][num_restarts: u32]
每 16 条记一个 offsets[i] = 第 i*16 条起始
```

读：二分 restart → 定位起始行 → 顺序重建 key 最多 16 步。

```
key0 = "apple01" (restart0)
key1 = shared=6 "02" → "apple02"
...
key16 = 全名 (restart1)
```

| 项 | 取值/复杂度 |
|---|---|
| `restart_interval` | 16（源码常量） |
| 点查块内 | O(log R + 16)，R=restart 数 |
| 压缩率 | 有序前缀越长越赚，随机 key 几乎不赚 |
| varint | 小数 1B，大数多B，最大 10B（u64），第 11 字节永不存在 |
| 恶意输入 | 任何越界/溢出 → `error.Corruption`，永不 panic |

## 4 源码实现（以符号名为准）

- `src/kv/sstable.zig`：`restart_interval`（约 17）、`TableBuilder.flushBlock`（约 305，`block_entries % restart_interval==0` 记点）、块解析（约 121–143，`mul/add/cast` 全溢出检查）、`TableReader.open/ensureEntries/get`。
- `src/kv/util.zig`：`encodeUvarint`（约 12）、`varintLen`（约 22）、`DecodeResult`（约 33）、`checkedSlice`（约 37）、`decodeUvarint`（约 47，注释“第 11 字节永不存在→Overflow”）。
- `src/kv/keys.zig:InternalKey.encode/decodeBorrowed`：内部键（用户 key + seq + kind）同样走 varint/定长混合，解失败即腐败。

## 5 在本仓库的演进（git show 核实）

- `68f5aed` first commit：SSTable + 前缀压缩初版。
- `7a4bcbe` zig-0.16 style pass：kind 穷举，编码分支收紧。
- `f74f507` security hardening…：块解析加 `mul/add/cast` 溢出检查 + `rangeIn` 边界。
- `104d6f2` seed sweep + hostile…：修 varint 十字节延续 panic + `open` 泄漏；单测 `sstable corrupt restart count is Corruption not panic`。
- `c64527f` on-demand…：懒读仍复用同一块解码器，restart 逻辑不变。
- `e4c6e03` cover…：补 DeleteSized 等 kind，编码要兼容新 kind。

## 6 动手玩（3 个实验）

1. 看 16 的威力：
```sh
zig test src/kv/sstable.zig
# 搜 restart 相关用例，改 restart_interval=4/64 对比体积（仅实验分支）
```

2. 脏 restart 必须是 Corruption：
```sh
zig test src/kv/sstable.zig -- --test-filter corrupt
zig test src/hostile_test.zig
```

3. 手算 varint：
```sh
zig test src/kv/util.zig
# encode 0/127/128/300，看 varintLen 1/1/2/2
```

## 7 自测 3 问（含答案）

1. 问：restart 稀了/密了会怎样？
答：稀则省空间但查慢（顺序重建步多）；密则查快但表大。16 是经验折中。

2. 问：varint 为什么最多 10 字节？
答：u64 最多 64 位，每字节 7 位有效载荷，⌈64/7⌉=10。第 11 字节出现即恶意，直接 Overflow/Corruption。

3. 问：`shared > 上条 len` 会怎样？
答：直接 `error.Corruption`，不 clamp、不容忍（容忍会掩盖脏水）。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“前缀压缩是通用压缩”：错。它只吃有序前缀红利，随机 key 还得靠 Snappy/Zstd（见 compression 篇）。
- 误解“restart 是索引”：不全对。它是块内粗索引，文件级索引另有 `TableReader.index`。
- 误解“varint 总是更小”：错。大数 varint 反而比定长大，key 的 seq 等固定 8B 就不用 varint。
- 读什么：`docs/04-SSTable-压缩饼干.md`、LevelDB block 格式文档、`.commit/104d6f2-hostile-battery.md`、`.commit/f74f507-security-hardening.md`。
