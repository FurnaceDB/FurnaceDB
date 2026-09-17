# WAL：飞机的黑匣子

> 源码：`src/kv/wal.zig:1-295`，帧格式头注释 `src/kv/wal.zig:1-4`，增量 sync `src/kv/wal.zig:95-121`
> 学习目标：画出7字节帧头、讲清分片与截断、说出sync增量原理。

## 开场：停电的外卖店

> 台风天停电了！小黑板上的20单全没了，老板娘却不慌——她每接一单就先撕张小票
> 塞进铁盒（WAL），来电后把小票重打一遍黑板，20单全回来。
> 小票怎么防撕烂、找零怎么只记增量？这就是本章的全部。
>
> 人话一句话：**WAL是先记小票再炒菜，停电靠小票回血。**

## 生动比喻

MemTable 是小黑板，停电就没。WAL（Write-Ahead Log）就是**先记小票再上菜**：
每个写操作先变成一条“逻辑记录”（一个 Batch 的编码），帧化后追加到日志文件，
`sync`（fsync）落盘才算数。重启时把小票重放一遍，黑板就回来了。

```
Batch编码 (opaque payload)
   │
   ▼ addRecord (src/kv/wal.zig:67-93)
32KB大箱子(block)装小包裹:
  [header7B|crc|len|type|payload] [header|payload] ... [零填充 trailer]
   │  type: FULL / FIRST+MIDDLE*+LAST (跨箱分片)
   ▼ sync (src/kv/wal.zig:99-121)
positional尾写 + fsync; 磁盘对不上号就全量重写 (torn tail自愈)
   ▼ 重启
readFileRecords → readRecords 重组 → 重放进MemTable
```

## 帧格式：7字节快递面单

`block_size = 32KB`（`src/kv/wal.zig:10`），`header_size = 7`（`src/kv/wal.zig:12`）：

```
header = crc_masked(4B LE) ++ len(2B LE) ++ type(1B)
type: 0=ZERO(填充) 1=FULL 2=FIRST 3=MIDDLE 4=LAST
```

- 小记录 → 一个 `FULL` 搞定。
- 大记录（>32KB，比如测试里 `2*block+123` 字节，`src/kv/wal.zig:235-250`）→ 切成 `FIRST/MIDDLE/LAST`。
- 块尾剩 `<7B` → 填 0，下块重来（`src/kv/wal.zig:73-77`）。
- CRC = `crc32c(type字节 ++ payload)` 再 mask（`src/kv/wal.zig:166-168`）。校验不过 → **停**（像 Pebble 一样截断，后面的当没写过）。

读侧（`readRecords`，`src/kv/wal.zig:132-204`）：按块边界跳 trailer 零、`ZERO` 跳块、
坏 CRC 截断、孤儿 `MIDDLE/LAST` 丢弃、`torn write`（len 越界）截断。条条都是 crash 一线换来的教训。

## sync：增量尾写

```zig
// src/kv/wal.zig:99-121
sync():
  if (buf.len == synced_len) return; // 无新货, 直接回
  tail = buf[synced_len..];
  打开文件; if (磁盘size != synced_len) → 全量重写 (被截断/撕裂过);
  else writePositionalAll(tail, synced_len) + fsync;
  synced_len = buf.len;
```

- 两次 `sync` 之间只写增量（测试断言 `size2 == buf.len` 且 `> size1`，`src/kv/wal.zig:278-286`）。
- 无新记录的 `sync` 是 no-op（`src/kv/wal.zig:287-289`）。
- 文件名按 `log_num` 取，`DB` 切换 MemTable 时切新 WAL，`wal_dir` 可把日志单独放一块盘（`src/kv/options.zig:54-57`）。

## 动手玩

```zig
var w = WalWriter.init(gpa);
defer w.deinit();
try w.addRecord("hello");
try w.addRecord("world-123");
try w.sync(io, dir, "000001.log");
var recs = try readFileRecords(gpa, io, dir, "000001.log");
defer freeRecords(gpa, &recs); // payload + 列表一起 free, src/kv/wal.zig:217-220
```

## 什么时候会丢数据？

| 配置 | 语义 |
|---|---|
| 默认 `sync=true` | 每次写都 fsync，掉电不丢已确认的写 |
| `WriteOptions{sync=false}` | 只进内存缓冲，掉电丢尾巴，跑得快 |
| `Options.disable_wal=true` | 完全不写 WAL，重启丢未 flush 的，SST 不受影响 |

记住：WAL 只保“黑板上的菜”，装订成书（flush）的就不靠它了。

## 记忆口诀 + 自测

> 口诀：**大箱装小包，半截就丢掉；CRC是封条，sync只写新尾巴。**
>
> 想象32KB纸箱装小票：小票小→一张FULL搞定；小票比箱大→撕成FIRST/MIDDLE/LAST；
> 箱尾剩不到7字节→填零换新箱；封条（CRC）对不上→整箱及以后全不要（截断）。

- [ ] 块尾剩5字节咋办？（答：填0，下块重来）
- [ ] CRC坏了是重试还是截断？（答：截断，像Pebble一样，后面的当没写过）
- [ ] 第二次sync为啥只写尾巴？（答：synced_len记住进度，磁盘对不上才全量重写）
