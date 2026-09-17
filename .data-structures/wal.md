# WAL：飞机上的黑匣子

> 一句话：它是掉电后重放的“先记账再干活”日志，像飞机黑匣子只记关键操作，源码在 `src/kv/wal.zig`（`block_size/header_size/RecordType/WalWriter/readRecords`），最早见 `68f5aed`，增量 append/fsync/截断见 `870ba01/f74f507/4db914b`。（行号漂移，以符号名为准）

## 1 生活比喻

饭馆有个铁律：服务员接到点单，先往防油小本上记一笔（WAL），再喊厨房开火。哪怕厨房着火（掉电），小本还在，重开后照本补菜，已确认的单绝不丢。小本的纸是 32KB 一页的方格纸（block），每条记录开头贴 7 字节邮票（header：4B CRC + 2B 长度 + 1B 类型）。一句话写不下就跨页：首页贴 FIRST、中间 MIDDLE、尾页 LAST，一页能装下就 FULL。页尾剩不到 7 字节就空着（补零 trailer），翻页重来。关店（sync）时把本子锁进保险柜（fsync）；早上开店把本子从头念到坏页为止（readRecords），坏页直接撕掉，后面的不要了——宁可少，不可错。

## 2 为什么需要它

不用会怎样？MemTable 在内存里，kill -9 就没了。WAL 让“已确认的写”先落盘：`put` 路径是 `Batch→WAL记账→MemTable上黑板`（`docs/00总览`），恢复时重放 WAL 即重建黑板。对应 commit：`68f5aed` 建 `src/kv/wal.zig`（约 230 行）；`870ba01` 做增量 append（只写 tail，不全量重写）；`f74f507` 加 fsync 原子语义；`4db914b` 做 WAL 截断 sweep（坏尾截断）+ kill-9 loop 实证。

## 3 长什么样

```
block_size=32KB，header_size=7B：crc_masked(4 LE) + len(2 LE) + type(1)
RecordType：zero=0（补零 trailer）/ full=1 / first=2 / middle=3 / last=4
WalWriter{ buf, block_offset, synced_len }：内存攒帧，sync 落盘
读：readRecords(data) → 拼回逻辑记录，坏 CRC/半截即停
```

| 操作 | 代价 | 说明 |
|---|---|---|
| `addRecord` | O(payload) | 跨块自动 FIRST/MIDDLE/LAST 切分 |
| `sync`（增量） | O(tail) | tail positional 写 + fsync；盘尺寸对不上则全量重写修复 |
| `readRecords` | O(file) | 遇坏即停， torn tail 丢弃 |
| 空间 | O(写入量) | 逻辑完备后由 checkpoint/GC 回收（见 manifest/DB） |

## 4 源码实现

- `src/kv/wal.zig: block_size/header_size`：`32*1024` / `7`，文件头注释即 LevelDB/Pebble-compatible 帧格式声明。
- `src/kv/wal.zig: RecordType`：`enum(u8){ zero=0, full=1, first=2, middle=3, last=4 }`。
- `src/kv/wal.zig: WalWriter`：`init/deinit/bytesBuffered/emit/addRecord/sync/reset`；`emit` 算 `crc(type+payload)` 再 mask；`addRecord` 处理 `leftover<header_size` 补零、`avail` 切片、`first/last` 选型。
- `src/kv/wal.zig: sync`：`buf.len==synced_len` 直接返；否则 tail positional 写 + `f.sync`；`stat.size != synced_len`（外部截断/撕裂尾）则全量重写 + sync——增量为主、修复兜底。
- `src/kv/wal.zig: readRecords`：`pub fn readRecords(allocator, data) !ArrayList([]u8)`，块边界零 trailer 跳过，坏 CRC 即停（`docs/17 Lab2` 引用的语义落点）。
- 以符号名为准：搜 `WalWriter.addRecord`、`readRecords`、`synced_len` 即到。

## 5 在本仓库的演进

- `68f5aed`：新建 `src/kv/wal.zig`，帧化 + CRC + 重组一次到位。
- `e4c6e03`：WAL 与 readonly options 接线（`--stat` 主改 `src/kv/db.zig/iterator/batch`，WAL 侧配合）。
- `870ba01`：增量 WAL append（`src/kv/wal.zig | 54 +++---`）：`synced_len` 尾写 + 脏关跟踪，避免每次全量重写。
- `ab92fea`：wal-created 事件接线（`src/kv/events.zig` 精简、`src/kv/db.zig` 37 行），可观测性补齐。
- `f74f507`：fsync/原子语义 hardening（`src/kv/db.zig 149 行` + batch 232 行配合），确认的写必须过 fsync。
- `4db914b`：crash evidence——kill-9 loop + WAL truncation sweep（坏尾截断实证）+ blob GC rerun。

## 6 动手玩

实验 1——撕裂尾（`docs/17 Lab2` 原题）：

```sh
./zig-out/bin/furnacedb put /tmp/ds-wal a 1
./zig-out/bin/furnacedb put /tmp/ds-wal b 2
echo -n "xx" >> /tmp/ds-wal/*.log   # 模拟半截尾
./zig-out/bin/furnacedb get /tmp/ds-wal a   # 仍应为 1
./zig-out/bin/furnacedb verify /tmp/ds-wal
```

实验 2——关 WAL 的代价：`Options{ .disable_wal = true }` 重来一次，kill -9 后 `a` 还在吗？为什么 SST 数据不受影响？

实验 3——读代码：给 `addRecord` 一个 100KB payload，手推它切几个 FIRST/MIDDLE/LAST；再读 `readRecords` 哪里“遇坏即停”。

## 7 自测3问

1. header 7B 里是哪三样？
   <details><summary>答案</summary>masked CRC 4B + 长度 2B + 类型 1B。CRC 覆盖 type+payload，防撕裂与错位。</details>

2. 页尾剩 5 字节写不下 header 怎么办？
   <details><summary>答案</summary>补零 trailer（zero 型），整页放弃，下一页重来。读时跳过零 trailer。</details>

3. `synced_len` 是干嘛的？
   <details><summary>答案</summary>内存 buf 中已落盘的前缀长度。sync 只写 tail；盘尺寸对不上说明外部动过，转全量重写修复。</details>

## 8 误区与扩展

- 误区 1：“WAL 里是 key/value 明文表”→ 纠正：payload 是不透明 batch 编码，WAL 只管帧化+CRC，不管语义。
- 误区 2：“sync=write”→ 纠正：write 进 page cache 不算数，`f.sync`（fsync）后 OS crash 才安全。
- 误区 3：“坏了一条跳过继续”→ 纠正：遇坏即停，后面全不要——日志是前缀有效的。
- 下一步：读 `docs/03-WAL-黑匣子.md` → `.commit/4db914b-crash-evidence.md`（kill-9 loop）→ `.commit/f74f507-security-hardening.md`。
