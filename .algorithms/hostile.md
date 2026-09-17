# 脏水 fuzzing：恶意输入电池（hostile）

> 一句话：解决“解析器遇到坏人怎么办”——像给水管灌脏水：全偏移截断、尾赃、坏版本、恶意长度全灌一遍，只能 `Corruption` 不能 panic；源码 `src/hostile_test.zig` 电池 + `src/kv/util.zig:decodeUvarint/checkedSlice`，两真 bug 见 `104d6f2`，电池见 `496680d`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

新水管（解码器）验收不能只放清水：老师傅端来“脏水桶”——泥沙（尾赃字节）、石块（坏版本号）、高压水枪（恶意长度 4GB）、锯短的水管（全偏移截断）。合格水管的表现：脏水来了吐出来（返回 `Corruption`），绝不爆管（panic）、绝不错把脏水当清水喝（静默错）、绝不漏水（泄漏）。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不灌脏水 | 后果 | commit |
|---|---|---|
| varint 无界 | 十字节延续 panic（真 bug 1） | `104d6f2` 修 `decodeUvarint`，第 11 字节即 Overflow |
| open 失败泄漏 | 脏 SST 让 `open` 半路返回却不释 image（真 bug 2，约 490 行级） | `104d6f2` 修 `TableReader.open` 清理 |
| 只测合法输入 | SQL/WAL/压缩上线即被脏文件打 panic | `496680d` hostile battery 随 SQL 落地，`4db914b` 补截断 sweep |

## 3 怎么做（步骤 + 图 + 代价表）

电池四象限：

```
1. 全偏移截断: for off in 0..len: open(data[0..off]) 必须 Ok截断/Corruption，不 panic
2. 尾赃: 合法后 append 1B/1KB，应 Corruption（尾多一字节即腐）
3. 坏版本/tag/枚举: 改 version/ctype/kind，应 Corruption
4. 恶意长度: 改 len=num_restarts/块长为 U32_MAX，应 Corruption（溢出安全）
```

```zig
// 伪代码（以 hostile_test.zig 为准）
for (off in 0..buf.len) {
  _ = parse(buf[0..off]) catch |e| assert(e==Corruption or truncated-ok);
}
```

| 对象 | 灌法 | 期望 |
|---|---|---|
| WAL | 逐字节截 + 改 CRC/type | 截断丢尾或 Corruption |
| SST | 截 footer/index/block + 改 restart/varint | Corruption |
| varint | 10×0x80 延续 + 第 11 字节 | Overflow/Corruption |
| 压缩包 | 截半 + 改长度 | Corruption |
| SQL/TCP | 超长/坏 tag | Corruption/协议断连 |

成本：毫秒~秒级，CI 每轮跑，300 轮混合变异（`104d6f2`）。

## 4 源码实现（以符号名为准）

- `src/hostile_test.zig`（约 310 行初版，后续追加）：WAL/SST/压缩/SQL 电池入口。
- `src/kv/util.zig:decodeUvarint/checkedSlice/crc32c`：变长与边界总闸；`src/kv/sstable.zig` 块/footer 解析全 `mul/add/cast + rangeIn`。
- `src/kv/wal.zig:readRecords` 脏即停；`src/raft/raft_codec.zig:decode` 坏版本/尾长即腐；`src/sql_*` 脏输入即 `Corruption`/语法错，不 panic。
- 修复点：`TableReader.open` 失败路径释放 file image；`decodeUvarint` 十字节后仍有延续即错。

## 5 在本仓库的演进（git show 核实）

- `f74f507` security hardening…：先全链溢出安全 + Corruption 收窄。
- `104d6f2` seed sweep + hostile-input battery…：电池落地 + 修 2 真 bug + CI seed 矩阵。
- `496680d` SQL layer…：SQL 层自带 hostile battery（词法/语法/执行脏输入）。
- `4db914b` crash evidence…：WAL 截断 sweep + blob GC 重跑固化。
- `c64527f` on-demand…：懒解码器同样过电池（`hostile_test` 小改适配）。
- `9308f35` UNIQUE…：索引 DDL 脏输入同样 fail-closed。

## 6 动手玩（3 个实验）

1. 跑电池：
```sh
zig test src/hostile_test.zig
zig test src/kv/sstable.zig -- --test-filter corrupt
```

2. 手灌脏水（思路）：
```sh
# 用 python 截 SST/WAL 文件中间某处，重开 verify，应 Corruption/截断而非 panic
zig build
./zig-out/bin/furnacedb verify /tmp/demo; echo $?
```

3. 看两真 bug 修复：
```sh
git show 104d6f2 -- src/kv/util.zig src/kv/sstable.zig | head -n 120
```

## 7 自测 3 问（含答案）

1. 问：为什么截断测试要“全偏移”而不是抽几个点？
答：撕裂可发生在任意字节。抽查会漏“恰好截在长度头中间”这种最毒的点。

2. 问：`Corruption` 和 `panic` 本质区别？
答：`Corruption` 是可处理的预期错误（调用方可截断/报错）；panic 是程序员认错（直接崩）。脏输入永远只配前者。

3. 问：修了 bug 为什么还要留电池？
答：防回归。解析器一改就可能重犯，电池是永久看门狗。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“fuzz 就是随机跑”：错。本仓是确定性电池 + seed 矩阵，可复现；随机只是种子来源。
- 误解“覆盖率高就安全”：错。合法覆盖 100% 也测不到恶意长度，须专项脏水。
- 误解“泄漏是小事”：错。`open` 泄漏在长服务里是 OOM 前兆，hostile 必须带泄漏检查（`zig build test` 即查）。
- 读什么：`docs/20-种子与恶意输入.md`、`.commit/104d6f2-hostile-battery.md`、AFL/libFuzzer 文档、Zig `std.testing` 泄漏检查说明。
