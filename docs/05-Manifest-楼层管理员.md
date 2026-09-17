# Manifest：七层楼的管理员

> 源码：`src/kv/manifest.zig:1-396`，`num_levels=7`（`src/kv/manifest.zig:12`），
> `FileMeta`（`src/kv/manifest.zig:43-76`），版本名 `FormatMajorVersion`（`src/kv/manifest.zig:15-40`）
> 学习目标：说清L0可重叠/L1+不重叠、CURRENT指针、三种compaction风格。

## 开场：商场楼层导览图

> 你进商场先看导览图：“女装3楼A区- F区，美食B1”。Manifest就是这张图+CURRENT小箭头
> “你在看第7版”。L0是促销花车（可乱摆可重叠），L1-L6是正式货架（每层不重叠）。
>
> 人话一句话：**Manifest是楼层图，CURRENT是“当前看这张”的手指。**

## 生动比喻

Manifest 是图书馆的**楼层总图 + 资产台账**，记着每本书在几楼、书脊范围（smallest→largest）、
多少页（size）、时间跨度（seq 范围）。外加一个 `CURRENT` 小纸条指着“当前哪版总图有效”。
DB 启动先读它，崩溃后靠它 + WAL 重建黑板。

```
CURRENT  →  "MANIFEST-000007"
MANIFEST-000007:
  version { level0: [#12 [a..m], #13 [k..z]],  // L0 可重叠!
            level1: [#09 [a..f], #10 [g..z]],  // L1+ 互不重叠且有序
            ...
            level6: [...] }
  format: FormatFlushableIngest (13)
  next_file_num, last_seq ...
```

持久化策略（文件头 `src/kv/manifest.zig:1-4`）：**全量快照 + 原子替换**，
每次写新 MANIFEST 文件再改 CURRENT 指向。简单、crash-safe，代价是文件数多时重写成本高 ——
本移植刻意选简单正确。

## FileMeta：每本书的身份证

```zig
// src/kv/manifest.zig:43-50
pub const FileMeta = struct {
    file_num: u64,
    size: u64,
    smallest_enc: []u8, // owned 内部键编码
    largest_enc: []u8,
    smallest_seq: u64,
    largest_seq: u64,
};
```

- `overlapsUser`（`src/kv/manifest.zig:79`）：只看用户 key 判交叠（seq 忽略）。
  L1+ 要求同层文件互不交叠，`checkLevels` 就查这个，交叠了就是腐败。
- flush 产物进 L0（允许重叠），compaction 把重叠理顺搬下去。

## 七层怎么搬？三种风格

`CompactionStyle`（`src/kv/options.zig:25-29`）：

| 风格 | 比喻 | 行为 |
|---|---|---|
| `leveled`（默认） | 整理癖馆员 | L0 满 4 本 → 逐层归并，保持 L1+ 有序不重叠 |
| `universal` | 攒一波大扫除 | 等一堆文件攒齐，一次全并成一个大文件，写放大低、空间放大高 |
| `fifo` | 自动碎纸机 | 超 `fifo_max_files/max_bytes` 就删最老的文件（TTL 场景），不归并 |

阈值都在 `Options` 里：`l0_compaction_threshold=4`、`l0_stop_writes_threshold=12`（写停保护）、
`target_file_size=2MB`（`src/kv/options.zig:33-51`）。

## FormatMajorVersion：装修版本号

```zig
most_compatible=1, versioned=3, set_with_delete=4, range_keys=8,
value_blocks=12, flushable_ingest=13, virtual_sstables=16, columnar_blocks=19
```

单调递增，`DB.formatMajorVersion().name()` 可打印（CLI `check` 即此，`main.zig:206-208`）。
本库默认 `flushable_ingest`。升级只升不降 —— 像装修，砸了承重墙回不去。

## 启动恢复三步

1. 读 `CURRENT` → 读 `MANIFEST` → 重建 `Version{levels}`。
2. 扫 SST 文件，`checkLevels` 可选验货（范围/交叠/条目）。
3. 重放 WAL（`read_only` 模式也重放，保证读到一致视图，但拒绝一切写，`src/kv/options.zig:58-60`）。

## 动手查楼

```sh
furnacedb dump /tmp/demo
# L0 #12 entries=120 bytes=16384 [a..m]
furnacedb verify /tmp/demo
# ok: 7 levels, 5 files, 1024 entries
```

## 记忆口诀 + 自测

> 口诀：**L0花车可重叠，L1以上不交叠；CURRENT手指当前图，换图先写新再指。**
>
> 想象商场重装修：新图画好贴墙上，再把入口箭头拨过去，旧图留着随时回滚——这就是全量快照+原子换指针。

- [ ] L0为啥允许重叠？（答：刚装订还没整理，compaction负责理顺）
- [ ] universal/fifo各像啥店？（答：大扫除一次并/碎纸机删旧）
- [ ] Format只升不降为啥？（答：装修砸承重墙回不去）
