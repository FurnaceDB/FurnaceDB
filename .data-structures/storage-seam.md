# 存储缝合层：VFS 与文件名与配置与窄接口

> 一句话：它是“换盘不换脑”的虚拟文件层（VFS）+ “见名知义”的文件名分类（filenames）+ “全库旋钮”的配置事件表（Options/Events）+ “复制只认三招”的窄接口与分页游标（KvStore/scanPage），像万能插座+档案袋标签+总闸+三孔插头，源码在 `src/kv/vfs.zig`（`VFS/MemFS`）+ `src/kv/filenames.zig`（`FileType/ParsedFile`）+ `src/kv/options.zig`（`Options/WriteOptions/CompactionStyle`）+ `src/kv/events.zig`（`EventListener`）+ `src/kv/backend.zig`（`MemtableBackend`）+ `src/kv/kv.zig`（`KvStore/scanPage`）。（行号漂移，以符号名为准）

## 1 生活比喻

装修队要同时干工地（disk）与样板间（mem）：电钻只认万能插座（VFS），不问电从哪来；档案袋印“MANIFEST/CURRENT/SST/BLOB/LOG”标签（filenames），见名即知用途；总闸贴满旋钮（Options：内存表后端、压缩风格、缓存容量、Blob 阈值），另有质检员随身（Events：flush/compaction/WAL 回调）；复制层只认三孔插头（KvStore：get/apply/scan/scanPage），换后端不用重学——分页取（`scanPage(prefix,after,limit)`）即“一次拿一页，拿完给书签，下次从书签后拿”。

## 2 为什么需要它

没有 VFS，单测必落盘（慢 + 脏盘）；没有文件名分类，`ls` 即开盲盒（误删 MANIFEST 即丢库）；没有集中 Options，旋钮散落各模块（调优无门）；没有窄接口，复制/Raft 直连 `DB`（换后端即重写）。对应 commit：`68f5aed` 地基三件套，`5e6ecd3` 存储分层解耦，`c6d50a5/db978fd` 分页缝合（`scanPage` 驱动分页搬家）。

## 3 长什么样

```
VFS{ disk | mem(MemFS{files,dirs}) }
FileType{ manifest, current, wal_log, sstable, options, unknown }
Options{ memtable, compaction{style}, blob, wal, cache, comparer, merger }
EventListener{ on_flush, on_compaction, on_wal, on_manifest } // 全可空
MemtableBackend{ skiplist | rbtree }
KvStore{ get, apply, scan, scanPage(prefix,after,limit) }
```

| 操作 | 语义 | 代价 |
|---|---|---|
| `readFile` | 恒返回调用者分配器拷贝（防错配 free） | O(n) 拷贝 |
| `parseFile` | 纯函数分类，未知→unknown 永不失败 | O(len) |
| `validate` | 未知 merger/comparer 大声失败 | O(1) |
| `scanPage(limit==0)` | 调用方 bug，`BadLimit` loud | O(1) 判 |
| `scanPage` 正常 | 前缀 + 起始后 + 条数，升序 owned 切片 | O(页) 返回；瞬时内存以 `DB.newIter` 为准 |

不变量：`deleteTree` 严格 `path+"/"` 边界；`scanPage` 游标指“最后拿走”（非看过），`next==null` 才停（见 ring 篇 Q6）。

## 4 源码实现

- `src/kv/vfs.zig: VFS/MemFS`：disk 走 `std.Io`，mem 走 HashMap；`readFile` 恒拷贝拥有权规则。
- `src/kv/filenames.zig: FileType/ParsedFile/format/parse`：纯函数分类格式化，`docs/11` 有对照表。
- `src/kv/options.zig: Options.validate/forTests/comparer()`：`validate` 拦未知 merger/comparer；`forTests` 缩阈值加速单测；`CompactionStyle{leveled, universal, fifo}` 三风格。
- `src/kv/events.zig: EventListener.noop`：全可空回调束，默认全忽略。
- `src/kv/backend.zig: MemtableBackend`：叶子枚举解耦 memtable 与 options 依赖。
- `src/kv/kv.zig: KvStore/scanPage/dbScanPage/memScanPage`：依赖倒置窄接口 + 双后端分页（`BadLimit` + 升序 + 有界返回），`ring.collectHandoffKeysPaged` 即其最大客户。
- 以符号名为准：搜 `VFS`、`FileType`、`Options.validate`、`KvStore.scanPage` 即到。

## 5 在本仓库的演进

- `68f5aed` 地基：VFS/filenames/Options 随 LSM 一起出生。
- `5e6ecd3` 解耦存储层：`kv.zig` 窄接口切断复制直连 DB，`MemStore` 让复制单测零落盘。
- `c6d50a5/db978fd` 分页缝合：`scanPage` 入存储缝，分页搬家（游标 + 预算 + 驱动）落地。
- `538d059` 模块化 Options：调用点视图化，改配置不再牵全库重编。
- 以 git 为准：`git show 5e6ecd3 --stat` 看解耦清单。

## 6 动手玩

实验 1——内存缝：`MemFS` 跑全套 put/scanPage，不落盘；切 `DiskVFS` 重跑结果一致。

实验 2——文件名分类：`parse("000123.sst")==sstable`，`parse("xxx")==unknown` 永不抛错。

实验 3——分页续扫：`scanPage("b/",null,2)` → `scanPage("b/",p1末key,2)`，`limit=0` 必 `BadLimit`。

## 7 自测3问

1. `readFile` 为什么恒拷贝？
   <details><summary>答案</summary>防分配器错配 free（堆 corrupt）——一次 memcpy 换内存安全，便宜。</details>

2. 窄接口为什么只有四招？
   <details><summary>答案</summary>复制真正需要的就四招：点读、原子写、前缀扫、分页扫。口越窄，后端越多（DB/Mem/未来远端）越好换。</details>

3. 分页游标为什么指“拿走”非“看过”？
   <details><summary>答案</summary>limit 会在页中途截断：指看过则未拿的匹配 key 被永久跳过（静默漏迁）。指拿走则下页重看，不重不漏。</details>

## 8 误区与扩展

- 误区 1：“VFS 只是测试玩具”→ 纠正：它是生产 disk 与测试 mem 的同一插座，`crash-loop` 与混沌矩阵全靠它可重复。
- 误区 2：“文件名随便起”→ 纠正：类型即 GC/恢复/删文件的路由依据，错名即错命。
- 误区 3：“分页返回空即到头”→ 纠正：空页只说明本页没拿到（全被过滤），停机条件是 `next==null`。
- 下一步：读 `.data-structures/manifest.md`（文件名消费侧）→ `.algorithms/ring-vnode.md`（分页最大客户）→ `docs/10-工具箱-旋钮与质检员.md` → `docs/11-边角关键-印章耳朵与缓存.md`。
