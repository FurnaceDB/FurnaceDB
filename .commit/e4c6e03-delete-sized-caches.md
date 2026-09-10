# 补齐 Pebble 形状：墓碑、范围压、迭代器与缓存一次接线

> 提交：`e4c6e03` —— `src/db.zig`（635行重排）、`src/batch.zig`、`src/iterator.zig`、`src/blob.zig`、`src/util.zig` 等11文件。
> 对应需求：补上首版缺的 Pebble API 形状（DeleteSized/范围压/迭代器与批量读、WAL 与只读选项），并把块与 blob 缓存真正接线。

## 为什么做

首版基座能跑，但 Pebble 味不够正：缺 `DeleteSized` 这种带 advisory 大小的墓碑，`compact` 只能全量蛮干，迭代器缺 `first/last/seekLT/clone/setBounds`，`Batch` 自己不可读，WAL 没有 `disable_wal/wal_dir` 旋钮，只读 open 还会顺手建目录。更亏的是 `BlockCache` 和 blob 压缩早就写了却没接线——读表每次都走磁盘，blob 大值每次都重解。不做的话，上层事务、备份、只读副本全会被这些小缺口卡住，这一轮就是“把欠的接口债一次还清”。

## 方案是怎么选出来的

1. **`DeleteSized` 复用普通 DEL 不存 size（毙）**——省一个 varint 没错，但 WAL 里丢了调用方给的体积提示，以后 GC 启发式想用都没米下锅。一句话：省一个字段，堵死一条优化路。
2. **范围压做成“全量压再过滤”（毙）**——实现最省事，可不重叠的文件也被搬一遍，range-compact 的语义就只剩样子。一句话：打着范围的旗号干全量的活，测得出，藏不住。
3. **迭代器做活视图、bounds 可放宽（毙）**——要跟踪 memtable/SST 增量， detached 快照的简单性全丢。一句话：为一个很少用的放宽语义，把最常用的快照隔离搞复杂，不值。
4. **块缓存存解码后条目（毙，本轮暂缓）**——键要改成 `(file,offset)`，失效和内存核算三件套全来。这轮只缓存原始表字节（`sst-{n}`），用完即解码不留共享状态。一句话：先证明 raw 缓存不够快，再动解码缓存。

## 关键机制

比喻：这轮像给餐馆补“外卖单、包间帘、后门钥匙和 Rolls 冰柜”。`DeleteSized` 是备注了“这桌剩菜很大”的撤菜牌；范围压是“只收拾 A–C 桌，别动 M 桌”；迭代器新 API 是服务员终于会“报头桌、报尾桌、往前找一桌、复印一份菜单”；WAL/只读选项是“可关小黑板、可把小黑板挂隔壁屋、可挂请勿打扰牌”；块缓存是冰柜，同一道菜第二次不用回菜场。

代码位置（当前 HEAD 近似行）：

- 新墓碑 `src/batch.zig:141` 的 `deleteSized` 经 `extra` 存 size，WAL 编解码在 `src/batch.zig:270`/`src/batch.zig:314` 按 `isTombstone` 分流（`src/batch.zig:18`），读链在 `src/iterator.zig` 与 `src/db.zig:744` 处把 `.deletesized` 当终结墓碑处理。
- 范围压统一漏斗是 `src/db.zig:2058` 的 `compactLevelInner` + `src/db.zig:1767` 的 `collectCompactionKept`（`fileInRange` 先筛，overlap 再并入 target 层），输出分区走 `src/db.zig:1980` 的 `emitPartitioned`，对外是 `src/db.zig:1676` 的 `compact` 与 `src/db.zig:2111` 的 `compactLevelRange`。
- 迭代器 `src/iterator.zig:270` 的 `seekLT` 二分找严格前驱，`src/iterator.zig:286`/`src/iterator.zig:292` 的 `first/last` 是 Pebble 式布尔定位，`src/iterator.zig:303` 的 `clone` 深拷，`src/iterator.zig:330` 的 `setBounds` 只收紧不过滤回吐；批量自读是 `src/batch.zig:210` 的 `iter`（非 indexed 报 `NotIndexed`）。
- WAL/只读：`src/options.zig:33` 的 `disable_wal/wal_dir/read_only`，`src/db.zig:449` 的 `checkWritable` 是唯一写门卫，`src/db.zig:225` 的 open 在只读时不建目录，`src/db.zig:996` 处 `sst-{d}` 键穿 `BlockCache`，`src/util.zig:286` 的 `remove` 供 `evictCaches` 删表时清缓存；blob 记录加 codec 字节并按 `blob_compression` 存，读时再解。

## 过程中抓到的 bug

本提交信息未明示具体 bug，推断为主：从新增测试反推，至少抓过“`BlockCache` 有插入无删除”（删表后仍命中僵尸字节，所以补了 `remove` 与 `test block cache remove`）、“普通 DEL 分支漏了 `deletesized`”（迭代器/GC 把 sized 墓碑当普通版本放过，所以读链与 `gcGroupNoSnaps` 处同步加分支）、“只读 open 副作用建目录”（所以 `open` 加 `read_only` 守卫）。但 diff 本身没写现象与堆栈，以上是按测试形状的合理推断，不当实录，边界见诚实声明。

## 验证矩阵

- 新增单测即证据：`batch deletesized roundtrip`、`batch iter over own ops`（含 `NotIndexed` 负路径）、`iterator first/last/seekLT/clone`、`iterator setBounds tightens`、`db deletesized hides key and survives flush`（flush+compact 后仍隐藏，且 merge 后仍遮蔽）、`db block cache serves repeat reads`（断言 hit/miss 各≥1）、`db blob compression roundtrip`、`db ranged compact touches only overlap`、`db read-only rejects writes`。
- README 同步加“Scope notes（honest deltas）”，把格式不互通、固定 merge、detached 迭代器、单线程同步等边界一次性写进文档，属文档即测试的一部分。
- 本提交信息未明示轮数/双工具链/ReleaseSafe，推断沿用 `zig build test` 本地绿即合入，未跑后来的种子扫荡矩阵。

## 诚实声明

- `DeleteSized` 的 size 只进 WAL 做 advisory 记录，GC 启发式没用它；README 已明说。
- 块缓存的是原始表字节，不是解码块；热点 key 重复点查仍重复解块，留给后来的解码块缓存。
- 迭代器是构造时 detached 快照，`setBounds` 只收紧，被滤掉的键要不回来；这是设计不是 bug。
- bug 一节多为推断：提交信息只有一句话标题，若需实证请按 `git show e4c6e03` 逐个 hunks 重放，本篇不虚构崩溃堆栈。
