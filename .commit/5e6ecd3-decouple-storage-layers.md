# 解耦存储层：backend 叶子、注册表收敛、compaction 抽取、KvStore 接缝

> 对应提交 `5e6ecd3`。一句话：存储层从“人人都认识具体的 DB”变成“只认识窄接口和叶子类型”， typo 类配置 bug 从静默变成 loud。

## 1. 为什么做

三个症状同时出现，说明不是风格问题而是结构问题：

1. `memtable.zig` 为了一个两变体 enum（`MemtableBackend`）去 `@import("options.zig")`，
   把 `manifest/comparer/compression/events/merger` 全链拖进每个 memtable 消费者的
   传递闭包——底层反向依赖高层，迟早转出循环导入。
2. `merger_name` 打错一个字母，库静默用默认合并算子启动，历史数据的可见值全变，
   还不报错。这是真实 bug 温床，不是假想。
3. `repl_core/chain/primary_backup` 直连 `*db.DB`，复制协议的单测必须落盘开库，
   想 mock 一个内存实现都没插槽。

路线：先切无争议的叶子依赖和纯函数抽取（零行为变化），再引入最小存储接口并
迁移最匹配的消费者（复制协议只需要 point-get + 原子多写），Raft/SQL/txn 留给以后。

## 2. 方案是怎么选出来的

- **MemtableBackend 放哪？** 备选 A：搬进 `memtable.zig`、让 `options` 反向依赖它——
  配置依赖底层具体类型，方向对但 `options` 本就臃肿，不想再加。备选 B（采用）：
  新建无导入的 `backend.zig` 叶子，两边都依赖它。毙掉 A 的理由：叶子文件多 22 行，
  但依赖方向永远 acyclic，可证。
- **typo 回落还是报错？** 备选 A：一刀切改 `resolve` 为严格查找——会打破读老数据的
  兼容语义（故意 fail-open 的设计）。备选 B（采用）：双层设计，`resolve()` 保持
  fail-open（读路径永不崩），`Options.validate()` fail-loud 并在 `DB.open` 首行强制执行。
  毙掉 A 的理由：把兼容性和校验混为一谈。
- **`applyToMemtable` 住哪？** 备选 A：留在 `Batch` 上——容器知道存储，方向错。
  备选 B（采用）：搬进 `MemTable.applyBatch`——store 知道如何 ingest message，
  batch 回归纯 op 容器。备选 C：搬进 `db.zig` 自由函数——也行，但单测就得跟着走，
  不如让它待在行为归属最强的 memtable。
- **KvStore 接口多宽？** 备选 A：完整 DB 表面（快照/迭代器/事务）——vtable 爆炸，
  适配器难写对。备选 B（采用）：只抽象复制协议实际用的 `get + 原子 applyBatch`，
  `Write{key, value?}` 一句话表达 set/del。毙掉 A 的理由：接口应该由消费者需求长出来，
  不是把 DB 照抄一遍。

## 3. 关键机制

比喻：以前是“每个部门都直拨总经理手机”（`@import("db.zig")`），现在复制部门只认
前台总机（`KvStore` 两字指针 + vtable），总经理（DB）和试用期员工（MemStore）都
在总机后面挂分机。

代码位置：

- `src/backend.zig`：`MemtableBackend` 叶子；`src/options.zig:重导出`，
  `src/memtable.zig:11` 改引叶子。
- `src/merger.zig:resolve/tryResolve/assembleDefault`、`src/comparer.zig:resolve/tryResolve`：
  唯一真源，`Options.merger()/comparer()` 只剩一行委托。
- `src/options.zig:validate()` + `src/db.zig:open 首行 try opts.validate()`；
  窄视图 `memtableOptions/compactionOptions/blobOptions/walOptions/cacheOptions`。
- `src/util.zig`：删 `assembleMergeChain` 及其单测（调用方 `memtable.zig:214`、
  `sstable.zig:769` 改直调 `merger.assembleDefault`；单测搬进 `merger.zig`）。
- `src/compaction.zig`：`Entry/BuiltFile/BuildOptions/buildChunkFiles/chunkBounds`
  纯函数，`db.zig` 留别名 + `buildOptsOf` + 三处调用点（`emitCompactionOutputs`、
  `buildPartitionJob`、`emitParallel`）。
- `src/kv.zig`：`KvStore/fromDb/MemStore`；`kv -> db` 单向，`db` 不认识 `kv`，
  环不可能形成。`repl_core.zig` 四函数全切接口，单测改内存 fake 零落盘；
  `chain.zig`/`primary_backup.zig` 调用点包 `kv_mod.fromDb(db)`（`kill` 里局部变量
  恰好也叫 `kv`，import 命名为 `kv_mod` 避开 shadowing）。

## 4. 过程中抓到的 bug

- **现象**：新 `MemStore` 四个单测全 crash，`Segmentation fault at 0xaaaaaaaa`
 （debug 未初始化填充）。
- **根因**：`memApply` 里 `getOrPut` 拿到新槽后，无条件 `free(gop.value_ptr.*)`——
  新槽的 value 指针是 undefined，相当于 free 野指针（`src/kv.zig:memApply` 旧版）。
- **修法**：`found_existing` 分支才 free；新槽分支只 dupe key/value 并加 errdefer
  回滚（key 已入表、value dupe OOM 时摘除条目）；已存在分支先 dupe 后 free，保证
  OOM 不丢老值。
- **复现**：修前 `zig build test` 必现 4 crash；修后 264/264 通过。
  注：这正是本提交要证明的——以前复制逻辑只能跑 DB 集成测试，这种内存 bug 没有
  定向覆盖；切到 `MemStore` 后第一次跑就现形。

另顺手修：`sstable.zig` 单测直引 `zstd.zig` 做 skip 判断，改为走
`compression.Compression.zstd.isSupported()` 门面，生产代码本就只依赖门面。

## 5. 验证矩阵

- `zig build check`：通过。
- `zig build test`：264/264 通过（含新增：merger resolve、assembleDefault、options
  validate/views、compaction chunkBounds/buildChunkFiles、kv adapter/memstore、
  memtable applyBatch）。
- `FURNACE_SEED=3 zig build test`：通过（种子相关路径无 flake）。
- `zig build`：产物正常；`zig fmt --check src/ build.zig`：干净。

## 6. 诚实声明

- **没做的**：`raft_*`（6 文件）、`txn`、`sql_exec` 仍直连 `*db.DB`。`txn` 要快照和
  冲突索引、`sql_exec` 要 schema 扫描，`KvStore` 当前宽度不够——故意不硬塞，等下一次
  按需长接口（候选：`raft_store.FurnaceStateMachine` 最像 `repl_core`，可第二个迁移）。
- **妥协**：`db.zig` 仍 2654 行，GC/版本编排/事务锁还在里面；`memtable -> batch`
  新边（为 `applyBatch` 签名引入）方向是对的（store 认识 message），但边本身还在。
- **不兼容**：删了 `util.assembleMergeChain`、`Batch.applyToMemtable`；`repl_core`
  四函数签名换 `KvStore`（`readLocal` 多 `gpa` 参数）；`DB.open` 遇到未知
  merger/comparer 名现在报错（以前静默回落）——这是修 bug，不是回归。
- **文档债**：`docs/` 里对 `util.assembleMergeChain` 的引用未改（文档不参与编译，
  下次 docs 轮扫时统一改）。
