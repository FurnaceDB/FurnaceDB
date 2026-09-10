# 只读不留指纹：给引擎装上自检仪

> 提交：`b7ec730` —— `src/db.zig`（200行）、`src/metamorphic.zig`（第三种子）。
> 对应需求：堵住只读模式的写副作用，给 LSM 加 Pebble 式自检，并让 ingest 与变异覆盖更诚实。

## 为什么做

上一轮给了 `read_only` 钥匙，却没锁全：`open` 建目录堵住了，`close` 里的 `syncWal/persistManifest/persistKeyspans` 还在偷偷写，等于“挂着请勿打扰还天天换床单”。同时库里没有自检仪——L1+ 重叠、表内乱序、manifest 与内存版本分叉，只能靠外面的人肉 eyeball。ingest 也是黑盒，调一次进了几个文件多少字节全靠猜。变异测试只有两种口味，universal+lz4+blob 这条路长期没人走。不做的话，只读副本不敢上生产，自检缺位会让 corrupt 静默扩散。

## 方案是怎么选出来的

1. **只读靠文件权限/挂载只读实现（毙）**——把责任推给运维，单测都写不了“目录纹丝不动”的断言。一句话：测不了的保证等于没保证。
2. **`checkLevels` 做成外部离线工具（毙）**——要重新 open 解析一遍，还够不着内存里的 `version` 快照。一句话：放着现成的 `getCachedReader` 不用，非要另起炉灶。
3. **ingest 统计走 listener 回调（毙）**——回调是 fire-and-forget，调用方还得自己攒计数。一句话：要的是返回值，不是广播。
4. **采用逻辑守卫+内置自检+返回值统计**：`read_only` 处处 `if` 守住 persist 边，`checkLevels` 直接读缓存校验内存即真相，`ingestWithStats` 前后称重相减，变异加第三种子 `31337` 专跑 universal+lz4+blob。

## 关键机制

比喻：只读守卫像博物馆的“请勿触摸”绳——open 不建馆、close 不拖地；`checkLevels` 像闭馆后的盘点员，逐层看每幅画是否挂正、L1 以上画框是否重叠；`ingestWithStats` 像进货过磅，进出各称一次；新种子像专挑雨天试车的路试员。

代码位置（当前 HEAD 近似行）：

- 只读：`src/db.zig:390`/`src/db.zig:398` 处 open 的两次 `persistManifest` 加 `if (!read_only)`，`src/db.zig:410` 处 `close` 把三件套（syncWal/persistManifest/persistKeyspans）整体包进同一条件，`src/db.zig:449` 的 `checkWritable` 仍是写 API 的总闸。
- 自检：`src/db.zig:2384` 的 `checkLevels` 逐层用 `getCachedReader` 拿表，断言表内 `compareEncoded` 单调、首尾与 `FileMeta` 边界字节相等、L1+ 按 user-key 严格递增，缺文件直接判 `Corruption`；结果是 `src/options.zig:143` 的 `CheckLevelsStats`（levels/files/entries 三数）。
- ingest：`src/db.zig:2496` 的 `ingestWithStats` 在 `ingest` 前后各扫一遍 `numFiles/levelSize` 相减；附带 `estimateDiskUsageByBackingType` 与 `newIndexedBatchWithSize` 两个 Pebble 形状补齐。
- 变异：`src/metamorphic.zig:469` 的 `seed 31337`，固定 universal+lz4+blob+小 memtable 跑 600 步。

## 过程中抓到的 bug

本提交信息未明示具体 bug，推断为主：最像的是“只读 close 仍改 MANIFEST”——`test db read-only leaves directory untouched` 逐字节比对 MANIFEST 并断言新 WAL 不存在，正是为这种副作用回归准备的笼子；其次是自检实现时“边界比较用错序”（internal 序 vs user 序混用会导致 L1+ 误报），以及 ingest 空路径 `files=0` 的边界（所以测试里专门调一次空 ingest 断言零增长）。但这些都是按测试形状的推断，diff 没写复现堆栈，不当实录。

## 验证矩阵

- 新增三笼子：`db read-only leaves directory untouched`（MANIFEST 前后字节相等 + 新 WAL 不存在）、`db checkLevels passes on healthy db`（flush+compact 后三数合理）、`db checkLevels reports corruption`（表中间翻一字节，期望 `Corruption`）。
- 扩展 `db ingest external sst` 断言空 ingest 零增长、`estimateDiskUsageByBackingType ≥ estimateDiskUsage`、`newIndexedBatchWithSize` 可用。
- 新增 `metamorphic seed 31337 (universal+lz4+blob)` 600 步，补上此前只有两种口味的覆盖缺口。
- 本提交信息未明示轮数与工具链，推断为本地 `zig build test` 绿即合入；腐蚀注入只做了单字节翻转一种形状，未做多文件/目录缺失矩阵。

## 诚实声明

- `checkLevels` 是只读安全的，但它读的是缓存后解码视图，若缓存本身被污染，自检也会被蒙蔽；缺文件判腐败是 fail-closed 的选择，误报代价是宁可错杀。
- 只读守卫是逻辑层的，绕开 `DB` 直接写文件的外部进程它管不着；真正的只读挂载仍需运维配合。
- bug 一节多为推断：提交标题只列了四件事，无现象/根因记录；若要补实，需重放 `git show b7ec730` 并故意去掉守卫看测试变红，本篇不编造堆栈。
