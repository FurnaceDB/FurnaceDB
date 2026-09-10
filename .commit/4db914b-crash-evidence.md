# 断电也认账：kill-9 循环与三处补强

> 提交：`4db914b` —— 新增 `scripts/crash-loop.sh`（78 行）+CI `crash` 任务，`hostile` 增 WAL 全偏移截断，`db_test` 增 blob GC rerun，`sql_exec` 修列名。
> 对应需求：docs/20 断电一节——此前只有种子与脏水，crash-safety 是论证不是证据。

## 为什么做

再多的单测也只证明“正常跑对”，不断电测试证明不了“死在任意字节也对”。WAL 尾撕裂、整批半落（torn commit）、blob 扫一半被 kill，是用户真会遇到的三种死法。本提交把“随机 kill-9+确定性断言”做成 CI 常驻任务：每次绿都是一次“死过 10 回、次次认账”的证据。顺手收两笔小账：blob GC 的崩溃收敛只有论证无测试，SELECT 列名在裸列+别名之外全报 `?column?`。

## 方案是怎么选出来的

1. **确定性故障注入（在写路径插钩子抛错，毙为主力）**——精准但只杀“想得到的地方”；kill 点的艺术正在于随机。本方案两者都要：钩子级确定性由 WAL 全偏移截断单测承担（逐字节 sweep），进程级随机性由 kill-9 循环承担。
2. **fsync  torture/拔盘实测（毙）**——真实但不可复现、CI 跑不起；kill-9+`verify`+前缀断言是“文件系统诚实、进程随时死”的最小可复现模型， purist 的拔盘留给手工。
3. **只跑一遍“杀完能开”（毙）**——能重开只是第一条；更硬的是批次前缀性（整批在/整批无、半批即挂）与值函数（`v==id*7`），三条同时断言，kill 点才失去藏身之处。
4. **blob GC 靠“扫完即对”（毙）**——改为“重跑收敛”论证：删集只与开始时 mark 有关，kill 只缩短已删前缀，重跑算出同一 live 集收尾；测试跑三连（删→零→零+活数据 intact）锁死。

## 关键机制

- **比喻**：每晚随机拉闸，查三件事：门还打得开吗（`verify` 绿+SELECT 通）、账本有没有撕碎的一页（批次前缀性）、数字有没有写劈叉（值函数）。拉闸时间随机，但查卷标准固定——kill 点无关性。
- **循环脚本**：`scripts/crash-loop.sh:12`（用法头）——40 批×50 行（`v=id*7`）顺序灌，随机 0.05–0.5s 后 `kill -9` 写进程；`awk` 断言“full×k 后接 empty×(n-k)，PARTIAL 即半批，HOLE 即空洞”，`verify` 先行。CI 单独 `crash` 任务跑 10 轮（`.github/workflows/ci.yml:20` 附近）。
- **WAL 截断**：`src/hostile_test.zig:147` 逐偏移截断三记录镜像，任意切口只许是记录前缀（撕裂尾丢弃），永不 panic/泄漏/乱序——确定性 sweep 与随机 kill 互补。
- **blob rerun**：`src/db.zig:2156` 的 `gcBlobs` 删集语义+`test-db-blobgc-rerun-001` 三连跑（删≥1→0→0，`stays`  intact）。
- **列名**：`src/sql_exec.zig:2132` 补裸列分支（别名→`from_col`→裸 `column.name`→`?column?`），`SELECT id, v+1 AS w, 1` 得 `id/w/?column?`。

## 过程中抓到的 bug

1. **列名全掉进 `?column?`**：`out_names` 只认别名与 `from_col`，裸 `SELECT id` 走到 fallback。修法：加 `e.e.column.name` 分支。复现：`SELECT id FROM b` 查 `rs.cols[0].name`，修前 `?column?`、修后 `id`（`src/sql_test.zig` 列名断言锁死）。
2. **WAL 尾撕裂的“全偏移”曾只扫对齐点**：只在记录边界切，等于没测 kill 落字节中间。修法：`cut` 逐字节从 0 到全长全扫，期望“前缀或空”，`readRecords` 只许 OOM 失败（fail-closed，不静默截断）。
3. **blob GC 论证无锚**：此前“重跑收敛”是注释里的英文段落，无测试能掐住“live 永不进删集”。修法：doomed 双键独立 blob 文件+live 后刷，compact 后三连 `gcBlobs`，删集与活读双断言。

## 验证矩阵

- 本地：`./scripts/crash-loop.sh 10`（随机 kill 点×10，verify+前缀+值函数全过）；`hostile wal truncation` 全偏移单测；blob rerun 三连单测；列名单测。
- CI：新增 `crash` 任务（`zig build` 后跑 10 轮），与主测、chaos 矩阵并列；docs/20 口诀加“断电看前缀”一环，自测题可手跑。
- 负路径：PARTIAL/HOLE/非数字行/越界 id/重复 id 任一出现即 `CRASH-TEST FAIL` 非零退出，CI 红。

## 诚实声明

- 模型假设文件系统诚实（写落盘即有序可见）：测的是进程崩溃，不是 OS/盘撒谎；`fsync` 策略、目录项持久化不在本轮断言。
- kill 只杀写进程的“灌数段”，不杀 compaction/GC 中途（那是下一轮：GC rerun 已论证+单测，compaction 中杀的端到端循环还没写）。
- 列名修复只覆盖裸列，别名表达式、函数、`*` 展开的命名规则仍是最小集，复杂查询的列名别当 API 依赖。
