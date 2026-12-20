# 算法与数据结构手册整体翻新：让 42 篇都改说 Rust，而且更好读

> 提交：`0e7a0db` —— `.algorithms/` 19 篇（18 篇算法 + README 地图）与
> `.data-structures/` 23 篇（22 篇结构 + README 地图）整体重写/调整；未改业务代码与测试。

## 为什么做

Rust 移植（`fbaf754`）与后续修复（`c2c5a15`、`6a0ad94`、`807fb27`）完成后，源码、CLI、
构建命令和若干边界语义都已变化，但 `.algorithms/` 与 `.data-structures/` 仍停留在 Zig 时代：

- 主源码路径几乎全是 `src/**/*.zig`，命令是 `zig test`/`zig build`，Cargo/CLI 读者对不上号；
- 少数描述与 Rust 实现不一致：例如旧文写 `TableReader` 有两槽 scratch 环、`decode_block`
  按 restart offset 跳读；实际 Rust file-backed `TableReader` 按需解码当前块，`BlockCache`
  缓存的是文件镜像字节；
- Raft 移除节点行为刚在 `807fb27` 强化（忽略非本地选民 Campaign、投票检查候选人身份），
  旧文“被移除节点安全性无碍”的表述已过时；
- 两篇 README 地图仍以 Zig 文件/零点 Zig 命令为坐标，缺少一眼看清 crate 边界、常用
  `cargo` 验证命令、真实测试名和 Rust 演进链的导览。

用户要求“进一步完善调整 `.algorithms` 和 `.data-structures` 整体所有文件，生动形象、
完整完善”，因此这次不是局部修字，而是把所有 42 篇按统一标准整体翻新。

## 方案是怎么选出来的

1. **全仓 `sed` 把 `src/kv/foo.zig` 替换成 `crates/.../foo.rs`（弃）** —— 只能换壳，
   会把旧的 Zig 概念（两槽 scratch、`ensureEntries` 快捷路径、旧提交叙事）原样搬进 Rust
   文档，符号名拼错、命令跑不通，读者更困惑。
2. **保留旧文、只在每篇顶部加“迁移说明”横幅（弃）** —— 42 篇变成“正文说 Zig、横幅说别信”，
   既割裂又浪费已有的比喻/自测结构；用户要的是完整完善，不是补丁说明。
3. **彻底改写成 API reference 词典（弃）** —— 会丢掉原手册最有价值的“生活比喻 + 图 +
   自测 + 误区”教学结构，不利于初学者，也不是 `.algorithms/.data-structures` 的定位。
4. **采用：保持 8 节教学骨架，整体就地重写为 Rust 版** —— 每篇统一 8 节，重画
   ASCII 图，重写比喻、源码实现、演进、实验命令、自测与误区；两篇 README 重做地图、
   三条学习路线与常用命令；所有源码引用改为 `crates/furnacedb-<crate>/src/<file>.rs:符号`
   并逐个对照本仓库 Rust 代码/测试核实。

## 关键机制

- **两篇新地图**：
  - `.algorithms/README.md`：先给七 crate 城市角色表，再给 18 条机制的“输入→输出 /
    复杂度 / 核心 Rust 源码 / 关键演进”总表；三条学习路线（单机引擎、分布式、正确性
    与测试工程）都配可直接复制的 `cargo`/CLI 命令；末尾一页纸总览把写入/读取/恢复/
    分布式/查询串成七层图书馆全景。
  - `.data-structures/README.md`：22 件零件总表带“生活原型”列与建议批次；给出 30 秒
    ASCII 装配图、三条路线（应试速通、内核进阶、分布式与查询）、固定 8 节阅读法、
    Rust 路径与测试命令约定。
- **40 篇正文统一模板**：`# 生动标题：副标题` + 一句话摘要 → 生活比喻 → 为什么需要它
  → 长什么样/怎么做（ASCII 图 + 表 + 复杂度）→ 源码实现（Rust 类型/方法/所有权/
  `Result`/错误不变量）→ 在本仓库的演进 → 动手玩（真实可跑 Cargo/CLI 命令 + 小实验）
  → 自测（答案用 `<details>` 折叠）→ 误区与扩展（纠正 + 相对链接）。
- **Rust 事实核对**：各篇按真实模块重写，如 `furnacedb-kv` 的 `DB`/`TableBuilder`/
  `TableReader`/`BlockIterator`/`LazyIterator`/`MergeIter`/`FileRoller`，`furnacedb-vec`
  的 `encode/decode_view/train/assign/nearest_lists`，`furnacedb-txn` 的消费式
  `Txn::commit(self)` 与 `Drop` 回滚，`furnacedb-sql` 的枚举 AST 与
  `DB::commit_txn` 原子校验，`furnacedb-raft` 的 `Node`/`RaftLog`/`NetCluster`，以及
  `furnacedb-replication` 的 `Journal`/`Ring`/`hints`。实验命令均改为
  `cargo test -p <crate> --lib <真实测试名>`、`./target/release/furnacedb ...`、
  `FURNACE_SEED=1..6 cargo test --workspace`、`scripts/crash-loop.sh` 等。
- **历史与现状分层**：第 5 节保留“原始 Zig 设计/设计手记”作为来源，再列 Rust 完整移植
  `fbaf754`、PR #1 安全补齐 `c2c5a15`、回环测试稳定 `6a0ad94`、Raft 成员/快照修复
  `807fb27` 等主线可见提交；旧提交只在 `.commit/` 中确有对应手记时引用，避免读者在
  `main` 上查不到。
- **交叉引用**：所有相对链接（同目录、`../.algorithms/`、`../.data-structures/`、
  `../docs/`、`../.commit/`）都由脚本验证存在；旧 `docs/` 故事版与 `.commit/` 设计手记
  保持原貌作为历史资料。

## 过程中抓到/修复的 bug（文档漂移与事实错误）

- **`TableReader` 两槽 scratch 环神话**：旧文多处写点查“最多解两块、两槽 scratch 环”；
  Rust 版并未实现 scratch 环，`BlockCache` 缓存文件镜像字节，点查按需解码当前块。
  相关 `lsm-path`、`ondemand-read`、`sstable`、`block-cache`、`compaction` 等篇已按源码改写。
- **WAL 帧头字段顺序写反**：实际头是 `[masked_crc u32][len u16][type u8]`，恢复只保留完整
  前缀；已在 `wal`/`wal-recovery`/`crc` 等篇修正。
- **Raft 被移除节点描述过时**：旧文说移除节点“安全性无碍”；`807fb27` 后 Rust
  `Node::on_message` 在 term 处理前忽略非本地选民的 `Campaign`，投票 grant 还检查候选人
  属于本地 `voter_addrs`，并补单测 `voter_ignores_campaign_from_removed_node`；`raft`、
  `raft-log`、`raft-persist`、`raft-aux` 等相关段落同步更新。
- **不可达/错位提交 hash**：旧草稿引用 PR 分支内部提交 `824c2ae`/`f3d56a3`、已关闭 Go
  分支的 `17995da` 以及未合并的 Zig PR #1 提交 `ad3115d`/`ba6c237`，在 `main` 上无法查到；
  已改为主线可见的 `6a0ad94`（回环测试稳定）、`c2c5a15`（PR #1 Rust 安全补齐）、
  `fbaf754`（完整 Rust 移植）或历史 `.commit/` 中确有记录的旧提交。
- **索引口径漂移**：旧 README 还写“Zig 验证命令/三条路线里全是 zig test”；已更新为 Cargo
  workspace、438 测试基线、`FURNACE_SEED=1..6`、crash-loop 10/10 与 rustdoc 检查命令。
- **删除测试名猜测**：新文档中每个 `cargo test ... <name>` 均先从源码/测试列表核对，避免
  给读者复制即报 “0 tests” 的命令。

## 验证矩阵

- **结构审计**（脚本对 42 个文件）：40/40 正文具备 8 个编号章节、ASCII 图、Markdown 表、
  代码块、Rust crate 路径与 `<details>` 折叠答案；40/40 代码围栏成对闭合；无 `zig test`/
  `zig build` 命令；`src/*.zig` 仅留在标明“原始设计/历史对照”的演进段落中（8 处）。
- **链接审计**：40 篇正文共 189 个相对 `.md` 链接全部存在（0 死链）；两篇 README 的
  18/22 个篇目与扩展链接全部可达。
- **提交引用审计**：文档中的短 hash 要么是 `main` 祖先，要么在当前仓库 `.commit/` 中有
  对应设计手记；不可达的 PR 分支内部提交/已关闭 Go 分支提交已清理为 `6a0ad94`、
  `c2c5a15`、`fbaf754` 或历史手记可查的旧提交。
- **体量**：两目录合计从 3984 行扩展到 6417 行（`.algorithms/` 2893 行、19 篇；`.data-structures/` 3524 行、23 篇）；40 篇正文普遍 123–184 行，两篇地图 100–106 行。
- **事实核对**：子任务作者对照 Rust 源码/测试逐篇修订并抽查运行了相关 `cargo test` 定向
  用例；主线基线 `cargo test --workspace` 438 passed、release 438 passed、
  `FURNACE_SEED=1..6` 各 438/438、`scripts/crash-loop.sh 10` 10/10、fmt/clippy/rustdoc
  均通过（本次仅文档改动，不改代码与测试）。

## 诚实声明

- 本次仅改 `.algorithms/` 与 `.data-structures/` 下 42 个 Markdown 文件，不改 Rust 源码、
  测试、CI 或旧 `docs/`/`.commit/` 历史文档；历史 Zig/Go 设计手记保留原貌，其桥梁由新
  文档的第 5 节完成。
- `.algorithms/.data-structures` 是教学与排障地图，不是形式化规范；源码与测试仍是唯一
  事实来源，行号不写入正文，符号重命名后请按 `crate/路径:符号` 搜索。
- 文档中的测试名字来自当前主线测试代码；后续增删测试时请同步更新对应的“动手玩”命令。
- 旧的 `.commit/` 手记仍可能提及 Zig 路径；它们是历史档案，本次未改动。
