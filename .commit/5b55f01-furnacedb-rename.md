# 改名如搬家：pebble-zig → FurnaceDB

> 一句话：给整座图书馆换招牌、换门牌、换暗号，但书（上游 Pebble 的思想）和书架结构一本不动；旧借书证（老数据目录）作废，提前公示。

## 1. 为什么做

项目要以 FurnaceDB 的名字独立往下走。名字散落在构建系统（包名/库名/二进制名）、模块导入名、CLI 用法文案、env 种子、merger 名、blob magic、62 个文件里，零散改一定漏，漏一处就是构建失败或静默行为变化。所以一次彻底改名 + 防回归专项一次做完。

## 2. 方案是怎么选出来的

- **兼容别名（毙）**——`FURNACE_SEED` 优先回退 `PEBBLE_SEED`、merger 双名、`PebbleStateMachine` 别名。好处是平滑，但用户明确选了彻底改名；别名是长期包袱（两套名字进文档，新人困惑），毙掉。
- **只改二进制名、保留库名（毙）**——改一半最省事，但 `import("pebble")` 留着等于没搬完家，grep 永远有尾巴，毙掉。
- **彻底改名（采用）**——新名为主、无回退；指上游 CockroachDB Pebble 的表述（`Mirrors Pebble's …`、`pebble tool db`）一律保留，改掉反而失实。

## 3. 关键机制

像搬家公司贴标签：先分“自家”（本项目）还是“上游”（cockroachdb/pebble），自家全换、上游不动。

- 构建：`build.zig`（库 `furnace`、导入名 `furnace`、二进制 `furnacedb`）+ `build.zig.zon`（`.furnace_db` + **新 fingerprint**，包名一变旧 fingerprint 必报错，zig 会直接告诉你正确值）。
- 状态机：`raft_store.zig:98` 的 `PebbleStateMachine` → `FurnaceStateMachine`，`raft_cluster`/`raft_net`/`hostile_test` 调用点同步。
- 配置/种子：`options.zig:55` + `merger.zig:70` 默认 merger → `furnace.DefaultAppend`；`util.zig:479` env 前缀 → `FURNACE_SEED=`；CI 矩阵同步。
- 磁盘格式：blob magic → `"\x00__furnace_blob1"`（`blob.zig:14`）。旧值 `"\x00__pebble_blob_v1"` 长 17 字节而代码一直按 `magic[0..16]` 取 16 字节用（末尾 `1` 从未生效）；新值恰好 16 字节，`handle_len=44` 不变，还顺手修了这个暗坑。代价：老数据目录不可读，`blob.zig:6-9` 和 README 置顶公示。
- 文档脚本：README（首段重写 + rename note）、`docs/`、`.algorithms/`、`.data-structures/`、`.commit/` 旧文、`crash-loop.sh` 默认 `BIN`、`serve-docs.py` 标题、CI、`junior-backend-guide.html`，共 54 个文件含新标识。

## 4. 过程中抓到的 bug

1. **`build.zig.zon` fingerprint 失效**：现象是 `zig build` 报 `invalid fingerprint ... use this value: 0x64b42a8774b62ef0`；根因是 fingerprint 与包名绑定；修法是按提示更新。改名必踩，已记入本篇。
2. **残留扫描抓到 README:71**：`raft_store/persist` 行还写着 `pebble-backed`，全量大小写 grep 抓到，已修。
3. **`docs/08` magic 引文缺 `\x00`**：写成 16B `"__furnace_blob1"`（实际 15 字符），与 `.data-structures/blob.md:17` 的 `"\x00__furnace_blob1"` 对不上，已补正。

## 5. 验证矩阵

- `zig fmt --check src/ build.zig` ✅（与 CI 同命令）
- `zig build` → 只产出 `zig-out/bin/furnacedb`，顺手删掉残留旧二进制 ✅
- `zig build test` 全绿 ✅，`FURNACE_SEED=1/2/3` 各全绿 ✅，`PEBBLE_SEED=99` 被彻底忽略且测试照过 ✅
- CLI 真机：`put/get/sql/verify` ✅；`crash-loop.sh 3`（随机 kill -9 + batch 前缀性）3/3 ✅
- 改名后 `mv` 目录，`zig build` + `zig build test` 在新路径又跑一遍 ✅

## 6. 诚实声明

- 老 pebble-zig 数据目录**打不开**（blob handle + merger 名变了），这是彻底改名的既定代价，不做迁移工具。
- `.commit/` 旧文里的 pebble 字样是历史记录，机械替换了自家引用，上游讨论原样保留；如介意“重写历史”，可视为本次搬家的一部分。
- git remote 仍指向 `pebble-zig.git`，换仓库名需手动改 remote，本次未动。
