# 确定性模拟 + 混沌测试：导演排练法

> 一句话：解决“分布式 bug 靠运气复现”——像导演喊卡：seed 定剧本、kill/partition 演灾难、收敛+metrics 验结局；源码 `src/kv/util.zig:testSeed` + `src/raft/raft_cluster.zig:Cluster.tick/tickN` + 各 `*_test` 收敛断言，`testSeed` 走 `/proc/self/environ`，混沌见 `d5c22dd/aab5739`，多种子见 `104d6f2`，墙钟化见 `62ab5c5`。
> 行号漂移，以符号名为准。

## 1 生活比喻（故事化开场）

拍灾难片不用等真地震：导演（testSeed）定好今天剧本号 `seed`，场记（`Cluster.tick`）一格一格放戏：

- “3 号机杀青（kill）！”“网线剪断（partition）！”“5 秒后复活（restart）！”
- 场记的“一格”是**逻辑毫秒**：`tick` 每次把时钟推 `tick_ms`，节点用墙钟毫秒死线（`tick(now_ms)` + `election_timeout_ms`）做判断——沙盘与真网共用同一套时间语义，只是钟不同。
- 演完必须大团圆（收敛：选出 leader、已提交全 apply），票房会计（`RaftMetrics` 各轴：选举/心跳/append/快照/apply/读/abort/去重计数）对账。
- 同一个 seed 重演 100 遍，结局一模一样——这就是确定性模拟。

## 2 为什么需要它（不做会怎样，对应 commit）

| 不做 | 后果 | commit |
|---|---|---|
| 随机无 seed | 失败不可复现，修完不知真好 | `104d6f2` seed1..6 矩阵 + `testSeed` 读环境 |
| 只测 happy path | kill/分区一来就脑裂/丢确认 | `d5c22dd` seeded kill/restart/partition 三件套 |
| 只断言“没 panic” | 活锁/不收敛漏网 | `d5c22dd` 收敛 + metrics 各轴断言 |
| 计时按“拍数” | 慢机器拍长漂移，选举/心跳失真 | `62ab5c5` 墙钟毫秒死线（`tick(now_ms)`） |
| 复制层不混沌 | 主备 receipts 在故障后撒谎 | `aab5739` receipts survive faults |

## 3 怎么做（步骤 + 图 + 代价表）

```
seed = testSeed(io,gpa) // /proc/self/environ 取 TEST_SEED，无则随机并打印
rng = Seeded(seed)
剧本: for i in 0..N: op = rng.pick(kill/restart/partition/heal/propose)
  → Cluster.tickN(k) → 断言: leader 存在? committed 全 apply? receipts 诚实?
收敛: heal 全网 → tickN(足够轮) → 全节点一致
```

metrics（以符号名为准，见 `RaftMetrics`）：选主发起/当选、心跳/append/快照发送、快照安装、apply、读服务、客户端 abort、请求去重计数——混沌前后对账，异常波动即 fail。

| 手段 | 成本 | 抓什么 |
|---|---|---|
| seeded 单测 | 秒级 | 逻辑分支 |
| chaos tick 沙盘 | 秒~分钟 | 选主/复制/分区 |
| kill-9 loop 脚本 | 分钟级 | 真 crash 前缀性 |
| 脏水 hostile | 秒级 | 解析边界（见 hostile 篇） |

## 4 源码实现（以符号名为准）

- `src/kv/util.zig:testSeed`（约 468，走 `/proc/self/environ` 取 seed，可复现）。
- `src/raft/raft_cluster.zig:Cluster.tick/tickN/runUntilLeader/raftMetrics`（逻辑钟 `now_ms += tick_ms`，与节点的 `tick(now_ms)` 墙钟死线共用一套判断）；`src/raft/raft_node.zig:RaftMetrics/addInto`。
- `src/replication/replication.zig` 与 `src/replication/primary_backup.zig` 混沌：`tickN` 驱动 + `lag/receipts` 断言；`src/hostile_test.zig` 脏水电池；`.github/workflows/ci.yml` 多 seed 矩阵。
- 剧本位置：`src/raft/raft_cluster.zig` 内 chaos 用例、`src/replication/replication.zig` 内 fault 用例（以 `test "` 名检索为准）。

## 5 在本仓库的演进（git show 核实）

- `6dddbe5` raft consensus…：先有确定性沙盘 `tick`。
- `d5c22dd` raft chaos test…：seeded kill/restart/partition + 收敛 + metrics。
- `680e19e` primary-backup…：复制层角色/延迟可测。
- `aab5739` replication chaos test…：receipts 在故障后仍诚实。
- `104d6f2` seed sweep + hostile…：seed1..6 + CI 矩阵 + 脏水。
- `4db914b` crash evidence…：真 kill-9 loop 把模拟结论落到真进程。
- `62ab5c5` wall-clock timing…：沙盘改逻辑毫秒 + 节点墙钟死线；`waitApplied` 改成“leader 当前配置的多数”，修掉对成员变更后失效的计数。
- `984b230` send queues…：真网路径加背压后，混沌/真网测试仍需在线（慢对端不拖 pump）。
- `3b8f473` membership…：混沌剧本之外新增成员变更场景（加入/移除/快照追赶）。
- `ca2d80d` client protocol…：客户端端口上线后，真网 e2e 多了一条“带重试语义”的验证路径。

## 6 动手玩（3 个实验）

1. 定 seed 复跑：
```sh
TEST_SEED=1 zig test src/raft/raft_cluster.zig
TEST_SEED=2 zig test src/replication/replication.zig
```

2. 矩阵全跑：
```sh
for s in 1 2 3 4 5 6; do TEST_SEED=$s zig test src/raft/raft_cluster.zig || echo "seed $s FAIL"; done
```

3. 真故障：
```sh
zig build
BIN=./zig-out/bin/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 2
```

## 7 自测 4 问（含答案）

1. 问：确定性模拟和真网测试是替代关系吗？
答：互补。沙盘抓逻辑（快、可复现），真网（`raft_net`）抓 socket/超时/背压。

2. 问：为什么 metrics 也要断言？
答：只断言“活着”会漏活锁/频繁重选。计数对账能发现“能收敛但代价离谱”。

3. 问：seed 从哪来？
答：`testSeed` 读 `/proc/self/environ` 的 TEST_SEED；CI 矩阵 provides 1..6，本地无则随机并打印，失败时用打印值重放。

4. 问：为什么把“拍数计时”换成墙钟毫秒？
答：拍数语义依赖 pump 节奏，机器慢/负载高时“拍长”不均，选举超时与心跳间隔实际漂移；`tick(now_ms)` 把判断标准统一到毫秒，沙盘喂逻辑毫秒、真网喂墙钟，同一套代码两种钟。

## 8 误区与扩展（3 误解纠正 + 读什么）

- 误解“混沌就是随机杀”：错。无 seed、无收敛、无 metrics 的杀只是破坏，不是测试。
- 误解“本地过了=CI 过了”：错。seed 矩阵+双工具链+ReleaseSafe 才会暴露平台相关 flaky。
- 误解“partition 愈合就自动好”：错。要验 committed 全 apply + receipts 不撒谎，否则是“假愈合”。
- 读什么：`docs/20-种子与恶意输入.md`、`docs/13-Raft深水区-日志与沙盘.md`、FoundationDB 确定性模拟论文、`.commit/d5c22dd-raft-chaos.md`、`.commit/aab5739-replication-chaos.md`、`.commit/62ab5c5-wall-clock-timing.md`。
