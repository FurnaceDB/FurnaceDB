# 单步成员变更：conf 日志、选民表、快照携带、传输同步

> 提交：`3b8f473` —— 8 文件，+1566 −93。对应计划 P0-1（分布式 P0 第二项）：
> 集群不再静态，`add/remove` 作为复制日志提交，所有节点（含重启、快照追赶）
> 收敛到同一份选民表。
> 前序：`fba38b9`（准入）、`62ab5c5`（墙钟）、`984b230`（发送背压）、`dd23013`（epoch）。

## 为什么做

此前 `peers` 是 `Node.open` 传入的静态数组，运行期不可变：扩节点只能停机改配置重启，且没有任何机制保证所有节点对"谁是集群成员"达成一致。分布式 P0 清单里这是第一项，也是唯一一项会**改状态机之外持久状态**的改动——选民的权威副本必须落盘、必须随快照走、必须在重启后覆盖开机参数，否则一次成员变更后重启就分叉。

选型上跟随 Raft 论文的单步变更（etcd 早期方案）：一次一个 voter 增删，conf 条目和普通日志一起复制，提交后生效。联合共识（joint consensus）能连做变更，但复杂度（双多数、双配置持久化、快照要带两份）远超 P0 收益；单步的"连续变更必然多数重叠"已保证进度，够用且可证明。

## 方案是怎么选出来的

1. **静态配置 + 人工滚动重启（毙）**——不改代码也能扩，但重启窗口内新旧配置并存，选举多数不一致就可能双主；且"当前成员"没有权威副本，运维口口相传。P0 要的正是消除这类隐式状态。
2. **联合共识一次到位（缓）**——正确性最强，但要双配置持久化、双多数提交、快照携带两份选民、`voters_index` 变两套。P0-1 的目标是"能安全增删"，不是"能连删三个"；先把单步做扎实（持久化、快照、传输、重启全覆盖），联合共识作为后续独立项。
3. **单步变更 + 选民表落盘 + 快照携带（采用）**——`voter_addrs` 成为成员唯一事实源，`peers`/`isVoter`/`majority` 全部派生；`voters_index` 让快照与日志条目可以比较新旧，安装快照时只进不退。

## 关键机制

- **数据模型**：`types.ConfChange{op, node, addr}`，`Entry` 增加 `conf` 臂（与 `command` 互斥，`validate` 在追加/解码边界检查）；wire `version=2` 在 append 条目里带 conf，snapshot 消息新增 `voters + voters_index`；持久化新增 `voters` 键（`voters_index u64 + count + {id,addr}`）与 conf 日志行（`term ++ 0xFF ++ payload`，0xFF 是保留首字节，用户命令在准入处已被拒，旧行逐字节兼容）。
- **应用语义**：`applyConfChange` 在**每个节点**的同一日志位置执行（确定性收敛），只改 Raft 自己的成员表 + 落盘，绝不进用户状态机；先落 `voters` 再动 leader 跟踪（崩溃窗口恢复出权威选民表，其余重建）；`index <= voters_index` 幂等短路，专治"快照已带来更新配置、随后又重放旧 conf 条目"的回退。
- **单调性**：`voters_index` 随快照安装可取更大值；`applyConfChange` 只增不减，保证快照与日志混用时的成员单调。
- **安全门**：非选民（被移除/未准入）不竞选、不投票——follower 与 candidate 两条计时路径都查 `isVoter`，`checkElectionWon` 也查（被移除者可能在任期里攒到旧多数选票）；leader 移除自己后立即退位，`abortPending` 让在途客户端可见失败，不再触碰已析构的 leader 角色。
- **传输同步**：`NetNode.syncMembership` 每泵按 `voters_index` 变化触发（非每泵全量），`peers_mu` 保证拨号轮次看地图稳定（拨号器持锁一整轮，泵侧 `tryLock` 失败即推迟到下一泵，绝不阻塞心跳路径）；新增选民从其 conf 地址解析 `ip:port` 建 Peer + sender 线程，移除则关队列、join sender、shutdown 套接字、从表里摘除；地址解析失败 warn + 计数，绝不让复制停滞。
- **进度播种**：leader 应用新增选民后，其 progress 从日志 base 起（base=0 时从 1），保证补全历史；已有 peer 的 progress 绝不清零重发（会拖垮提交中位数）。快照路径优先用镜像自带的选民集，老镜像（无选民段）退回 leader 当前集合。

## 过程中抓到的 bug

新测试第一次跑就炸出四只，全是"静默降级"型：

1. **`splice` 只复制 command**（`raft_log.zig`）——follower 收到的 conf 条目被写成 noop：leader 应用了成员变更、follower 从未应用。是 conf 集群测试"节点 4 永远不是选民"的根因。修法：整条目 `clone`（含 conf），并补 `log splice deep-copies conf entries` 单测。
2. **`Node.open` 重放同样只复制 command**——重启节点丢弃已持久化的 conf 条目并泄漏其解码内存（测试分配器直接报 leak + 栈定位）。同修法，`defer` 也改成 `Entry.deinit`（此前只释放 command）。
3. **`snapshot_inflight` 只写不超时**——快照消息一旦丢失/被隔离丢弃，inflight 标记永不清除，该 peer 被永久卡死（此前的快照测试靠隔离节点的选举重置 progress 才幸免）。新增 `snapshot_retry_ms`（测试配置 200ms，生产默认 30s）重发；接收端重复安装幂等。
4. **应用期自移除后仍访问 leader 角色**——`advanceCommit` 里应用"移除自己"的 conf 条目会退位，返回后 `onLeaderMessage` 继续 `advanceReads`/`replicateTo` 就打到 inactive union。三处响应路径加 `if (self.role != .leader) return;`；同时把 `appendAndReplicate`/`appendConfEntry` 拆成"只追加"、由调用方**先登记 pending 再推进提交**——单节点/已够多数的同步提交不会在客户端应答登记前就完成，自移除时客户端拿到可见 abort 而非静默挂起。

另外顺手修了 `clusterSize()`：非选民节点不再把自己算进多数（`peers.len + isVoter(self)`），否则加入中的节点会虚报集群大小、污染 `waitApplied` 的多数参考。

## 验证矩阵

- `zig build check`、`zig fmt --check src/ build.zig`：全绿。
- `zig build test`：全绿（含新增 4 个 sim 场景 + 2 个 net 场景 + log/persist 单测）。
- `FURNACE_SEED=1..6 zig build test`：6 轮全绿（成员变更路径带随机选举时序）。
- `BIN=./zig-out/bin/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh 10`：10 轮全过（ReleaseSafe 构建，conf 持久化改动不碰 SQL 写路径）。
- 测试零 `warn+` 输出：未解析地址的 warn 路径在测试中不可达（初始 peer 由传输表提供，conf 地址均可解析），全量运行无 warning 打印。

## 诚实声明

- **单步而非联合共识**：连续 `add` 之间必须等前一个 conf 条目应用（`ConfChangeInFlight` 拒绝），不能流水线变更；联合共识留作后续。
- **被移除节点可能学不到自己被移除**：移除提交后 leader 立刻停止复制，commit_index 不再流向它——它可能永远停在自己的旧配置上。安全性无碍（任何已应用移除的选民日志都更长，标准 up-to-dateness 规则会拒它的所有拉票），但它在运行中会不断 bump 任期骚扰集群。运维必须下线被移除节点；这一点写进了 `isVoter` 文档与测试注释。
- **地址不校验语义**：conf 地址对共识层是 opaque 文本（`ip:port`），只有传输层解析；解析失败 warn + 计数，条目照样提交。客户端层（P0-2）应在提议前校验，避免"提交成功但永远拉不起来"。
- **测试端口串行**：net 成员测试占用 `test_port_base+201..` 段，仍须串行跑（既有约束）。
- 本地/单机模式与 CLI 尚无 `add/remove` 动词（P0-2 客户端协议的一部分），目前仅测试与库接口可达。
