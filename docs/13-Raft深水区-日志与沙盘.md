# Raft 深水区：日志、信封、保险柜与沙盘

> 源码：`src/raft/raft_types.zig:62` 行，`src/raft/raft_message.zig:229` 行，`src/raft/raft_log.zig:197` 行，
> `src/raft/raft_persist.zig:306` 行，`src/raft/raft_store.zig:386` 行，`src/raft/raft_cluster.zig:1061` 行，
> 大脑 `src/raft/raft_node.zig:981` 行（`Config` 在 `src/raft/raft_node.zig:42-49`）

## 开场：账本与沙盘推演

> 流水账只记“第几页谁写的啥”（index/term/command），对账跳过相同前缀、分叉截尾重接、
> 已提交页一字不改；沙盘（cluster）像军棋推演：kill馆长、隔分区、掉队收整柜，全是可重现剧本。
>
> 人话一句话：**账本管顺序，沙盘管演习，保险柜（persist）管失忆。**

## 1. 户口本：types（`src/raft/raft_types.zig:7-31`）

```zig
NodeID = u64;            // 1..N 是馆员, 0 = local_client (本地客, 不是馆)
Term = u64;              // 任期, 单调递增, 0 = 選前
Index = u64;             // log位置, 1-based, 0 = 空/无
ReadSequence = u64;      // ReadIndex 序号
RequestID = u64;         // 计数器 (toydb用UUID, 沙盘计数器够了)
Entry{ index, term, command: ?[]u8 } // command=null 是选上馆长后的 noop
```

`Entry.clone/deinit`（`src/raft/raft_types.zig:34-45`）深拷贝/释放 —— log 里全是 owned，
splice 进来的先 dupe，截掉的逐个 deinit，谁也别想借指针偷懒。

## 2. 信封：message（`src/raft/raft_message.zig:1-12,23-80`）

```zig
Envelope{ from, to, term, message } // 发件人把所有权交给transport, 收件人负责deinit
Request = read([]u8) | write([]u8) | status
  // read 只问馆长不记账; write 要过半记账; status 要馆长名片
  // ClientRequest 带 reply_to (0=本地客); 转发者改写成自己id + 登记, 答案直达
Response = read([]u8) | write([]u8) | status(Status) | err(ClientError)
ClientError = abort (任期变了请重试) | not_leader (我不是馆长也不知道谁是)
Status{ leader, term, commit_index, applied_index }
Message = RequestVote / AppendEntries / Heartbeat / Snapshot{...} / ...
```

- **无序列化**：in-process 直接 move 所有权（注释第一句）。上真网时这里是第一个要动的地方。
- **exactly-once 本地完成**：转发者改 `reply_to` + 跟踪，未登记的回信丢弃（originator 必有 abort/重试路）。
- **新增 snapshot 系消息**：toydb 没有，我们加的（log 有界的前提）。

## 3. 流水账：log（`src/raft/raft_log.zig:16-131`）

```
base_index/base_term ｜ entries[0].index == base_index+1 ... lastIndex
                     ｜ commit_index (过半抄好的水位, 只进不退)
0 = 空. has(0,_) 恒 true (null index 永远匹配, 选举比较用)
```

- `append(term, cmd)`（`src/raft/raft_log.zig:63-70`）：`idx = lastIndex+1`，dupe 入账。
- `commit(i)`（`src/raft/raft_log.zig:73-77`）：只进不退，entry 必须存在（debug assert）。
- `splice(first, incoming)`（`src/raft/raft_log.zig:83-115`）：馆长来对账 —— 跳过相同前缀，
  分叉处截尾重接。铁律三条（assert 锁死）：首 index 必须挨着 log、term 不倒退 vs base、
  **已提交的绝不替换**（内容逐字节 assert 相等）。
- `compact(last, term)`（`src/raft/raft_log.zig:119-131`）：快照后丢弃前缀，base 前移，
  `get(<=base)` 返回 null，`has(base, base_term)` 仍 true（选举比较不断）。
- 不变量（文件头 `src/raft/raft_log.zig:3-7`）：连续、term 非减、不超当前 term、已提交不截断。
  持久化不在这，在 `persist` —— 本类型只管内存像。

单测即文档（`src/raft/raft_log.zig:134-197`）：append/get/has、splice 换尾、compact 移 base，
`commit` 幂等不回退。

## 4. 保险柜：persist（`src/raft/raft_persist.zig`）

`term/vote/log` 存进 **furnace 自家的保留前缀**（普通 key 碰不到）。
崩溃重启三步：读保留前缀 → 重建 term/vote/log → 重放未 apply 的。
保留前缀 + furnace 自身 WAL = 双保险：Raft 的 durability 继承 furnace 的 fsync。

## 5. 书架：store（`src/raft/raft_store.zig`）

KV 状态机：`apply(Entry)` → `furnace put/del`（`command` 是编码后的 batch），
`read(cmd)` 供 ReadIndex 查询，`takeSnapshot` 整柜复印（owned 字节），
`installSnapshot` 整柜替换。apply 必须**确定性** —— 同 log 同书架，否则分叉。

## 6. 大脑：node 三态机（`src/raft/raft_node.zig`）

```
Follower{ leader, leader_seen, election_timeout, forwarded }
  │ 超时(10..20tick随机)无心跳 → Candidate
Candidate{ votes, elapsed, timeout }
  │ 过半 → Leader (先记一条 noop, 确立任期)
  │ 同term见真馆长claim → 退回Follower (step down, 不panic!)
  │ 同term见拉票 → fast-deny (票已给自己, 不可能再许)
Leader{ Progress[match/next], read序列 }
  │ 每4 tick heartbeat; AppendEntries 带 prevLog校验
  │ 客户端 read → ReadIndex (确认仍是馆长再答, 线性一致)
  │ apply炸 → applied照样进, 回 abort (StateMachine契约 src/raft/raft_node.zig:55-62)
```

inbox/outbox 是手递手队列，harness 抽走投递 —— node 本体无时钟、无网络，
`tick()` 推进一步。这是确定性的根。

## 7. 沙盘：cluster（`src/raft/raft_cluster.zig`）

`Cluster.open(gpa, io, base, 3, cfg, seed)` 起 3 馆同目录不同前缀。
剧本（单测即剧本）：选举→复制→提交→应用；kill 馆长→重选→老馆长重启追 log；
少数派分区不提交；掉队太久收整柜快照；ReadIndex 读；转发 abort。

```zig
var c = try Cluster.open(gpa, io, base, 3, cfg, 20240);
defer c.close();
const lid = try c.runUntilLeader(100);
const p = try c.propose(op);
try c.waitCommitted(p.index, 200);
try c.waitApplied(p.index, 200);
try c.kill(lid); try c.tickN(20); // 看重选
```

`propose` 发给当前馆长（没馆长就报错重试），`waitCommitted/waitApplied` 带轮数上限 ——
永不死等是沙盘铁律。`RequestID` 计数器由 harness 分，保证跨跑可重现。

## 速查：线上出问题先看啥

| 症状 | 先查 |
|---|---|
| 选不出主 | election timeout 是否全同（缺随机）、分区是否过半、term 是否卡住（persist 读保留前缀） |
| 写不提交 | 多数派活着几个、leader 的 match_index 卡在哪、splice 是否报 committed 被换 |
| 读到旧值 | 是不是没走 ReadIndex（直接读 follower = 最终一致，不是线性一致） |
| log 无限长 | snapshot_threshold 是否 0（关了）、follower 是否长期掉队 |
| 重启失忆 | 保留前缀是否被用户 key 污染、WAL sync 是否开 |
