# 真网络：给 Raft 通上 TCP

> 底层：`src/raft/raft_codec.zig`（线格式 v1）+ `src/raft/raft_net.zig`（回环 TCP 网格）。
> 设计手记见 `.commit/1caac21-raft-tcp-transport.md`。
> 学习目标：说清线格式、连接模型、丢包语义与明确边界。

## 开场：从沙盘推演到实弹演习

> 确定性模拟器是沙盘：时间一格一格走，消息亲手递。
> 真网络是实弹：三个节点各跑各的线程，消息走 127.0.0.1，
> `kill` 是真关机，定时靠墙钟。沙盘保逻辑，实弹保现实——两套都留着。

## 用法（测试视角）

```zig
var c = try NetCluster.open(gpa, io, base, 3, 24801, config, seed);
defer c.close();
const lid = try c.runUntilLeader(30000); // 墙钟预算，非轮数
const p = try c.propose(op);
try c.waitCommitted(p.index, 30000);
try c.waitApplied(p.index, 30000);
try c.kill(lid);                         // 真关机
const p1 = try c.runUntilLeader(30000);  // 重选
try c.restart(lid);                      // 原地重启归队
```

## 模型三句话

- **连接**：mesh 全连，谁都拨谁，各发各的拨号连接——无握手，无 tie-break，
  重复连接无害（每封信只发一次）。
- **丢包**：发不出去就计数丢弃。心跳和复制都是周期重发的，可靠性是 Raft
  给的，不是 TCP 层给的。
- **帧**：`u32 长度 + 载荷`，64MB 封顶；超大信封（大快照）拆成 `0xFF` 分片帧（每片 ≤1MB，头含 total+offset），接收端按连接栈上重组，失败大声计数（`rx_chunk_drops`）等 Raft 重发。

## 线格式速查

版本 1 + `from/to/term` + tag（13 种消息，声明序），整数小端，长度 uvarint。
未知版本/tag/枚举、尾部多字节、append 超 2^20 条——全算腐败，大声报错。

## 边界（用之前先读）

- 单测固定端口（`test_port_base` 起按用例错开）+ REUSEADDR：串行跑，
  并行跑测试二进制会撞端口。
- 超时全 generous（30s 级）；墙钟抖动吃预算，不吃运气。
- 没做的：TLS、成员变更、发送退避与背压、跨机器部署脚本。（快照分片已做：`codec.chunkEncode/Assembler` + 单锁连发，重组上限 1GB 熔断。）

## 自测

- [ ] `NetNode` 结构体里哪个字段保证了 node 只被单线程碰？（答：没有字段——是 `pump` 的调用纪律，网线程只碰带锁队列）
- [ ] 对端 kill 后，本端下一次发送会发生什么？（答：失败→清槽计数→200ms 后重拨，自愈）
- [ ] 为啥丢包不用修？（答：Raft 本来就假设网络不可靠，心跳复制会重发）
