# snapshot chunking aab1ed0 (parent 73d4248)

1. 为什么: 64MB 帧封顶是大快照的潜在死线；之前超了大声丢弃+计数，Raft 会无限重试快照却永远发不出去。
2. 毙掉备选: Raft 层 chunk 消息(侵入 node 状态机)；发片时松锁+transfer ID(多状态多竞态)。选传输层透明分片：单锁连发保证同流不交错，接收端只需栈上重组。
3. 机制: chunkEncode 切片(1MB/片，头 tag 0xFF+total+offset)；readLoop 按首字节路由，Assembler 校验连续性/total 一致性/1GB 上限；违例 abort，等 Raft 重发。
4. 抓到 bug: 变量名撞关键字 asm(两处)；fetchAdd 返回值 must-use。
5. 验证矩阵: 0.17-dev+0.16.0 build test 全绿；双链 fmt clean；新单测分片重组 byte-exact+gap 熔断。
6. 诚实声明: 无 64MB+ 真快照集成测试(太重)；分片路径由单测+代码审查覆盖。混版本集群不保证(旧端把分片当 corruption 丢弃，但旧端发送方永远不产生分片)。
