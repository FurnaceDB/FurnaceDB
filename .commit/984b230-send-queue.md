# P0-5 发送背压：pump 永不碰 socket

> 对应分支 `feat/dist-p0` 提交 `984b230`。一句话：pump 只编码入队，
> 每 peer 一个 sender 线程 drain——慢节点只能卡自己，再也卡不住全网心跳。

## 1. 为什么做

旧 `send()` 在 pump 线程里握着 peer 锁写 socket，大快照分片时整个传输
独占该锁（注释自认 loopback-only）。WAN 下一个慢/死的对端拖住 pump，
所有 peer 的心跳一起晚 → 误选连锁。拨号退避（P0-3 轮）只管重拨，
不管发送——这是另一半。

## 2. 方案要点

- 队列：`SendQueue`（FIFO 保分片连续，count 1024 + bytes 64MB 双上限，
  满则丢最老 + 计数，恒留 ≥1，大快照单包仍走）。Raft 语义下丢包安全
  （append/心跳会再生；client 应答走 P0-2 的超时+去重）。
- 线程：每 peer 一 sender（encode 在 pump，frame/chunk/write 在 sender）。
  socket exactly-once 关闭纪律沿用（handle 比对，不 null 健康后继）。
- 启停：start  spawn（null 检查防双写者，注释写明是 load-bearing）、
  stop 关队列→join→drain→扫 socket；close 断言无 sender 后 deinit。
  全部幂等（kill→close 调两次 stop 的老契约保留）。
- 同步原语：`std.Io.Semaphore` 纯唤醒（不计数语义，注释论证无漏唤醒），
  items 锁沿用 spin-mutex 家风，两锁永不嵌套。
- `Config.send_queue_items/bytes` 可调（transport 旋钮放 Config 是有意的：
  P0-1 运行时加 peer 也拿同一份值，无特权第一代）。

## 3. 过程中抓到的 bug（全是自己的）

- 单测把自己挂起：空队列 open 状态 pop 按设计阻塞——测试必须先 close。
  设计没错，测试错了（另：这暴露了 pop 语义必须文档化，已补）。
- `expectEqualSlices` 比 `[]const u8` 元素行为怪异——改逐个 `expectEqualStrings`。
- 超时 20 分钟烧掉一次：单测挂起 + 全量跟进全卡住；以后先跑过滤单测。

## 4. 验证矩阵

- 队列单测（fifo/丢最老/字节上限/close/drain）+ 全量线程回环
  （选举/复制/kill 切换/生命周期）+ 全套件 + `fmt` 全过。

## 5. 诚实声明

- client 应答也走同一队列（丢了靠客户端超时重发 + 去重兜底，
  P0-2 落地后闭环；此前 sim harness 直连不受影响）。
- 大快照仍是单包入队（内存峰值不变，只是 pump 不再被网络卡住）。
