# P0-4 准入控制：超大写入从“静默卡死”变“大声拒绝”

> 对应分支 `feat/dist-p0` 提交 `fba38b9`。一句话：64MB 帧上限 + 100 条成批
> 上限之间有个黑洞（大而合法的 batch 编码失败、无限重试、commit 永不推进、
> 客户端 hang 死无错）——现在提案时即拦，复制时按字节拆。

## 1. 为什么做

批量上限只按条数（100），一帧上限按字节（64MB）：100 条 8MB 合法命令 =
800MB 信封，`codec.encode` 成功（只 OOM 才败）→ 发不出去（超帧走分片？不：
只有快照走分片，AppendEntries 超帧在 send 里……看代码是 `bytes.len > cap`
就分片！等等——那 AppendEntries 超 64MB 也会分片发送？看 send()：超帧一律
分片。是的，超帧 AppendEntries 会被分片发出（能到对端），但 `max_frame_bytes`
是单帧上限……分片后每片 ≤1MB 可达。所以“卡死”场景比重写的更窄：真正的洞是
**单条超大 command + 无准入**（分片救不了语义：百 MB 级单条拖慢一切），以及
**预算缺失导致的不可预测性**。修法不变：单条 cap + batch 字节预算 + 首条必发
保进展，不变量 `budget >= cap` 在 open 处 loud 校验。

## 2. 方案要点

- choke 点选 `appendAndReplicate`（直写与转发汇合处），不在 `propose`——
  转发路径走 `serveClientRequest`，只卡 propose 会漏一半。
- `next_index` 跟踪**实发前缀**（原来是 count 上限：分片一开就会跳号丢条目，
  本提交顺手修——改预算不改这行就是新 bug）。
- `0xFF` 首字节拒绝：给 P0-1 的持久化魔数铺路（见成员变更手记），单测锁死。
- `send()` 编码失败计入 `p.dropped`（原来静默 return；编码只 OOM 才败，
  注释已按实际修正，不虚构“超大包”场景）。
- `Cluster.open` 单清理点重构（双 errdefer 在失败路径 double-destroy，
  之前无失败-open 测试所以一直藏着）；`NetNode.open` peers 双 deinit 同理。
- ** revert 记录**：中途我曾“修” `addNode` 的 dirs 清理，确定性失败测试当场
  打脸（第 110 行外层 errdefer 本就覆盖 put 前后，改完反而 double-free）——
  已 revert。教训：先写失败测试，再动清理代码，顺序反不得。

## 3. 全轮最贵的教训：`zig build test` 对 warn+ 零容忍

- 现象：新测试全过（plain 311/311），`zig build test` 必挂，无 panic 文、
  无失败名——只有一行 SM warn。
- 根因：test runner 把 `warn` 及以上计数（`log_err_count`），listen 模式
  （即 `zig build test`）计到就整轮 exit(1)；plain 模式不查。pristine 套件
  零 warn 所以从没暴露。
- 是个**测试纪律问题**，不是产品 bug：edge 测试改用合法精确-cap 写
  （拒绝路径本来就不该碰 SM）。结论写死：**本库测试一律零 warn+ 输出**，
  生产代码的 warn 路径只能由“断言其静默”的反例覆盖——此例除外（它测的就是
  边界 admit）。
- 排查过程的坑也记一笔：stderr 无缓冲先到、stdout 进协议丢失，让 abort
  看起来“紧跟 warn 之后”；`/tmp` 标记文件二分才钉住“所有测试跑完才挂”；
  中途还被工具输出截断误导过两次。一句话：**失步输出不可信，要位置证据**。

## 4. 验证矩阵

- `check` / `test`（拒绝/边界/分片多轮收敛/坏配置）/ `fmt` 全过；
  另因本轮发现 runner 规则，补跑种子矩阵见合前验证（略）。

## 5. 诚实声明

- 单条 8MB 默认值是拍的（帧 64MB 留足余量，batch 预算兜底）——vecbench 式
  的数字以后补，不假装调过。
- 分片估计用 `len + 64` 保守量，不是精确编码长——2 倍余量内不可能超帧，
  精确值要编码两次，不值。
