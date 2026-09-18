# P0-3 墙钟定时：tick 计数换墙钟死线，附带揪出两个测试脚手架 bug

> 对应分支 `feat/dist-p0` 提交 `62ab5c5`。一句话：选举/心跳从此看毫秒不看
> tick 数；改完 chaos 挂了，顺藤摸出两个**脚手架** bug（引擎无罪，但过程值得
> 全记——尤其是差点冤枉引擎的那段）。

## 1. 为什么做、怎么做

生产 pump 速率 embedder 自定，tick 计数超时等于把命交给循环速度。改法：
`tick(now_ms)` + 节点存 `now_ms`（tick 开始快照，tick 内一致）+ follower/
candidate 存 deadline、leader 存 last-heartbeat。sim 每轮推进 `tick_ms`
（逻辑钟，确定性不变）；TCP 喂墙钟。Config 改毫秒名 + 默认 150/300/30/10
（WAN 体面值）；校验三条全 loud（max>min、min≥3×heartbeat、budget≥cap）。
测试三处 config 用 40/80/10（loopback-fast，和原来 wall 行为对等——sim 对
具体数值不敏感，只认比例）。

## 2. chaos 挂了：取证全记录

- 现象：冻结等值 applied/commit/last + “一致”尾巴日志，却读出 v35 vs v15。
- 取证链：逐节点 dump（applied/commit/last）→ 尾巴日志（**只比了长度，
  这是第一个坑：同长不同 key/值完全看不出**）→ 关快照（症状变缺 key）→
  全量审计（多 key 同时分歧）→ 定位到 `waitApplied` 的空洞成功。
- **根因 A（实锤）：`waitApplied` 跳过 down/isolated 节点，零检查时空洞成功。**
  “acked” 的写其实谁都没 apply，后续被合法截断，key 凭空消失。修：quorum-checked
 （sim+net 双修）。教训：`waitX` 类 helper 的“成功”必须蕴含一致性所需的
  多数派语义，否则就是谎言。
- **根因 B（实锤）：quiesce 的 max 竞态。** leader 在等待轮次里 apply 超过 max，
  followers 刚到 max，读듯이瞬间天然分歧。修：静默三窗口才读。
- **v35/v15 的诚实结论**：在弱门（空洞 ack + max 竞态）下，读可能落在追赶
  中途，值分歧是其必然表现之一；门修好后症状消失且不再现。没有找到引擎安全
  性反例（committed⇒quorum  backed⇒收敛，这条链在修好的门下从未被打破），
  但当时“长度一致即日志一致”的取证失误记一笔——下次直接比字节。
- metrics 断言（snapshot 计数）时序变快后永不触发：改确定性
  掉队演习（隔离 30 轮 ack 写再愈合，必走快照路径），并顺手修了演习的两个
  前置坑（分裂前主、分裂残留 down 节点致无 quorum）。

## 3. 验证矩阵

- `check` / 定点 chaos（确定性复现→绿）/ 全量 / 种子 1..3 / `fmt` 全过；
  net（墙钟 40/80/10）与 replication 配置同步更新。

## 4. 诚实声明

- 生产 pump 节拍上限（`tick_ms` 内必须 pump 一次）目前只是文档契约，
  强制执行等 serve 二进制（P1）——注释写在 `NetNode.pump` 上。
- 测试提速（40/80/10）不是“调参过测”：sim 对绝对值不敏感，net 的 30s
  deadline 纹丝不动，覆盖面只增不减（quorum-checked 反而更严）。
