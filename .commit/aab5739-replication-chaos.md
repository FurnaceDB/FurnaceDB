# 发票必须认账：给主从门面加刑场

> 提交：`aab5739` —— 只改 `src/replication.zig`（＋257 行），新增测试 `replication chaos keeps receipts, roles and lag honest`（`src/replication.zig:373`）。
> 对应需求：replication 混沌测试（回执写经故障存活，角色/lag 全程诚实）。

## 为什么做

`680e19e` 的四个测试全是编排好的剧本：写→分区→heal→failover，每一步都被作者牵着走。真实故障不按剧本出牌——杀主可能撞上分区未愈，写超时可能与 failover 并发。没有 seeded 混沌，“回执写永不丢”的保证只在温室里成立；不做，`failover` 的硬保证等于没人审计。

## 方案是怎么选出来的

1. **复用 key 反复写（毙）**——同 key 多次写会让“迟到提交覆盖精确期望”成为合法现象，精确断言直接 unsound；本测试 key 一次性（`qk{d:05}` 游标递增），回执值的期望永不过期。
2. **只在终局断言（毙）**——终局全对可能是“最后几轮运气好”；本测试每轮查 `checkRoles`（至多一主、死节点 role/lag 皆 null）＋`commitIndex` 单调不减，把“全程诚实”变成逐轮不变量。
3. **单次 failover（毙）**——一次转移只能证明“转移逻辑跑通”；本测试在 round 40/75 做两次确定性 failover（`down_count==0` 才动手，避免与随机 kill 叠加失多数），回执必须连过两关。
4. **Receipt/触达分账＋终局三重验收（采用）**——`expected` 只记回执写/删（空值表回执删）、`touched` 记一切尝试；终局 heal→选主→沉降后，精确值、跨节点收敛、lag 全零逐项验收。

## 关键机制

- **发票隐喻即断言**：开出去的发票（`Receipt`）两朝（两次 failover）都认——`expected` 的每一项终局经线性读精确比对；没开票的口头单（超时尝试）只进 `touched` 做三节点 stale 一致性比对。比喻的技术落点：精确比对走 `read`（经主），收敛比对走 `readStale` 逐节点（`src/replication.zig:109,121`）。
- **读己之回执**：每次 `write` 成功后立即线性读回验证，利用 `write` 内部已 `waitApplied` 的沉降，零额外等待拿到 read-your-writes 断言——便宜且稳定。
- **诚实三件套**：`checkRoles` 闭包（主唯一、死节点双 null）、`commitIndex` 单调（只增不减，`src/replication.zig:136` 取最大值的自然性质）、终局 `lag` 全零＋`primary()!=null`。100 轮操作分布 35 写/10 删/10 杀/10 重启/10 隔离/10 愈合/15 空转， seeded PRNG（`0xBEEC40C5`）位一致。

## 过程中抓到的 bug

diff 纯新增测试，无生产代码修复。但测试写法本身含两处“先红后对”的教训（grounded 于测试注释）：一是超时尝试若同时进 `expected` 会导致迟到提交与精确期望打架——修法是分账，注释明写“may commit later”；二是两次 failover 若与随机 kill 叠加会失多数导致 `failover` 报 `NoLeader` 使测试 flaky——修法是 `down_count == 0` 门卫条件。皆属测试自洽性修复，无复现型生产 bug。

## 验证矩阵

- 本测试：100 轮 seeded 交错＋2 次 failover＋每轮角色/commit 断言＋终局三重验收（精确/收敛/lag 零）；heal＋restart 全量→`runUntilLeader(300)`→`waitApplied(max,300)` 沉降链条完整。
- 回归面：零生产代码改动，既有四测试不受影响；与 `d5c22dd` 的 raft 层混沌互补（本层经 `Replication` 公共 API，不再直调 `Cluster` 私语）。
- 本手记未重跑；PRNG 种子与轮数以 `src/replication.zig:373` 内常量为准（多种子 override 是后一提交的事）。

## 诚实声明

- 测的是门面语义（回执/角色/lag），不是 Raft 语义——日志复制正确性由 `d5c22dd` 背书，本测试假设底层收敛。
- 删除语义只覆盖“对空 key 的 tombstone 回执删”，未覆盖“删→重建→删”的版本交错（key 一次性设计的主动放弃；交错史由单机 `db` 测试覆盖）。
- 空转 15% 是给选举/复制让出 tick 的“呼吸孔”，非严谨的最小沉降证明；改小可能 flaky，改大只是变慢——阈值经验性（推断）。
