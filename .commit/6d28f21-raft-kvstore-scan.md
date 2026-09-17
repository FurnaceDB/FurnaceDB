# Raft 存储侧切到 KvStore：scan 原语、统一所有权、无盘单测

> 对应提交 `6d28f21`。一句话：Raft 的持久化与状态机不再认识具体的 DB，
> 只认识“get + 原子写 + 前缀扫描”三个动作；接口 plus 一个原语，迁移三个模块。

## 1. 为什么做

上一轮（`5e6ecd3`）只迁了复制协议（`repl_core`），因为它恰好只用 point-get +
原子多写。Raft 存储侧（`raft_persist` 硬状态、`raft_store` 状态机、`raft_node`
节点恢复/落盘，共 ~20 处 `*db.DB` 使用）迁不过去，卡在缺一个原语：**扫描**。
`deleteLogRange`、`loadLogEntries`、`loadLastIndex`、快照的 take/install 全要迭代器。
要么给接口加扫描，要么 Raft 永远直连 DB——前者显然对。

## 2. 方案是怎么选出来的

- **scan 返回什么？** 备选 A：vtable 里暴露 live 迭代器（valid/next/key/value +
  生命周期）——跨类型擦除的迭代器要处理 backend 活多久、是否可重入，适配器和
  fake 各写一遍，容易错。备选 B（采用）：`scan(gpa, prefix) -> []KV` 物化快照，
  调用方 `freeKVs` 一次释放。毙掉 A 的理由：Raft 侧全是“扫出来、算完、写回去”
  的批处理形态，没有流式大扫表，物化足够且零生命周期心智负担。诚实代价写在
  接口注释里：需要定界读的调用方自己收窄 prefix。
- **loadLastIndex 的 O(n) 回退？** DB 原生 `seekToLast` 是 O(log n)，经 scan 取
  最后一个变成 O(n)。备选是给接口再加 `last(prefix)` 原语。毙掉的理由：扫的是
  Raft 元数据（log prefix，有快照截断上界），n 很小；多一个原语多两套实现 +
  两套单测，不值。注释里写明了取舍。
- **get 的所有权？** 备选 A：adapter 零拷贝透传（DB allocator 分配，调用方用传
  入的 gpa 释放）——现状如此，但要求“传的 gpa 必须等于 db.allocator”，是堆破坏
  级别的隐式契约。备选 B（采用）：adapter 统一 re-own 到调用方 gpa，多一次 memcpy。
  毙掉 A 的理由：走 KvStore 的全是 Raft/复制路径（非热读路径），一次拷贝换
  “所有输出一律 gpa-owned、同 gpa 释放”的统一规则，防 bug 价值远大于开销。

## 3. 关键机制

比喻：上一轮给复制部门装了前台总机（get/apply），这次给总机加了第三个分机号
“按前缀查花名册”（scan），Raft 三个部门（持久化、状态机、节点）一起搬过去；
磁盘句柄（`*DB`）只留在 `cluster/net` 的保险柜里（owner），用的时候包一层
`kv.fromDb(db)` 递分机号。

代码位置：

- `src/kv.zig`：`KV` + `freeKVs` + `VTable.scan` + `KvStore.scan`；`dbScan` 用
  `newIter(.{.prefix})` 物化并 dupe 到 gpa；`memScan` 遍历 map、前缀过滤、
  按 key 升序排（与 DB 迭代器同序）；`dbGet` 改 re-own。
- `src/raft_persist.zig`：全部函数签名 `(store: KvStore, gpa, ...)`；
  `writeLogEntries`攒 `Write` 数组一次 apply（原子性不变）；
  单测改 `MemStore` 零落盘。
- `src/raft_store.zig`：`FurnaceStateMachine.store` 字段 + `open(allocator, store)`；
  `takeSnapshot` 经 `scan("")` 过滤保留前缀；`installSnapshot` 先全量校验镜像
  （两遍走：校验一遍、落盘一遍），错误按解析顺序暴露；新增“坏镜像不改数据”
  单测（截断 → `error.Truncated`，尾赘字节 → `error.Corruption`）；单测全改
  `MemStore`。
- `src/raft_node.zig`：`db` 字段/参数 → `store: KvStore`（该文件 12 处 persist
  调用是其唯一 DB 用途，改完零 DB 导入；其中一处原本就带 allocator 的
  `loadSnapshot` 被机械替换多加了一个参数，typecheck 抓到，已修）。
- 调用点：`raft_cluster.zig` 2 处、`raft_net.zig` 1 处、`hostile_test.zig` 1 处
  包 `kv_mod.fromDb(...)`（cluster/net 里恰好有局部变量叫 `kv`，import 命名
  `kv_mod` 避让）。

## 4. 过程中抓到的 bug

- **机械替换误伤**：`self.db,` → `self.store, self.allocator,` 的 replaceAll 把
  `loadSnapshot(self.db, self.allocator)` 变成三参数，`zig build check` 秒抓。
  教训：跨签名的批量替换后必须全量 typecheck，本轮就是这么拦下来的。
- **单测写法自查**：新写的尾赘字节用例第一版是“改镜像最后一个字节”，那根本
  不触发 `pos != len`（结构合法、值变脏，安装会成功）——改成 append 0xFF 才
  是真·尾赘。单测的断言路径必须手算一遍，不能想当然。
- 历史勘误：迁移时一度以为老 `installSnapshot` “坏镜像先删数据后报错”，重读
  发现老代码 `apply` 在校验之后，并无此 bug——设计手记不写没验证的指控，
  注释已改成准确表述（两遍校验只是错误前置，语义等价）。

## 5. 验证矩阵

- `zig build check`：通过（含一次真实拦截，见上）。
- `zig build test`：全通过（264 + 新增 scan/坏镜像用例；raft_persist/raft_store
  单测不再建目录落盘）。
- `FURNACE_SEED=5 zig build test`：通过。
- `zig build` + `zig fmt --check src/ build.zig`：干净。

## 6. 诚实声明

- **没做的**：`txn`、`sql_exec` 仍直连 `*db.DB`——它们要快照隔离、冲突索引、
  表扫描，当前三原语不够宽。硬塞只会把接口撑成第二个 DB。下一次按需长原语
  （候选：`snapshot()` 读视图），不提前设计。
- **剩下的 DB 直引**：`chain/cluster/net/primary_backup` 只剩 owner 身份
  （open/close + fromDb 包裹），`kv` 是单向适配器，测试文件直引属于正常。
- **性能备注**：适配器 get 多一次拷贝；`loadLastIndex` O(n) 化。都在 Raft
  元数据路径上，不在用户热读路径上，可接受；真到 profile 说了算。
- `docs/` 中旧签名引用未同步（非编译内容，docs 轮扫时统一改）。
