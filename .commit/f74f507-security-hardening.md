# 先验货再签收：安全与正确性大扫除

> 提交：`f74f507` —— 14 文件 676 行：quorum 取下中位数、rangeDel 重启
> 重放、MANIFEST 原子替换+fsync、WAL/blob 落盘 fsync、全仓解析收敛到
> `checkedSlice`。
> 对应需求：多轮脏水与审计攒下的“能崩/能丢/能被骗”清单，一次结清。

## 为什么做

这不是功能提交，是安全审计提交。清单上的每一项都是“晴天无感、雨天致命”：
偶数节点用上中位数取 commit，多半数没到就敢提交；`deleteRange` 的
eager 点删绕过 WAL，重启后删掉的键复活；MANIFEST 原地覆写，崩在半道库打
不开；解析处处是 `pos + len > data.len` 裸算，u64 转 usize 在 32 位/大数下
可回绕。不做会怎样：2 节点集群单主提交违背多数派，删过的数据复活，
一次断电丢一个库，一份恶意 SST 让解码器 panic。

## 方案是怎么选出来的

1. **各解析点各自打补丁（毙）**——batch/blob/sstable/manifest 十几处
   `pos+len` 判断逐个修，修一漏三，一句话：没有公共分母的修补不可持续。
2. **rangeDel 改走 WAL 重放（毙）**——把 eager 点删塞回 WAL 看似“统一”，
   实则推翻当初绕过 WAL 的性能设计（大范围点删不进内存表），一句话：
   为修复重放而牺牲主路径，得不偿失。
3. **MANIFEST 加 journal/双写（毙）**——全功能预写日志最稳，但引入第二份
   元数据状态机，小库杀鸡用牛刀，一句话：tmp+fsync+rename 已是业界标准答案。
4. **收敛+补偿（采用）**——解析收敛到 `util.checkedSlice` 一个函数；
   rangeDel 用 `replay_spans` 在 open 时按原 tombstone seq 补偿；
   MANIFEST 走 tmp 文件 fsync 后原子 rename；quorum 改下中位数。

## 关键机制

比喻：仓库签收新规。① 点数只认“多数人手里都有”（下中位数）；② 退货单
（rangeDel）单独复印一份钉在开门 checklist 上，开门先补执行；③ 换门牌
（MANIFEST）先在隔壁做好、钉牢（fsync），再一秒换上去，绝不站在梯子上
改字；④ 所有量尺寸的活只用同一把卡尺（`checkedSlice`），卡尺本身防呆。

代码位置：`util.checkedSlice`（`src/util.zig:37`，cast+减法防回绕）；
`Batch.decode` 两阶段化（`src/batch.zig:334`，先借用视图全验、再一次性
dupe，count 以剩余字节为界）；quorum 下中位数
（`src/raft_node.zig:630` commit 与 read 两处，注释写明上中位数在偶数集
群 over-commit）；rangeDel 重放（`src/db.zig:293-349` 收集 spans，
`:387` 按原 seq 物化）；MANIFEST 原子替换（`src/db.zig:466-481`，
tmp+`fsyncPath:460`+rename）；WAL sync 落盘（`src/wal.zig` sync 内
`f.sync` 双路径）；blob 失败闭合（`src/db.zig:1033` resolveValue 悬空
handle 报 `Corruption`，`src/blob.zig` appendRecord 补 sync）；
sstable `rangeIn`（overflow-safe 范围判定）与 blockcache 替换记账修复
（`src/util.zig`）。

## 过程中抓到的 bug

1. **2 节点集群单主提交**：`matches[len/2]` 在偶数集群取上中位数，leader
   本地一条即“多数”。现象：follower 隔离后 leader 仍推进 commit。修法：
   改 `(len-1)/2`，测试 `two nodes commit only with both`
   （`src/raft_cluster.zig`）隔离后断言 `commit_index` 不动、heal 后恢复。
2. **deleteRange 重启复活**：eager 点删只进内存，WAL 重放只恢复了 tombstone
   记录没补点删。现象：`test-db-rangedel-reopen` 重开后 `get("a")` 复活。
   修法：replay 时记 spans、open 尾按原 seq 重物化（`src/db.zig:387`），
   另有 flush 后重开的第二用例锁定 SST 路径。
3. **恶意长度 preamble 与 BlockCache 记账**：snappy/lz4 解码按声明长度
   直接 alloc（脏水可宣称 2GB），BlockCache replace 先减后 dupe（OOM 时
   状态已脏）。修法：1GB 封顶（`max_decode_bytes`，沿 zstd 篇旧例）、
   replace 先 dupe 后 free 并记 `old_len`（`src/util.zig` + 单测
   `block cache replace frees old value`）。
4. **mem VFS 越界删除/别名返回**：`deleteTree` 裸前缀匹配会误删 `db2`；
   mem `readFile` 返回内部引用，调用方改写即污染存储。修法：exact-or-under
   边界判定+目录项同步清，readFile 改 owned copy（`src/vfs.zig` 双单测钉死）。

## 验证矩阵

- 新增单测（事实，`git show` 可查）：batch 拒腐 4 用例、planted blob
  handle 必 Corruption、rangeDel 重开×2、format 只升不降、quorum 双用例、
  snappy/lz4 超大 preamble、sstable 坏 restart count、blockcache/vfs 各×2。
- 全量轮数/双工具链/ReleaseSafe：写作时未重跑，不虚构数字；本提交以
  “单测钉死每个修法”为验收，脏水/混沌种子矩阵见后续提交。
- （推断）断电项（MANIFEST/WAL/blob fsync）无故障注入实证，注释已诚实写明
  “无 dir fsync，目录项丢失仍可能藏住 rename”。

## 诚实声明

- 没做：目录 fsync（std 版本无 API，已注释）；成员变更/TLS 等仍缺；
  `resolveValue` 改 fail-closed 是公开语义收紧（旧 fail-open 吞错）。
- 妥协：format ratchet 原实现把 `@intFromEnum(e.format)` 自己跟自己比
  （恒假），本轮顺手修成与请求版本比——属搭车修复，已在 diff 留注释。
- 留给以后：`checkedSlice` 收敛了大部分解析点，但仍有 `pos+8 > len` 类
  直判散落各处（风格未统一）；WAL `repaired` 全量重写路径缺大库性能数据。
