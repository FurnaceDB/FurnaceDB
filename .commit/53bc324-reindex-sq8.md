# REINDEX + SQ8：索引可运维，质心可量化

> 对应分支 `feat/vector` 提交 `53bc324`。一句话：漂移了能重训（REINDEX），
> 质心像能小 4 倍（SQ8），行存储不动。

## 1. 为什么做

P3 点的名。质心 immutable 是向量栈最大功能债（数据漂移召回渐降，文档里
诚实写过）；质心像是 IVF 里唯一可压的整块（行向量动存储格式，blast radius
太大，本轮不碰——立字为据）。

## 2. 方案是怎么选出来的

- **REINDEX 语义**：同参数重训（改参数请 DROP+CREATE——语义单一，不猜）。
  与 CREATE 共用 `trainVectorIndex`（采行→训练→回填帖子），REINDEX 再加
  “删旧帖子族”一步，同 Sink 原子。普通索引 `REINDEX` 直接拒
  （`NotAVectorIndex`：它们精确跟踪写，无需重建，拒比空转诚实）。
- **SQ8 范围**：只做质心像（行 f32 不动）。像自描述 quant tag + 目录交叉
  校验（发散即 Corruption）；`VectorDef.quant` 进目录（mandatory 字节——
  尾部可选字节会和下条目 uvarint 歧义，差点写错，见§4）。
- **行级量化**：明确不做（要动列 DDL/行编解码/混合精度距离，500+ 行特性，
  另起分支；codec 已就位）。

## 3. 关键机制

`vec_codec.Quant/sq8Encode/sq8Decode`（半 bin 误差界）；
`encode/decodeCentroids` 加 quant（sq8 行定长 10+dims，按行切片——
`sq8Decode` 要求精确长度，整段传进去多行必挂，见§4）；
`CREATE ... QUANTIZE sq8|none`；`REINDEX INDEX name`（上下文关键字，
  无 lexer 改动）；EXPLAIN 只在非 none 时显 quant（老 plan 行稳定）。

## 4. 过程中抓到的 bug（本轮最密）

1. **多行切片**：`sq8Decode(buf[pos..])`（含后续行）长度必 mismatch——
   按 `10+dims` 精确切片。
2. **尾部可选字节歧义**：1 字节 quant tag vs 下条目 1 字节 uvarint 无法区分——
   改 mandatory（向量目录从未发布，无兼容包袱）。
3. **`std.meta.intToEnum` 在 0.16 不存在**——`std.enums.fromInt`。
4. **测试数学错两次**：sq8 在 dims=3 时比 f32 还大（10B 头开销）——改 64 维，
   字节数写死注释（516 vs 152）；REINDEX 前后召回恰好全中（伪质心运气好）——
   断言改“质心像真的变了且分开两簇”（白盒但确定）。
5. **手滑**：吞 `parseDropIndex` 签名行、游离 `test` 行——`check` 全拦。

## 5. 验证矩阵

- `check` / `test`（含重训证明、txn 回滚、quant 等价+重开、parse 负例）/
  `fmt` 全过。

## 6. 诚实声明

- 行级量化、在线增量更新、多列索引，仍是未来工作（手记+docs 双记）。
