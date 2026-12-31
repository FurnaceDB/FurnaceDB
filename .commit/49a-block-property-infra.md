# 通用 Block Property 基础设施（49A）

> 对应 issue：#49（PR-49A）· 依赖 #48 sidecar 格式。

## 内容

- `sst_stats` 扩展 tag 3 `BLOCK_PROPERTIES` 分节：按块保存 `(name, blob)` 列表，对齐
  `num_blocks`；单属性 ≤64 KiB、每块 ≤64 个属性；未知属性名由读取方忽略；缺失分节等价于
  无属性（fail-open）。
- `blockprop` 新增持久化采集接口：`BlockPropertyFactory` / `BlockPropertyCollectorInstance`
  （`observe(user_key, kind, value)` / `finish_block` / `reset`，collector 无失败返回，
  防御式；错误策略为省略属性保持扫描正确）与查询期 `BlockFilterFn`。
- `TableBuilder::with_level_properties` 接受 `Arc<[Arc<dyn BlockPropertyFactory>]>`，每个
  data block 收集属性写入 summary；`finish()` 不传工厂时保持 canonical `.sst` 字节兼容。
- `DB::register_block_property_factory`（按 name 幂等替换，上限 32 个）：
  flush 与 compaction（流式/并行/手动）构建新 SST 时使用已注册工厂快照；`FileRoller` 新增
  `new_with_properties` / `build_chunk_files_with_properties`，旧 API 保持无属性。
- 查询期块跳过：`IterOptions.block_filter` → `LazyIterOptions` → `MergeIter` / `TableCursor`
  → `BlockIterator`；`DB::build_lazy_iter_locked` 在有 filter 时加载对应文件的 sidecar
  `block_properties`（缺失传空，由 filter fail-open 决定保留）；`BlockIterator` 在
  `seek_to_first/seek_to_last/seek_ge/seek_lt/next/prev` 六条移动路径均检查 `block_allowed`
  后才解压/解码 block；`TableCursor::try_clone` 保留 filter/props。
- `BlockIterator` 在无属性/无 filter 时行为与原实现完全一致。

## 验证

- `sst_stats` 编解码测试更新（含块属性往返、长度/对齐校验）。
- 新增 DB 测试：注册 `test.first_key` 工厂 → 小 block flush 后 sidecar 含 3 个块属性；
  自定义 `block_filter` 跳过 `b` 块：正向/反向/`seek_ge`/`seek_lt` 均不返回 `b`；
  删除 sidecar 后 filter 收到空属性并 fail-open 返回全部键。
- `cargo fmt/check/clippy/test -p furnacedb-kv` 通过。
