# SST Sidecar 元数据（二）：生命周期与读取快路径

> 对应 issue：#48（PR-48B，关闭 #48）· 依赖 PR-48A 格式/读写基础。

## 接线

- **写入**：flush 与 compaction（流式/并行/手动）在 SST fsync + paranoid 验证之后、manifest
  发布之前写 `<file_num>.sst.stats`（`Options::persist_sst_metadata`，默认 true）；sidecar
  写失败 best-effort 忽略、SST 仍正常可见，读取端 fail-open。ingest 外部 SST 不生成 sidecar。
- **清理**：`remove_table_artifacts` 统一删除 `.sst + .sst.stats`，接入 FIFO 淘汰、compaction
  旧输入清理、流式/并行发布失败回滚、excise 整文件删除；checkpoint 有 sidecar 时一并复制。
- **快速读取**：
  - `DB::sstables()` 优先 sidecar 摘要，缺失时保留旧 reader 解码回退；
  - `DB::table_stats()` 优先 sidecar 统计所有 live 文件条目数，缺失保留缓存 reader 旧逻辑；
  - `build_lazy_iter_locked` 属性过滤：有 sidecar 时在打开 reader 前判断 `flt.intersects`，
    拒绝则直接跳过文件（不解码块）；缺失/不匹配 sidecar 走旧 `table_passes_filter` 全表回退。
- sidecar 身份校验：CRC/版本、`file_num`、`sst_size` 并与 manifest 首尾 user key 交叉比对；
  任意不匹配/损坏均 `None`，不会误过滤。
- `Options::persist_sst_metadata` 默认 true；测试适配 `db_ingest_stats...` 中旧“sstables 会顺带
  让 reader 解码 entries”的隐式依赖（显式 `ensure_entries`）。

## 验证

- 新增测试：flush 生成 sidecar 且摘要正确；损坏 canonical `.sst` 后 `sstables()`/`table_stats()`
  仍从 sidecar 返回正确条目数（证明不打开/解码 SST）；属性过滤器在打开 reader 前跳过被拒文件；
  缺失/损坏 sidecar 安全回退；关闭 sidecar 开关不生成；compaction 清理旧 sidecar 并生成 live
  sidecar；checkpoint 复制 sidecar 后目标库可读；excise 后无孤儿 sidecar；sidecar 路径与
  `parse_filename` 类型测试（新增）。
- 全量 `cargo fmt/check/clippy/test --workspace`，含 Zig SST/Manifest 夹具（`.sst` 字节未变）。
