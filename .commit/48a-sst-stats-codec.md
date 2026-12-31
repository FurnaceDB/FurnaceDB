# SST Sidecar 元数据（一）：格式、收集与 fail-open 读写

> 对应 issue：#48（PR-48A）· 不改 canonical `.sst` 字节。

## 关键设计

- 新增 `sst_stats.rs`：`SstFileStats { file_num, sst_size, summary }` 与
  `SstTableSummary { num_entries, data_bytes, num_blocks, smallest_user, largest_user,
  block_entries, block_data_bytes }`；`TableProperties` 形状保持与旧 `table_passes_filter`
  计算逐字段一致。
- sidecar 文件 `<file_num>.sst.stats`：magic `FDBSSTAT` + version u32 + file_num/sst_size +
  section TLV（tag 1 FILE_PROPS，tag 2 BLOCK_SUMMARY，未知 tag 跳过以利 #49 扩展）+ 末尾
  masked CRC32C；严格 DK 限制 64 MiB、长度先校验后分配、重复/缺失必需 section 拒绝。
- `TableBuilder::finish_with_meta()` 收集摘要（`add`/`flush_block` 维护 data_bytes、块条目数、
  块字节数、首尾 user key），`finish()` 保持旧字节/签名；`BuiltFile` 携带 summary。
- `filenames.rs` 增加 `FileType::SstableStats` / `format_sst_stats`；`db/helpers.rs` 增加路径与
  `remove_table_artifacts` 统一成对清理。
- `db/stats.rs`：原子写（临时文件 + fsync + rename + 目录 fsync）与 fail-open 加载
  （`-> Option`，校验 CRC/版本、file_num/sst_size，并与 manifest 首尾用户 key 交叉校验；
  任何缺失/损坏/不匹配返回 None）。
- `Options::persist_sst_metadata` 默认 true（允许关闭写入）；ingest 外部 SST 第一版不生成。

## 验证

- 单测：空表/普通表往返、CRC/魔数/截断/超大 section 拒绝、TableProperties 形状一致；
  writer/loader 往返及错误 size/keys/损坏 sidecar 拒绝。
- 未修改 `.sst` 输出字节；现有 Zig/Go 夹具在后续全量测试保持通过。
