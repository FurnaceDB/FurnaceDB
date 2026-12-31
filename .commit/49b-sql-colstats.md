# SQL 列跳过索引：采集器、编码与 DDL（49B）

> 对应 issue：#49（PR-49B）· 依赖 #49A 的持久 block property 与 sidecar。

## 内容

- `colstats/{codec,collector,config,prune}.rs` 分层，`colstats.rs` 仅作门面：
  - `codec`：`sql.colstats.v1` 严格编解码（版本、表/列数上限、名称长度、uvarint 长度边界、
    flags 位校验、MinMax 类型/有限性校验、Bloom 256B/3 probe 固定尺寸、尾部字节拒绝、
    64KiB 总上限）；任何错误向外返回 `Corruption`，由查询侧 fail-open。
  - `collector`：不查 schema，以 `uvarint(ncols)` + tagged values 解析 SQL 行；只处理
    `DATA_PFX + table + "/"` 行键；覆盖 block 内全部物理 MVCC 版本；所有 tombstone kind
    不贡献列值；`MERGE`/未知 kind、截断/尾随字节、列数越界、配置 ordinal 越界 → 整个 table
    在该 block unknown；单列类型不匹配/NULL/非有限 REAL → 列 unknown 或仅记录 has_null；
    REAL `-0.0` 规范化为 `+0.0`；空 Text/Blob 也进入 Bloom。
  - `config`：`SkipDef`（name/table/column/ordinal/col_type/kind）严格编码存入独立
    `SKIP_PFX = \x00__sql__/k/` keyspace（`table + "/" + name`），不修改 `TableSchema`；
    `load_skip_config` fail-open；`SqlColStatsFactory` 从 `Arc<RwLock<SkipConfig>>` 快照
    创建 collector；`register_factory` best-effort 注册。
  - `prune`：将顶层 AND 合取中的列-常量 `=, <, <=, >, >=, BETWEEN, 正 IN, IS [NOT] NULL`
    编译成保守 `BlockFilterFn`；先经 `expr_may_error` 守卫；Integer 列对 REAL 字面量不裁剪；
    `OR`/否定/表达式列/跨类型不参与；校验 decoded column kind/type 与定义一致；缺失/损坏/
    unknown/类型不匹配全部保留块。
- DDL：`CREATE SKIP INDEX [IF NOT EXISTS] name ON table (column) TYPE minmax|bloom_filter`、
  `DROP SKIP INDEX [IF EXISTS] name ON table`；解析/执行/事务路径与现有 INDEX 对齐：
  - 校验表/列存在、名称合法性（key 不含 `/`）、kind 与列类型（MinMax↔INTEGER/REAL，
    Bloom↔TEXT/BLOB）、重复/不存在错误；
  - `lock_ddl_table` + `fence_table_rows`（create）；drop 仅元数据变更（不 fence 旧行）；
  - `DROP TABLE` 原子删除该表 skip 定义 keyspace；
  - `SQL::new` 加载已提交定义并注册 `sql.colstats.v1` 工厂；implicit transaction 配合
    `Sink` 写入；`commit_txn` 成功后 fail-open 刷新配置与注册，失败/回滚不更新。
- 测试：
  - `colstats` 单测：Blob 编解码/截断/尾随/版本损坏；Bloom 无假阴性；MinMax/Bloom/NULL/
    多版本/DEL/空文本/-0.0/畸形行/类型不匹配/ordinal 越界；谓词裁剪与 fail-open。
  - `tests/skip_index.rs`：解析、DDL 校验/IF 语义/错误类型、catalog schema 字节不变、
    显式事务/保存点回滚、DROP TABLE 清理、跨会话工厂快照、sidecar 块属性生成、
    WAL/manifest 关闭重开后定义与数据保持。

## 验证

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets`
- `cargo test --workspace`
