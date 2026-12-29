# 修齐模块拆分后的 rustdoc 内链

> 提交：`9880def` —— 质量门 `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` 在 #36 顶部发现四组 broken/private intra-doc links，均来自近期把大模块拆进子目录后文档注释仍引用旧的同模块作用域。

## 问题与修复

- `crates/furnacedb-txn/src/error.rs`：`Txn::note_schema/savepoint/rollback_to/release_savepoint` 未在 `error` 子模块作用域，改为 `crate::Txn::...`。
- `crates/furnacedb-txn/src/write.rs`：`Error::LockConflict` 改为 `crate::Error::LockConflict`（`write` 只导入了 `Result`）。
- `crates/furnacedb-raft/src/codec.rs`：wire 格式说明的 `Message` 改为 `crate::Message`。
- `crates/furnacedb-replication/src/ring.rs`：`Error` 改为 `crate::Error`；四个私有实现子模块 `placement`/`quorum`/`handoff`/`anti_entropy` 不再作为公开文档链接，改为 `` `placement.rs` `` 等纯代码文本，避免 `private_intra_doc_links`。

## 验证

- `cargo fmt --all -- --check`
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --quiet` 通过。
- 行为代码零改动；工作区测试基线保持 **519 passed**。

## 诚实声明

- 这是纯文档/链接修复，不改变任何运行时逻辑；子模块拆分本身仍由各自 PR 的设计手记记录。
