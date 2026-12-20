//! MemTable ordered-index backend selection.
//!
//! 对应 Zig: `src/kv/backend.zig`；对应 Go: `kv/backend.go`。

/// Backend used by [`crate::memtable::MemTable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum MemtableBackend {
    /// Deterministic skip list (default).
    #[default]
    SkipList,
    /// Deterministic red-black tree.
    RbTree,
}
