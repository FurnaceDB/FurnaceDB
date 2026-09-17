//! Memtable index backend selector (leaf module, no imports).
//!
//! Why this file exists: `memtable.zig` only needs one enum to pick its
//! ordered index, but it used to import `options.zig` for it — dragging the
//! whole option chain (`manifest`, `comparer`, `compression`, `events`,
//! `merger`) into every memtable consumer transitively. Depending on a
//! 2-variant leaf instead keeps the storage layer independent of the
//! configuration layer. `options.zig` re-exports this type, so
//! `Options.memtable_backend` keeps working unchanged.

/// Which ordered index backs MemTables. Both backends share the exact same
/// contract (encoded internal-key order, owned copies, snapshot reads);
/// skiplist is the default, rbtree is the stricter-space alternative
/// (no per-node tower-pointer array, no PRNG state).
pub const MemtableBackend = enum {
    skiplist,
    rbtree,
};

test "backends are distinct" {
    try @import("std").testing.expect(.skiplist != MemtableBackend.rbtree);
}
