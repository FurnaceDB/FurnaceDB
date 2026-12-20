//! Internal crate helpers shared across replication modules.
//!
//! 对应 Zig: src/replication/repl_core.zig
//! 对应 Go: replication/repl_core.go

use furnacedb_kv as kv;

/// Build a `KvStore` adapter over a real on-disk DB handle.
///
/// Kept in one place so the replication modules depend on a single bridge to
/// the KV crate's store trait.
pub(crate) fn store_of(db: &kv::DB) -> kv::DbStore {
    kv::DbStore::from_db(db)
}
