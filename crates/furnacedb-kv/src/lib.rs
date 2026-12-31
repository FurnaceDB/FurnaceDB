//! FurnaceDB LSM-tree storage engine (Rust port of `src/kv/*.zig`).
//!
//! Modules mirror the Go port (`furnacedb-kv`) and original Zig files; each
//! module documents its correspondence.

pub mod backend;
pub mod batch;
pub mod blob;
pub mod blockprop;
pub mod compaction;
pub mod comparer;
pub mod compression;
pub mod db;
pub mod errors;
pub mod events;
pub mod filecache;
pub mod filenames;
pub mod iterator;
pub mod keys;
pub mod keyspan;
pub mod kvstore;
pub mod lazy_iter;
pub mod locks;
pub mod lz4;
pub mod manifest;
pub mod memtable;
pub mod merge_iter;
pub mod merger;
pub mod options;
pub mod rbtree;
pub mod skiplist;
pub mod snappy;
pub mod sst_stats;
pub mod sstable;
pub mod table_reader;
pub mod util;
pub mod vfs;
pub mod wal;
pub mod zstd;

// Flat re-exports for ergonomic cross-crate use.
pub use backend::*;
pub use batch::*;
pub use blob::*;
pub use blockprop::*;
pub use compaction::*;
pub use comparer::*;
pub use compression::*;
pub use db::*;
pub use errors::*;
pub use events::*;
pub use filecache::*;
pub use filenames::*;
pub use iterator::*;
pub use keys::*;
pub use keyspan::*;
pub use kvstore::*;
pub use lazy_iter::*;
pub use locks::*;
pub use lz4::*;
pub use manifest::*;
pub use memtable::*;
pub use merge_iter::*;
pub use merger::*;
pub use options::*;
pub use rbtree::*;
pub use skiplist::*;
pub use snappy::*;
pub use sst_stats::*;
pub use sstable::*;
pub use table_reader::*;
pub use util::*;
pub use vfs::*;
pub use wal::*;
pub use zstd::*;
