//! Lazy merged DB iterator (PR #1 lazy merge iterator).
//!
//! 对应 Zig: `src/kv/lazy_iter.zig`；对应 Go: `kv/lazy_iter.go`。
//!
//! Memtable snapshots are owned sources while SSTables are read block-by-block
//! through [`crate::table_reader::BlockIterator`]. Only the current user-key
//! group is resolved; reverse iteration discovers the previous group with
//! `SeekLT` and then re-seeks forward to materialize it.

use crate::blob::decode_blob_handle_strict;
use crate::errors::{Error, Result};
use crate::iterator::TableFilterFn;
use crate::keys::{compare_user, decode_internal_parts, Kind, SequenceNum};
use crate::merge_iter::{MergeIter, OwnedEntry};
use crate::merger::{Merger, DEFAULT_MERGER};
use crate::table_reader::TableReader;

mod options;
#[cfg(test)]
mod tests;

use options::{make_low_bound, prefix_successor};
pub use options::{LazyIterOptions, ResolveFunc};

/// Lazy merged DB iterator.
pub struct LazyIterator {
    merge: MergeIter,
    resolver: Option<ResolveFunc>,
    merger: Merger,
    table_filter: Option<TableFilterFn>,
    block_filter: Option<crate::blockprop::BlockFilterFn>,
    snapshot: SequenceNum,

    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    prefix: Option<Vec<u8>>,
    prefix_hi: Option<Vec<u8>>,

    cur_key: Vec<u8>,
    cur_value: Vec<u8>,
    valid: bool,
    err: Option<Error>,
}

mod scan;
mod sources;

/// Create an empty lazy iterator.
pub fn new_lazy_iterator(opts: LazyIterOptions, resolver: Option<ResolveFunc>) -> LazyIterator {
    LazyIterator::new(opts, resolver)
}
