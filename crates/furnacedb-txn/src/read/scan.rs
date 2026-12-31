//! Bounds-aware lazy scan over a transaction snapshot and its overlay.
//!
//! Why this module exists: `scan_prefix` used to materialize every matching
//! snapshot row into a `HashMap`, apply the mirror, then sort the whole map.
//! That makes a point/range query (or a `LIMIT 1` scan) allocate O(table)
//! memory before returning its first row. `TxnScanIter` merges the already
//! ordered snapshot stream with a sorted snapshot of the buffered mirror
//! instead, preserving ascending key order and read-your-writes semantics.
//!
//! Invariants:
//! - Snapshot keys are yielded at most once; mirror entries override snapshot
//!   entries with the same key, including tombstones.
//! - The iterator owns an independent KV snapshot pin for `begin_seq`, so
//!   compaction GC cannot reclaim blocks while it is alive even if the owning
//!   transaction finishes first.
//! - Deferred iterator errors are surfaced as `Some(Err(_))`, never swallowed.

use std::collections::VecDeque;

use furnacedb_kv as kv;

use crate::error::{Error, Result};

use super::super::{Kv, Txn};

/// Half-open byte bounds `[lower, upper)` plus an optional byte prefix.
///
/// An empty `prefix` behaves like `None` (matching `Txn::scan_prefix`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanBounds {
    /// Inclusive lower bound.
    pub lower: Option<Vec<u8>>,
    /// Exclusive upper bound.
    pub upper: Option<Vec<u8>>,
    /// Optional byte prefix; empty means no prefix.
    pub prefix: Option<Vec<u8>>,
}

impl ScanBounds {
    /// Empty bounds covering the whole keyspace.
    pub fn new() -> ScanBounds {
        ScanBounds::default()
    }

    /// Bounds covering all keys starting with `prefix`.
    pub fn prefix(prefix: &[u8]) -> ScanBounds {
        ScanBounds {
            prefix: if prefix.is_empty() {
                None
            } else {
                Some(prefix.to_vec())
            },
            ..ScanBounds::default()
        }
    }

    /// Whether `key` lies inside this half-open range and prefix.
    pub(super) fn contains(&self, key: &[u8]) -> bool {
        if let Some(lower) = &self.lower {
            if key < lower.as_slice() {
                return false;
            }
        }
        if let Some(upper) = &self.upper {
            if key >= upper.as_slice() {
                return false;
            }
        }
        if let Some(prefix) = &self.prefix {
            if !prefix.is_empty() && !key.starts_with(prefix) {
                return false;
            }
        }
        true
    }
}

/// Lazy ordered scan over a transaction snapshot plus overlay.
///
/// Yielded items are [`Kv`] entries in ascending user-key order. `next()`
/// returns `Some(Err(_))` once on an underlying iterator error and then ends.
pub struct TxnScanIter {
    /// GC pin for the snapshot sequence (prefix underscore: held for Drop).
    _snap: kv::Snapshot,
    inner: kv::DbIterator,
    /// Sorted mirror entries within bounds; `None` value is a tombstone.
    mirror: VecDeque<(Vec<u8>, Option<Vec<u8>>)>,
    done: bool,
}

impl TxnScanIter {
    fn inner_error(&mut self) -> Option<Error> {
        let err = self.inner.err().cloned();
        match err {
            Some(e) => {
                self.done = true;
                Some(Error::from(e))
            }
            None => None,
        }
    }
}

impl Iterator for TxnScanIter {
    type Item = Result<Kv>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        loop {
            if let Some(err) = self.inner_error() {
                return Some(Err(err));
            }
            let snap = if self.inner.valid() {
                Some((self.inner.key().to_vec(), self.inner.value().to_vec()))
            } else {
                None
            };
            let mirror_key = self.mirror.front().map(|(key, _)| key.clone());
            let take_mirror = match (&mirror_key, &snap) {
                (Some(mk), Some((sk, _))) => mk <= sk,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => {
                    self.done = true;
                    return None;
                }
            };
            if take_mirror {
                let Some((mk, mv)) = self.mirror.pop_front() else {
                    self.done = true;
                    return None;
                };
                if let Some((sk, _)) = &snap {
                    if *sk == mk {
                        // Mirror wins for this key; consume snapshot copy.
                        if let Err(err) = self.inner.next() {
                            self.done = true;
                            return Some(Err(Error::from(err)));
                        }
                    }
                }
                if let Some(value) = mv {
                    return Some(Ok(Kv { key: mk, value }));
                }
                // Tombstone or a merge that materialized to absent: skip only.
                continue;
            }
            let Some((sk, sv)) = snap else {
                self.done = true;
                return None;
            };
            if let Err(err) = self.inner.next() {
                self.done = true;
                return Some(Err(Error::from(err)));
            }
            return Some(Ok(Kv { key: sk, value: sv }));
        }
    }
}

impl Txn {
    /// Create a lazy ordered scan over snapshot rows + buffered overlay.
    ///
    /// `bounds` are half-open `[lower, upper)` and optional prefix. The
    /// snapshot is pinned independently for the iterator's lifetime.
    pub fn scan_bounds_iter(&self, bounds: &ScanBounds) -> Result<TxnScanIter> {
        self.scan_bounds_iter_with_filter(bounds, None)
    }

    /// Like [`Txn::scan_bounds_iter`], optionally skipping snapshot data blocks
    /// via `block_filter` (overlay/mirror entries are never filtered).
    ///
    /// The filter is a pure metadata predicate owned by the KV iterator; it
    /// cannot observe or mutate transaction state.
    pub fn scan_bounds_iter_with_filter(
        &self,
        bounds: &ScanBounds,
        block_filter: Option<kv::BlockFilterFn>,
    ) -> Result<TxnScanIter> {
        self.check_active()?;

        // Collect the visible mirror result for keys in bounds first.
        // Mirror maps are small (transaction-local writes), and materializing
        // merges may need the committed snapshot base for keys without an
        // owned base value.
        let mut mirror: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        for (key, m) in &self.mirror {
            if !bounds.contains(key) {
                continue;
            }
            let snap_base = if m.base.is_none() && !m.deleted && !m.merges.is_empty() {
                match self.db.get_at(key, self.begin_seq) {
                    Ok(value) => Some(value),
                    Err(kv::Error::NotFound) => None,
                    Err(err) => return Err(Error::from(err)),
                }
            } else {
                None
            };
            let built = self.materialize(snap_base.as_deref(), m)?;
            mirror.push((key.clone(), built));
        }
        mirror.sort_by(|a, b| a.0.cmp(&b.0));

        let _snap = self.db.pin_snapshot_at(self.begin_seq)?;
        let opts = kv::IterOptions {
            lower: bounds.lower.clone(),
            upper: bounds.upper.clone(),
            prefix: bounds.prefix.clone().filter(|prefix| !prefix.is_empty()),
            block_filter,
            // Some(0) is meaningful: an empty snapshot must see nothing.
            snapshot: Some(self.begin_seq),
            ..kv::IterOptions::default()
        };
        let mut inner = self.db.new_iter(opts)?;
        inner.seek_to_first()?;
        if let Some(err) = inner.err() {
            return Err(Error::from(err.clone()));
        }

        Ok(TxnScanIter {
            _snap,
            inner,
            mirror: VecDeque::from(mirror),
            done: false,
        })
    }

    /// Materialize all visible keys in `bounds` in ascending key order.
    ///
    /// Equivalent to draining [`Txn::scan_bounds_iter`].
    pub fn scan_bounds(&self, bounds: &ScanBounds) -> Result<Vec<Kv>> {
        let mut out = Vec::new();
        for item in self.scan_bounds_iter(bounds)? {
            out.push(item?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_bounds_contains_checks_all_constraints() {
        let b = ScanBounds {
            lower: Some(b"b".to_vec()),
            upper: Some(b"d".to_vec()),
            prefix: Some(b"c".to_vec()),
        };
        assert!(!b.contains(b"a"));
        assert!(!b.contains(b"b"));
        assert!(b.contains(b"c"));
        assert!(b.contains(b"cx"));
        assert!(b.contains(b"cz"));
        assert!(!b.contains(b"d"));
        assert!(!b.contains(b"aa"));
    }
}
