//! Detached DB iterator with eager (batch/external SST) and lazy (DB scan)
//! backends.
//!
//! 对应 Zig: `src/kv/iterator.zig`；对应 Go: `kv/iterator.go`。

use std::cmp::Ordering;
use std::sync::Arc;

use crate::errors::{Error, Result};
use crate::keys::{
    compare_encoded, compare_user, decode_internal_parts, Kind, SequenceNum, MAX_SEQUENCE_NUM,
};
use crate::lazy_iter::LazyIterator;
use crate::merge_iter::OwnedEntry;
use crate::merger::{Merger, DEFAULT_MERGER};

/// Table/key predicate filter callback.
pub type TableFilterFn = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// Iterator bounds, prefix, filter, snapshot and merger configuration.
///
/// `snapshot: None` means "latest" (`MAX_SEQUENCE_NUM`); `Some(seq)` pins an
/// explicit snapshot including `Some(0)`.
#[derive(Clone, Default)]
pub struct IterOptions {
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub table_filter: Option<TableFilterFn>,
    pub snapshot: Option<SequenceNum>,
    pub merger: Option<Merger>,
}

/// One borrowed-style internal key/value entry supplied to an eager iterator.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BorrowedEntry {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug)]
struct VisibleItem {
    user_key: Vec<u8>,
    value: Vec<u8>,
}

#[derive(Clone)]
struct EagerState {
    items: Vec<VisibleItem>,
    pos: usize,
    valid: bool,
    opts: IterOptions,
}

impl EagerState {
    fn seek_to_first(&mut self) {
        self.pos = 0;
        self.valid = !self.items.is_empty();
    }

    fn seek_to_last(&mut self) {
        if self.items.is_empty() {
            self.valid = false;
            return;
        }
        self.pos = self.items.len() - 1;
        self.valid = true;
    }

    fn seek_ge(&mut self, target: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.items.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_user(&self.items[mid].user_key, target) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        self.pos = lo;
        self.valid = lo < self.items.len();
    }

    fn seek_lt(&mut self, target: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.items.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_user(&self.items[mid].user_key, target) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            self.valid = false;
            return;
        }
        self.pos = lo - 1;
        self.valid = true;
    }

    fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>) {
        self.opts.lower = lower.map(|b| b.to_vec());
        self.opts.upper = upper.map(|b| b.to_vec());
        let mut w = 0usize;
        for i in 0..self.items.len() {
            let keep = {
                let v = &self.items[i];
                let low_ok = lower.is_none_or(|l| compare_user(&v.user_key, l) != Ordering::Less);
                let up_ok = upper.is_none_or(|u| compare_user(&v.user_key, u) == Ordering::Less);
                low_ok && up_ok
            };
            if keep {
                if w != i {
                    let v = self.items[i].clone();
                    self.items[w] = v;
                }
                w += 1;
            }
        }
        self.items.truncate(w);
        self.pos = 0;
        self.valid = false;
    }

    fn next(&mut self) {
        if !self.valid {
            return;
        }
        self.pos += 1;
        if self.pos >= self.items.len() {
            self.valid = false;
        }
    }

    fn prev(&mut self) {
        if !self.valid {
            return;
        }
        if self.pos == 0 {
            self.valid = false;
            return;
        }
        self.pos -= 1;
    }

    fn key(&self) -> &[u8] {
        if !self.valid || self.pos >= self.items.len() {
            return &[];
        }
        &self.items[self.pos].user_key
    }

    fn value(&self) -> &[u8] {
        if !self.valid || self.pos >= self.items.len() {
            return &[];
        }
        &self.items[self.pos].value
    }
}

fn new_eager_state(borrowed: Vec<BorrowedEntry>, mut opts: IterOptions) -> Result<EagerState> {
    let snapshot = opts.snapshot.unwrap_or(MAX_SEQUENCE_NUM);
    let merger = opts.merger.unwrap_or(DEFAULT_MERGER);
    let mut owned: Vec<OwnedEntry> = borrowed
        .into_iter()
        .map(|be| OwnedEntry {
            enc_key: be.enc_key,
            value: be.value,
        })
        .collect();
    owned.sort_by(|a, b| compare_encoded(&a.enc_key, &b.enc_key));

    let mut vis: Vec<VisibleItem> = Vec::new();
    let mut i = 0usize;
    while i < owned.len() {
        let (uk, _, _) = decode_internal_parts(&owned[i].enc_key).map_err(|_| Error::Corruption)?;
        let mut in_bounds = true;
        if let Some(lo) = &opts.lower {
            if compare_user(uk, lo) == Ordering::Less {
                in_bounds = false;
            }
        }
        if let Some(up) = &opts.upper {
            if compare_user(uk, up) != Ordering::Less {
                in_bounds = false;
            }
        }
        if let Some(pfx) = &opts.prefix {
            if !uk.starts_with(pfx) {
                in_bounds = false;
            }
        }
        if let Some(f) = &opts.table_filter {
            if !f(uk) {
                in_bounds = false;
            }
        }
        let uk_owned = uk.to_vec();
        let mut j = i;
        while j < owned.len() {
            let (uj, _, _) =
                decode_internal_parts(&owned[j].enc_key).map_err(|_| Error::Corruption)?;
            if uj != uk {
                break;
            }
            j += 1;
        }
        if in_bounds {
            let mut merge_parts: Vec<Vec<u8>> = Vec::new();
            let mut resolved_del = false;
            let mut k = i;
            while k < j {
                let (_, seq, kind) =
                    decode_internal_parts(&owned[k].enc_key).map_err(|_| Error::Corruption)?;
                if seq > snapshot {
                    k += 1;
                    continue;
                }
                match kind {
                    Kind::SET => {
                        let base = owned[k].value.clone();
                        if let Some(out) = merger.assemble(Some(&base), &merge_parts)? {
                            vis.push(VisibleItem {
                                user_key: uk_owned.clone(),
                                value: out,
                            });
                        }
                        k = j;
                    }
                    Kind::MERGE => {
                        merge_parts.push(owned[k].value.clone());
                        k += 1;
                    }
                    Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {
                        resolved_del = true;
                        break;
                    }
                    _ => {
                        k += 1;
                    }
                }
            }
            if !merge_parts.is_empty() && !resolved_del {
                let mut has_terminator = false;
                for entry in &owned[i..j] {
                    let (_, seq, kind) =
                        decode_internal_parts(&entry.enc_key).map_err(|_| Error::Corruption)?;
                    if seq > snapshot {
                        continue;
                    }
                    if matches!(
                        kind,
                        Kind::SET | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED
                    ) {
                        has_terminator = true;
                        break;
                    }
                }
                if !has_terminator {
                    let out = merger.assemble(None, &merge_parts)?;
                    if let Some(out) = out {
                        vis.push(VisibleItem {
                            user_key: uk_owned.clone(),
                            value: out,
                        });
                    }
                }
            }
        }
        i = j;
    }
    // IterOptions fields are retained for clone/set_bounds compatibility.
    opts.snapshot = Some(snapshot);
    let valid = !vis.is_empty();
    Ok(EagerState {
        items: vis,
        pos: 0,
        valid,
        opts,
    })
}

/// Detached DB iterator supporting eager and lazy backends.
pub struct DbIterator {
    eager: Option<EagerState>,
    lazy: Option<LazyIterator>,
}

/// Alias exported for contract compatibility.
pub type DBIterator = DbIterator;

impl DbIterator {
    /// Construct an eager iterator (Go `NewEagerDBIterator`).
    pub fn new_eager(borrowed: Vec<BorrowedEntry>, opts: IterOptions) -> Result<DbIterator> {
        let state = new_eager_state(borrowed, opts)?;
        Ok(DbIterator {
            eager: Some(state),
            lazy: None,
        })
    }

    /// Wrap a lazy iterator (Go `NewLazyDBIterator`).
    pub fn new_lazy(lazy: LazyIterator) -> DbIterator {
        DbIterator {
            eager: None,
            lazy: Some(lazy),
        }
    }

    /// Whether this iterator has an entry at the current position.
    pub fn valid(&self) -> bool {
        if let Some(l) = &self.lazy {
            return l.valid();
        }
        self.eager.as_ref().map(|e| e.valid).unwrap_or(false)
    }

    /// Current user key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        if let Some(l) = &self.lazy {
            return l.key();
        }
        self.eager.as_ref().map(|e| e.key()).unwrap_or(&[])
    }

    /// Current value (empty slice when invalid or empty value).
    pub fn value(&self) -> &[u8] {
        if let Some(l) = &self.lazy {
            return l.value();
        }
        self.eager.as_ref().map(|e| e.value()).unwrap_or(&[])
    }

    /// Deferred lazy-backend error (always `None` for eager).
    pub fn err(&self) -> Option<&Error> {
        self.lazy.as_ref().and_then(|l| l.err())
    }

    /// Position at the first key.
    pub fn seek_to_first(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_to_first();
        }
        if let Some(e) = &mut self.eager {
            e.seek_to_first();
        }
        Ok(())
    }

    /// Position at the last key.
    pub fn seek_to_last(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_to_last();
        }
        if let Some(e) = &mut self.eager {
            e.seek_to_last();
        }
        Ok(())
    }

    /// Position at the first key `>= target`.
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_ge(target);
        }
        if let Some(e) = &mut self.eager {
            e.seek_ge(target);
        }
        Ok(())
    }

    /// Position at the last key strictly `< target`.
    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.seek_lt(target);
        }
        if let Some(e) = &mut self.eager {
            e.seek_lt(target);
        }
        Ok(())
    }

    /// Alias for [`DbIterator::seek_to_first`].
    pub fn first(&mut self) -> Result<()> {
        self.seek_to_first()
    }

    /// Alias for [`DbIterator::seek_to_last`].
    pub fn last(&mut self) -> Result<()> {
        self.seek_to_last()
    }

    /// Advance one key.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.next();
        }
        if let Some(e) = &mut self.eager {
            e.next();
        }
        Ok(())
    }

    /// Step back one key.
    pub fn prev(&mut self) -> Result<()> {
        if let Some(l) = &mut self.lazy {
            return l.prev();
        }
        if let Some(e) = &mut self.eager {
            e.prev();
        }
        Ok(())
    }

    /// Deep-clone the iterator with independent cursor and buffers.
    pub fn clone_iter(&self) -> Result<DbIterator> {
        if let Some(l) = &self.lazy {
            return Ok(DbIterator {
                eager: None,
                lazy: Some(l.clone_iter()?),
            });
        }
        Ok(DbIterator {
            eager: self.eager.clone(),
            lazy: None,
        })
    }

    /// Tighten bounds (lazy: tightening only; eager filters stored items).
    pub fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>) {
        if let Some(l) = &mut self.lazy {
            l.set_bounds(lower, upper);
        } else if let Some(e) = &mut self.eager {
            e.set_bounds(lower, upper);
        }
    }
}

/// Construct an eager iterator (Go `NewEagerDBIterator`).
pub fn new_eager_db_iterator(
    borrowed: Vec<BorrowedEntry>,
    opts: IterOptions,
) -> Result<DbIterator> {
    DbIterator::new_eager(borrowed, opts)
}

/// Wrap a lazy iterator (Go `NewLazyDBIterator`).
pub fn new_lazy_db_iterator(lazy: LazyIterator) -> DbIterator {
    DbIterator::new_lazy(lazy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};

    fn hide_all(base: Option<&[u8]>, merges: &[Vec<u8>]) -> crate::errors::Result<Option<Vec<u8>>> {
        if merges.is_empty() {
            Ok(base.map(|b| b.to_vec()))
        } else {
            Ok(None)
        }
    }

    fn be(user: &str, seq: SequenceNum, kind: Kind, value: &str) -> BorrowedEntry {
        BorrowedEntry {
            enc_key: encode_key(user.as_bytes(), seq, kind),
            value: value.as_bytes().to_vec(),
        }
    }

    #[test]
    fn eager_iterator_default_options_see_latest() {
        let mut it =
            DbIterator::new_eager(vec![be("k", 5, Kind::SET, "v")], IterOptions::default())
                .unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"k");
        assert_eq!(it.value(), b"v");
        assert!(it.err().is_none());
        assert_eq!(it.clone_iter().unwrap().key(), b"k");
    }

    #[test]
    fn eager_iterator_merge_tombstone_bounds_prefix_snapshot() {
        let entries = vec![
            be("a", 5, Kind::SET, "a5"),
            be("b", 3, Kind::MERGE, "m3"),
            be("b", 2, Kind::SET, "b2"),
            be("c", 4, Kind::DEL, ""),
            be("c", 1, Kind::SET, "c1"),
            be("m", 3, Kind::MERGE, "m2"),
            be("m", 2, Kind::MERGE, "m1"),
            be("z", 1, Kind::SET, ""),
        ];
        let mut it = DbIterator::new_eager(entries.clone(), IterOptions::default()).unwrap();
        let mut got = Vec::new();
        it.seek_to_first().unwrap();
        while it.valid() {
            got.push((
                String::from_utf8_lossy(it.key()).into_owned(),
                String::from_utf8_lossy(it.value()).into_owned(),
            ));
            it.next().unwrap();
        }
        assert_eq!(
            got,
            vec![
                ("a".into(), "a5".into()),
                ("b".into(), "b2,m3".into()),
                ("m".into(), "m1,m2".into()),
                ("z".into(), "".into()),
            ]
        );
        it.seek_to_last().unwrap();
        assert_eq!(it.key(), b"z");
        assert_eq!(it.value(), b"");
        // Prev from normal first, and empty key behavior.
        it.seek_ge(b"b").unwrap();
        assert_eq!(it.key(), b"b");
        it.prev().unwrap();
        assert_eq!(it.key(), b"a");
        it.prev().unwrap();
        assert!(!it.valid());

        // Snapshot 2: a5 hidden, b2 visible, c1 visible, m1 only, z visible.
        let mut snap = DbIterator::new_eager(
            entries.clone(),
            IterOptions {
                snapshot: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
        snap.seek_to_first().unwrap();
        let mut keys = Vec::new();
        while snap.valid() {
            keys.push((snap.key().to_vec(), snap.value().to_vec()));
            snap.next().unwrap();
        }
        assert_eq!(
            keys,
            vec![
                (b"b".to_vec(), b"b2".to_vec()),
                (b"c".to_vec(), b"c1".to_vec()),
                (b"m".to_vec(), b"m1".to_vec()),
                (b"z".to_vec(), b"".to_vec()),
            ]
        );
        // Explicit snapshot 0 sees nothing.
        let mut zero = DbIterator::new_eager(
            entries.clone(),
            IterOptions {
                snapshot: Some(0),
                ..Default::default()
            },
        )
        .unwrap();
        zero.seek_to_first().unwrap();
        assert!(!zero.valid());

        // Bounds/prefix/table filter.
        let mut bounded = DbIterator::new_eager(
            entries.clone(),
            IterOptions {
                lower: Some(b"b".to_vec()),
                upper: Some(b"m".to_vec()),
                ..Default::default()
            },
        )
        .unwrap();
        bounded.seek_to_first().unwrap();
        assert_eq!(bounded.key(), b"b");
        bounded.next().unwrap();
        assert!(!bounded.valid());

        let mut filtered = DbIterator::new_eager(
            entries.clone(),
            IterOptions {
                prefix: Some(b"m".to_vec()),
                ..Default::default()
            },
        )
        .unwrap();
        filtered.seek_to_first().unwrap();
        assert_eq!(filtered.key(), b"m");
        filtered.next().unwrap();
        assert!(!filtered.valid());

        let mut tf = DbIterator::new_eager(
            entries,
            IterOptions {
                table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
                ..Default::default()
            },
        )
        .unwrap();
        tf.seek_to_first().unwrap();
        assert_eq!(tf.key(), b"a");
        tf.next().unwrap();
        assert_eq!(tf.key(), b"m");
    }

    #[test]
    fn eager_iterator_empty_key_and_seek_lt_nil() {
        let mut e = DbIterator::new_eager(
            vec![be("", 1, Kind::SET, "empty"), be("a", 1, Kind::SET, "a")],
            IterOptions::default(),
        )
        .unwrap();
        e.seek_lt(&[]).unwrap();
        assert!(!e.valid());
        e.seek_to_first().unwrap();
        assert!(e.valid());
        assert!(e.key().is_empty());
        assert_eq!(e.value(), b"empty");
        e.prev().unwrap();
        assert!(!e.valid());
        e.next().unwrap();
        assert!(!e.valid()); // invalid stays invalid
        e.seek_to_first().unwrap();
        e.next().unwrap();
        assert_eq!(e.key(), b"a");
        e.prev().unwrap();
        assert!(e.key().is_empty());

        // set_bounds invalidates cursor and filters stored items.
        e.set_bounds(Some(b"a"), None);
        assert!(!e.valid());
        e.seek_to_first().unwrap();
        assert_eq!(e.key(), b"a");
    }

    #[test]
    fn eager_iterator_honors_merger_none_hiding_key() {
        let entries = vec![
            be("a", 3, Kind::MERGE, "m"),
            be("a", 2, Kind::SET, "base"),
            be("b", 1, Kind::SET, "keep"),
        ];
        let mut it = DbIterator::new_eager(
            entries,
            IterOptions {
                merger: Some(Merger {
                    name: "hide",
                    assemble: hide_all,
                }),
                ..Default::default()
            },
        )
        .unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"b");
        assert_eq!(it.value(), b"keep");
        it.next().unwrap();
        assert!(!it.valid());
    }
}
