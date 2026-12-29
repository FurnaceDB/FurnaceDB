//! Lazy merged DB iterator (PR #1 lazy merge iterator).
//!
//! 对应 Zig: `src/kv/lazy_iter.zig`；对应 Go: `kv/lazy_iter.go`。
//!
//! Memtable snapshots are owned sources while SSTables are read block-by-block
//! through [`crate::table_reader::BlockIterator`]. Only the current user-key
//! group is resolved; reverse iteration discovers the previous group with
//! `SeekLT` and then re-seeks forward to materialize it.

use std::sync::Arc;

use crate::blob::decode_blob_handle_strict;
use crate::errors::{Error, Result};
use crate::iterator::TableFilterFn;
use crate::keys::{
    compare_user, decode_internal_parts, encode_trailer, Kind, SequenceNum, MAX_SEQUENCE_NUM,
    TRAILER_LEN,
};
use crate::merge_iter::{MergeIter, OwnedEntry};
use crate::merger::{Merger, DEFAULT_MERGER};
use crate::table_reader::TableReader;

/// Callback resolving blob handles to values (provided by the DB).
pub type ResolveFunc = Arc<dyn Fn(&[u8], &[u8], SequenceNum) -> Result<Vec<u8>> + Send + Sync>;

/// Lazy iterator construction options.
#[derive(Clone)]
pub struct LazyIterOptions {
    pub snapshot: SequenceNum,
    pub merger: Option<Merger>,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub table_filter: Option<TableFilterFn>,
}

impl Default for LazyIterOptions {
    fn default() -> Self {
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: None,
            lower: None,
            upper: None,
            prefix: None,
            table_filter: None,
        }
    }
}

fn prefix_successor(pfx: &[u8]) -> Option<Vec<u8>> {
    for i in (0..pfx.len()).rev() {
        if pfx[i] != 0xff {
            let mut out = pfx[..=i].to_vec();
            out[i] += 1;
            return Some(out);
        }
    }
    None
}

fn make_low_bound(user: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(user.len() + TRAILER_LEN);
    out.extend_from_slice(user);
    let mut tr = [0u8; TRAILER_LEN];
    encode_trailer(&mut tr, MAX_SEQUENCE_NUM, Kind(0xff));
    out.extend_from_slice(&tr);
    out
}

/// Lazy merged DB iterator.
pub struct LazyIterator {
    merge: MergeIter,
    resolver: Option<ResolveFunc>,
    merger: Merger,
    table_filter: Option<TableFilterFn>,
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

impl LazyIterator {
    /// Create an empty lazy iterator (sources added separately).
    pub fn new(opts: LazyIterOptions, resolver: Option<ResolveFunc>) -> Self {
        let merger = opts.merger.unwrap_or(DEFAULT_MERGER);
        let (prefix, prefix_hi) = match opts.prefix {
            Some(p) if !p.is_empty() => {
                let hi = prefix_successor(&p);
                (Some(p), hi)
            }
            _ => (None, None),
        };
        LazyIterator {
            merge: MergeIter::new(),
            resolver,
            merger,
            table_filter: opts.table_filter,
            snapshot: opts.snapshot,
            lower: opts.lower,
            upper: opts.upper,
            prefix,
            prefix_hi,
            cur_key: Vec::new(),
            cur_value: Vec::new(),
            valid: false,
            err: None,
        }
    }

    /// Drop all underlying table sources (RAII also closes handles on drop).
    pub fn close(&mut self) {
        self.merge.close();
    }

    /// Add a sorted owned source.
    pub fn add_owned_entries(&mut self, entries: Vec<OwnedEntry>) {
        self.merge.add_owned_entries(entries);
    }

    /// Add an SST source (takes ownership; `Arc<TableReader>` accepted).
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R) {
        self.merge.add_table_reader(reader);
    }

    fn free_current(&mut self) {
        self.cur_key = Vec::new();
        self.cur_value = Vec::new();
        self.valid = false;
    }

    fn fail(&mut self, err: Error) {
        self.free_current();
        if self.err.is_none() {
            self.err = Some(err);
        }
    }

    /// First deferred error (I/O, bad block, bad blob), if any.
    pub fn err(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Whether the cursor points at a visible key.
    pub fn valid(&self) -> bool {
        self.valid
    }

    /// Current user key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        &self.cur_key
    }

    /// Current resolved value (empty slice when invalid or empty value).
    pub fn value(&self) -> &[u8] {
        &self.cur_value
    }

    fn effective_lower(&self) -> Option<&[u8]> {
        let mut res = self.lower.as_deref();
        if let Some(p) = self.prefix.as_deref() {
            if res.is_none_or(|r| compare_user(p, r).is_gt()) {
                res = Some(p);
            }
        }
        res
    }

    fn effective_upper(&self) -> Option<&[u8]> {
        let mut res = self.upper.as_deref();
        if let Some(hi) = self.prefix_hi.as_deref() {
            if res.is_none_or(|r| compare_user(hi, r).is_lt()) {
                res = Some(hi);
            }
        }
        res
    }

    fn resolve_value(&self, user_key: &[u8], raw: &[u8], seq: SequenceNum) -> Result<Vec<u8>> {
        if decode_blob_handle_strict(raw)?.is_none() {
            return Ok(raw.to_vec());
        }
        match &self.resolver {
            Some(r) => r(user_key, raw, seq),
            None => Err(Error::Corruption),
        }
    }

    fn drain_group(&mut self, user_key: &[u8]) -> Result<()> {
        while self.merge.valid() {
            let same = {
                let (u, _, _) =
                    decode_internal_parts(self.merge.key()).map_err(|_| Error::Corruption)?;
                u == user_key
            };
            if !same {
                break;
            }
            self.merge.advance()?;
        }
        Ok(())
    }

    fn collect_group(&mut self, user_key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut merges: Vec<Vec<u8>> = Vec::new();
        let mut result: Option<Vec<u8>> = None;
        let mut terminated = false;
        let mut deleted = false;
        while self.merge.valid() {
            let (same, seq, kind) = {
                let (u, s, k) =
                    decode_internal_parts(self.merge.key()).map_err(|_| Error::Corruption)?;
                (u == user_key, s, k)
            };
            if !same {
                break;
            }
            let raw = self.merge.value().to_vec();
            if !terminated && seq <= self.snapshot {
                match kind {
                    Kind::SET => {
                        let base = self.resolve_value(user_key, &raw, seq)?;
                        result = self.merger.assemble(Some(&base), &merges)?;
                        terminated = true;
                    }
                    Kind::MERGE => {
                        let mv = self.resolve_value(user_key, &raw, seq)?;
                        merges.push(mv);
                    }
                    Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {
                        deleted = true;
                        terminated = true;
                    }
                    _ => {}
                }
            }
            self.merge.advance()?;
        }
        if terminated {
            if deleted {
                return Ok(None);
            }
            return Ok(result);
        }
        if !merges.is_empty() {
            return self.merger.assemble(None, &merges);
        }
        Ok(None)
    }

    fn advance_forward(&mut self) -> Result<()> {
        loop {
            if !self.merge.valid() {
                self.valid = false;
                return Ok(());
            }
            let uk = {
                let (u, _, _) =
                    decode_internal_parts(self.merge.key()).map_err(|_| Error::Corruption)?;
                u.to_vec()
            };
            let over_upper = match self.effective_upper() {
                Some(up) => compare_user(&uk, up).is_ge(),
                None => false,
            };
            if over_upper {
                self.valid = false;
                return Ok(());
            }
            let mut skip = false;
            if let Some(lo) = self.effective_lower() {
                if compare_user(&uk, lo).is_lt() {
                    skip = true;
                }
            }
            if !skip {
                if let Some(pfx) = self.prefix.as_deref() {
                    if !uk.starts_with(pfx) {
                        skip = true;
                    }
                }
            }
            if !skip {
                if let Some(f) = self.table_filter.clone() {
                    if !f(&uk) {
                        skip = true;
                    }
                }
            }
            if skip {
                self.drain_group(&uk)?;
                continue;
            }
            let val = self.collect_group(&uk)?;
            if let Some(val) = val {
                self.cur_key = uk;
                self.cur_value = val;
                self.valid = true;
                return Ok(());
            }
        }
    }

    fn do_seek_to_first(&mut self) -> Result<()> {
        let start = self.effective_lower().map(|b| b.to_vec());
        if let (Some(up), Some(start)) = (self.effective_upper().map(|b| b.to_vec()), &start) {
            if compare_user(start, &up).is_ge() {
                return Ok(());
            }
        }
        if let Some(start) = start {
            let bound = make_low_bound(&start);
            self.merge.seek_ge(&bound)?;
        } else {
            self.merge.seek_to_first()?;
        }
        self.advance_forward()
    }

    fn do_seek_ge(&mut self, target: &[u8]) -> Result<()> {
        let mut start = target.to_vec();
        if let Some(lo) = self.effective_lower() {
            if compare_user(lo, &start).is_gt() {
                start = lo.to_vec();
            }
        }
        if let Some(up) = self.effective_upper() {
            if compare_user(&start, up).is_ge() {
                return Ok(());
            }
        }
        let bound = make_low_bound(&start);
        self.merge.seek_ge(&bound)?;
        self.advance_forward()
    }

    fn seek_reverse_below(&mut self, user: &[u8]) -> Result<()> {
        let bound = make_low_bound(user);
        self.merge.seek_all_lt(&bound)
    }

    fn find_reverse(&mut self, target: Option<&[u8]>) -> Result<bool> {
        let lo_bound = self.effective_lower().map(|b| b.to_vec());
        let up_bound = self.effective_upper().map(|b| b.to_vec());
        let prefix = self.prefix.clone();
        let prefix_hi = self.prefix_hi.clone();
        let table_filter = self.table_filter.clone();

        let mut init_bound: Option<Vec<u8>> = target.map(|t| t.to_vec());
        if let Some(up) = &up_bound {
            if init_bound
                .as_ref()
                .is_none_or(|b| compare_user(up, b).is_lt())
            {
                init_bound = Some(up.clone());
            }
        }
        if let Some(bound) = init_bound {
            if let Some(lo) = &lo_bound {
                if compare_user(&bound, lo).is_le() {
                    return Ok(false);
                }
            }
            let b = make_low_bound(&bound);
            self.merge.seek_all_lt(&b)?;
        } else {
            self.merge.seek_all_last()?;
        }
        loop {
            let Some(idx) = self.merge.max_current_index()? else {
                self.valid = false;
                return Ok(false);
            };
            let uk = {
                let (u, _, _) = decode_internal_parts(self.merge.source_key(idx))
                    .map_err(|_| Error::Corruption)?;
                u.to_vec()
            };
            if let Some(lo) = &lo_bound {
                if compare_user(&uk, lo).is_lt() {
                    self.valid = false;
                    return Ok(false);
                }
            }
            if let Some(up) = &up_bound {
                if compare_user(&uk, up).is_ge() {
                    self.seek_reverse_below(&uk)?;
                    continue;
                }
            }
            if let Some(pfx) = &prefix {
                if !uk.starts_with(pfx) {
                    if compare_user(&uk, pfx).is_lt() {
                        self.valid = false;
                        return Ok(false);
                    }
                    if let Some(hi) = &prefix_hi {
                        if compare_user(&uk, hi).is_ge() {
                            self.seek_reverse_below(hi)?;
                            continue;
                        }
                    }
                    self.seek_reverse_below(&uk)?;
                    continue;
                }
            }
            if let Some(f) = &table_filter {
                if !f(&uk) {
                    self.seek_reverse_below(&uk)?;
                    continue;
                }
            }
            let cand = uk;
            let bound = make_low_bound(&cand);
            self.merge.seek_ge(&bound)?;
            let val = self.collect_group(&cand)?;
            if let Some(val) = val {
                self.cur_key = cand;
                self.cur_value = val;
                self.valid = true;
                return Ok(true);
            }
            self.seek_reverse_below(&cand)?;
        }
    }

    fn check_err(&self) -> Result<()> {
        match &self.err {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    /// Position at the first visible key.
    pub fn seek_to_first(&mut self) -> Result<()> {
        self.check_err()?;
        self.free_current();
        match self.do_seek_to_first() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Position at the last visible key.
    pub fn seek_to_last(&mut self) -> Result<()> {
        self.check_err()?;
        self.free_current();
        match self.find_reverse(None) {
            Ok(_) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Position at the first visible key `>= target`.
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        self.check_err()?;
        self.free_current();
        match self.do_seek_ge(target) {
            Ok(()) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Position at the last visible key strictly `< target`.
    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        self.check_err()?;
        self.free_current();
        match self.find_reverse(Some(target)) {
            Ok(_) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Advance one visible key.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        self.check_err()?;
        if !self.valid {
            return Ok(());
        }
        self.free_current();
        match self.advance_forward() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Step back one visible key (repositions by forward re-seek).
    pub fn prev(&mut self) -> Result<()> {
        self.check_err()?;
        if !self.valid {
            return Ok(());
        }
        let bound = self.cur_key.clone();
        self.free_current();
        match self.find_reverse(Some(&bound)) {
            Ok(_) => Ok(()),
            Err(e) => {
                self.fail(e.clone());
                Err(e)
            }
        }
    }

    /// Tighten bounds (only tightening is allowed; invalidates position).
    pub fn set_bounds(&mut self, lower: Option<&[u8]>, upper: Option<&[u8]>) {
        if self.err.is_some() {
            return;
        }
        self.free_current();
        if let Some(lo) = lower {
            if self
                .lower
                .as_deref()
                .is_none_or(|cur| compare_user(lo, cur).is_gt())
            {
                self.lower = Some(lo.to_vec());
            }
        }
        if let Some(up) = upper {
            if self
                .upper
                .as_deref()
                .is_none_or(|cur| compare_user(up, cur).is_lt())
            {
                self.upper = Some(up.to_vec());
            }
        }
    }

    /// Deep-clone sources and current cursor state.
    pub fn clone_iter(&self) -> Result<LazyIterator> {
        let out_opts = LazyIterOptions {
            snapshot: self.snapshot,
            merger: Some(self.merger),
            lower: self.lower.clone(),
            upper: self.upper.clone(),
            prefix: self.prefix.clone(),
            table_filter: self.table_filter.clone(),
        };
        let mut out = LazyIterator::new(out_opts, self.resolver.clone());
        out.merge = self.merge.try_clone()?;
        out.cur_key = self.cur_key.clone();
        out.cur_value = self.cur_value.clone();
        out.valid = self.valid;
        out.err = self.err.clone();
        Ok(out)
    }
}

/// Create an empty lazy iterator.
pub fn new_lazy_iterator(opts: LazyIterOptions, resolver: Option<ResolveFunc>) -> LazyIterator {
    LazyIterator::new(opts, resolver)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind as K};
    use crate::sstable::TableBuilder;

    fn mk_entries(mut items: Vec<OwnedEntry>) -> Vec<OwnedEntry> {
        items.sort_by(|a, b| crate::keys::compare_encoded(&a.enc_key, &b.enc_key));
        items
    }

    fn entry(user: &str, seq: SequenceNum, kind: K, value: &str) -> OwnedEntry {
        OwnedEntry {
            enc_key: encode_key(user.as_bytes(), seq, kind),
            value: value.as_bytes().to_vec(),
        }
    }

    fn collect_iter(l: &mut LazyIterator, backward: bool) -> Vec<String> {
        let mut out = Vec::new();
        if backward {
            l.seek_to_last().unwrap();
            while l.valid() {
                out.push(format!(
                    "{}={}",
                    String::from_utf8_lossy(l.key()),
                    String::from_utf8_lossy(l.value())
                ));
                l.prev().unwrap();
            }
        } else {
            l.seek_to_first().unwrap();
            while l.valid() {
                out.push(format!(
                    "{}={}",
                    String::from_utf8_lossy(l.key()),
                    String::from_utf8_lossy(l.value())
                ));
                l.next().unwrap();
            }
        }
        assert!(l.err().is_none(), "iterator err: {:?}", l.err());
        out
    }

    fn new_test_lazy(opts: LazyIterOptions) -> LazyIterator {
        let mut l = LazyIterator::new(opts, None);
        l.add_owned_entries(mk_entries(vec![
            entry("a", 5, K::SET, "a5"),
            entry("b", 3, K::MERGE, "m3"),
            entry("c", 1, K::SET, "c1"),
            entry("d", 9, K::SET, "d9"),
        ]));
        l.add_owned_entries(mk_entries(vec![
            entry("a", 3, K::SET, "a3"),
            entry("b", 2, K::SET, "b2"),
            entry("c", 4, K::DEL, ""),
            entry("e", 1, K::SET, "e1"),
        ]));
        l
    }

    #[test]
    fn lazy_iterator_forward_backward_and_seek() {
        let mut l = new_test_lazy(LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        });
        let want = ["a=a5", "b=b2,m3", "d=d9", "e=e1"];
        let fwd = collect_iter(&mut l, false);
        assert_eq!(fwd, want);
        let bwd = collect_iter(&mut l, true);
        let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
        assert_eq!(bwd, want_rev);

        l.seek_ge(b"b").unwrap();
        assert!(l.valid());
        assert_eq!(l.key(), b"b");
        assert_eq!(l.value(), b"b2,m3");
        l.next().unwrap();
        assert_eq!(l.key(), b"d");
        l.prev().unwrap();
        assert_eq!(l.key(), b"b");
        l.prev().unwrap();
        assert_eq!(l.key(), b"a");
        l.prev().unwrap();
        assert!(!l.valid());
        l.seek_lt(b"d").unwrap();
        assert_eq!(l.key(), b"b");
        l.seek_ge(b"zzz").unwrap();
        assert!(!l.valid());
        l.seek_lt(b"a").unwrap();
        assert!(!l.valid());

        l.seek_ge(b"b").unwrap();
        let mut c = l.clone_iter().unwrap();
        assert!(c.valid());
        assert_eq!(c.key(), b"b");
        l.next().unwrap();
        c.next().unwrap();
        assert_eq!(l.key(), b"d");
        assert_eq!(c.key(), b"d");
    }

    #[test]
    fn lazy_iterator_bounds_prefix_filter_set_bounds() {
        let mut l = new_test_lazy(LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            lower: Some(b"b".to_vec()),
            upper: Some(b"e".to_vec()),
            ..Default::default()
        });
        let got = collect_iter(&mut l, false);
        assert_eq!(got, ["b=b2,m3", "d=d9"]);
        l.set_bounds(Some(b"c"), Some(b"e"));
        assert_eq!(collect_iter(&mut l, false), ["d=d9"]);
        l.set_bounds(Some(b"a"), Some(b"z"));
        assert_eq!(collect_iter(&mut l, false), ["d=d9"]);

        let mut lp = new_test_lazy(LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            prefix: Some(b"a".to_vec()),
            ..Default::default()
        });
        assert_eq!(collect_iter(&mut lp, false), ["a=a5"]);

        let mut lf = new_test_lazy(LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
            ..Default::default()
        });
        let want = ["a=a5", "d=d9", "e=e1"];
        let f = collect_iter(&mut lf, false);
        let b = collect_iter(&mut lf, true);
        assert_eq!(f, want);
        let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
        assert_eq!(b, want_rev);
    }

    #[test]
    fn lazy_iterator_snapshot_and_empty_value() {
        let mut ls = new_test_lazy(LazyIterOptions {
            snapshot: 2,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        });
        assert_eq!(collect_iter(&mut ls, false), ["b=b2", "c=c1", "e=e1"]);

        let mut le = LazyIterator::new(
            LazyIterOptions {
                snapshot: MAX_SEQUENCE_NUM,
                merger: Some(DEFAULT_MERGER),
                ..Default::default()
            },
            None,
        );
        le.add_owned_entries(vec![entry("e", 1, K::SET, "")]);
        assert_eq!(collect_iter(&mut le, false), ["e="]);
        le.seek_to_first().unwrap();
        assert!(le.valid());
        assert!(le.value().is_empty());
    }

    #[test]
    fn lazy_iterator_with_table_source() {
        let mut b = TableBuilder::new(64);
        for (u, s, kind, v) in [
            ("a", 5u64, K::SET, "a5"),
            ("b", 4, K::SET, "b4"),
            ("c", 3, K::SET, "c3"),
            ("d", 2, K::SET, "d2"),
        ] {
            b.add(&encode_key(u.as_bytes(), s, kind), v.as_bytes())
                .unwrap();
        }
        let data = b.finish().unwrap();
        let tr = crate::table_reader::open_table_reader(data).unwrap();

        let mut l = LazyIterator::new(
            LazyIterOptions {
                snapshot: MAX_SEQUENCE_NUM,
                merger: Some(DEFAULT_MERGER),
                ..Default::default()
            },
            None,
        );
        l.add_table_reader(tr.clone());
        l.add_owned_entries(mk_entries(vec![
            entry("e", 1, K::SET, "e1"),
            entry("b", 6, K::SET, "b6"),
        ]));
        assert_eq!(
            collect_iter(&mut l, false),
            ["a=a5", "b=b6", "c=c3", "d=d2", "e=e1"]
        );

        let mut l2 = LazyIterator::new(
            LazyIterOptions {
                snapshot: 4,
                merger: Some(DEFAULT_MERGER),
                ..Default::default()
            },
            None,
        );
        l2.add_table_reader(tr.clone());
        l2.add_owned_entries(mk_entries(vec![entry("e", 1, K::SET, "e1")]));
        let want = ["b=b4", "c=c3", "d=d2", "e=e1"];
        assert_eq!(collect_iter(&mut l2, false), want);
        let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
        assert_eq!(collect_iter(&mut l2, true), want_rev);
    }

    #[test]
    fn lazy_iterator_empty_key_prev_and_seek_lt_nil() {
        let new_iter = || {
            let mut l = LazyIterator::new(
                LazyIterOptions {
                    snapshot: MAX_SEQUENCE_NUM,
                    merger: Some(DEFAULT_MERGER),
                    ..Default::default()
                },
                None,
            );
            l.add_owned_entries(vec![
                OwnedEntry {
                    enc_key: encode_key(b"", 1, K::SET),
                    value: b"empty".to_vec(),
                },
                OwnedEntry {
                    enc_key: encode_key(b"a", 1, K::SET),
                    value: b"a".to_vec(),
                },
            ]);
            l
        };
        let mut l = new_iter();
        l.seek_to_first().unwrap();
        assert!(l.valid());
        assert!(l.key().is_empty());
        assert_eq!(l.value(), b"empty");
        l.prev().unwrap();
        assert!(!l.valid());
        assert!(l.err().is_none());
        l.seek_lt(&[]).unwrap();
        assert!(!l.valid());
        assert!(l.err().is_none());
        l.seek_to_first().unwrap();
        l.next().unwrap();
        assert!(l.valid());
        assert_eq!(l.key(), b"a");
        l.prev().unwrap();
        assert!(l.valid());
        assert!(l.key().is_empty());
    }

    #[test]
    fn lazy_iterator_surfaces_blob_resolution_errors() {
        // Without a resolver, a blob handle value is corruption.
        let h = crate::blob::BlobHandle {
            file_num: 1,
            offset: 0,
            len: 3,
        };
        let mut l = LazyIterator::new(
            LazyIterOptions {
                snapshot: MAX_SEQUENCE_NUM,
                merger: Some(DEFAULT_MERGER),
                ..Default::default()
            },
            None,
        );
        l.add_owned_entries(vec![OwnedEntry {
            enc_key: encode_key(b"bk", 1, K::SET),
            value: h.encode_bytes(),
        }]);
        assert!(l.seek_to_first().is_err());
        assert_eq!(l.err(), Some(&Error::Corruption));
        assert!(!l.valid());
    }

    #[test]
    fn lazy_iterator_honors_merger_none_hiding_key() {
        fn hide_all(
            base: Option<&[u8]>,
            merges: &[Vec<u8>],
        ) -> crate::errors::Result<Option<Vec<u8>>> {
            if merges.is_empty() {
                Ok(base.map(|b| b.to_vec()))
            } else {
                Ok(None)
            }
        }
        let mut l = LazyIterator::new(
            LazyIterOptions {
                snapshot: MAX_SEQUENCE_NUM,
                merger: Some(Merger {
                    name: "hide",
                    assemble: hide_all,
                }),
                ..Default::default()
            },
            None,
        );
        l.add_owned_entries(vec![
            OwnedEntry {
                enc_key: encode_key(b"a", 3, K::MERGE),
                value: b"m".to_vec(),
            },
            OwnedEntry {
                enc_key: encode_key(b"a", 2, K::SET),
                value: b"base".to_vec(),
            },
            OwnedEntry {
                enc_key: encode_key(b"b", 1, K::SET),
                value: b"keep".to_vec(),
            },
        ]);
        l.seek_to_first().unwrap();
        assert!(l.valid());
        assert_eq!(l.key(), b"b");
        assert_eq!(l.value(), b"keep");
        l.next().unwrap();
        assert!(!l.valid());
    }

    #[test]
    fn default_options_see_latest_snapshot() {
        assert_eq!(LazyIterOptions::default().snapshot, MAX_SEQUENCE_NUM);
        let mut l = LazyIterator::new(LazyIterOptions::default(), None);
        l.add_owned_entries(mk_entries(vec![entry("k", 7, K::SET, "v7")]));
        l.seek_to_first().unwrap();
        assert!(l.valid());
        assert_eq!(l.value(), b"v7");
    }
}
