//! Range tombstones and range-key stores.
//!
//! 对应 Zig: `src/kv/keyspan.zig`；对应 Go: `kv/keyspan.go`。

use crate::errors::{Error, Result};
use crate::keys::{compare_user, SequenceNum};

/// Range tombstone active over `[start, end)` at sequence `seq`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RangeDel {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub seq: SequenceNum,
}

impl RangeDel {
    /// Whether this tombstone hides `user_key` at `snapshot`.
    pub fn covers(&self, user_key: &[u8], snapshot: SequenceNum) -> bool {
        if self.seq > snapshot {
            return false;
        }
        if compare_user(user_key, &self.start).is_lt() {
            return false;
        }
        if compare_user(user_key, &self.end).is_ge() {
            return false;
        }
        true
    }
}

/// Range-key record kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RangeKeyKind(pub u8);

impl RangeKeyKind {
    pub const SET: RangeKeyKind = RangeKeyKind(1);
    pub const UNSET: RangeKeyKind = RangeKeyKind(2);
    pub const DEL: RangeKeyKind = RangeKeyKind(3);
}

/// Range-key record over `[start, end)` at `seq`.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RangeKey {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub suffix: Vec<u8>,
    pub value: Vec<u8>,
    pub seq: SequenceNum,
    pub kind: RangeKeyKind,
}

impl RangeKey {
    /// Whether this record covers `key` at `snapshot`.
    pub fn covers(&self, key: &[u8], snapshot: SequenceNum) -> bool {
        if self.seq > snapshot {
            return false;
        }
        if compare_user(key, &self.start).is_lt() {
            return false;
        }
        if compare_user(key, &self.end).is_ge() {
            return false;
        }
        true
    }
}

/// Ordered range-deletion store with snapshot-aware coverage queries.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RangeDelStore {
    pub spans: Vec<RangeDel>,
}

impl RangeDelStore {
    /// Add a tombstone (empty/inverted ranges are ignored).
    pub fn add(&mut self, start: &[u8], end: &[u8], seq: SequenceNum) -> Result<()> {
        if compare_user(start, end).is_ge() {
            return Ok(());
        }
        self.spans.push(RangeDel {
            start: start.to_vec(),
            end: end.to_vec(),
            seq,
        });
        Ok(())
    }

    /// Whether any tombstone hides `key` at `snapshot`.
    pub fn covers(&self, key: &[u8], snapshot: SequenceNum) -> bool {
        self.spans.iter().any(|r| r.covers(key, snapshot))
    }

    /// Number of stored tombstones.
    pub fn count(&self) -> usize {
        self.spans.len()
    }
}

/// Ordered range-key record store.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RangeKeyStore {
    pub spans: Vec<RangeKey>,
}

impl RangeKeyStore {
    /// Record a range-key SET.
    pub fn range_key_set(
        &mut self,
        start: &[u8],
        end: &[u8],
        suffix: &[u8],
        value: &[u8],
        seq: SequenceNum,
    ) -> Result<()> {
        if compare_user(start, end).is_ge() {
            return Err(Error::EmptyRange);
        }
        self.spans.push(RangeKey {
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: suffix.to_vec(),
            value: value.to_vec(),
            seq,
            kind: RangeKeyKind::SET,
        });
        Ok(())
    }

    /// Record a range-key UNSET for `suffix`.
    pub fn range_key_unset(
        &mut self,
        start: &[u8],
        end: &[u8],
        suffix: &[u8],
        seq: SequenceNum,
    ) -> Result<()> {
        if compare_user(start, end).is_ge() {
            return Err(Error::EmptyRange);
        }
        self.spans.push(RangeKey {
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: suffix.to_vec(),
            value: Vec::new(),
            seq,
            kind: RangeKeyKind::UNSET,
        });
        Ok(())
    }

    /// Record a whole-range range-key DELETE.
    pub fn range_key_delete(&mut self, start: &[u8], end: &[u8], seq: SequenceNum) -> Result<()> {
        if compare_user(start, end).is_ge() {
            return Err(Error::EmptyRange);
        }
        self.spans.push(RangeKey {
            start: start.to_vec(),
            end: end.to_vec(),
            suffix: Vec::new(),
            value: Vec::new(),
            seq,
            kind: RangeKeyKind::DEL,
        });
        Ok(())
    }

    /// Return the newest visible active SET covering `key` at `snapshot`.
    ///
    /// A SET is suppressed by a newer visible UNSET for the same suffix or a
    /// newer visible whole-range DELETE covering `key`.
    pub fn lookup(&self, key: &[u8], snapshot: SequenceNum) -> Option<RangeKey> {
        let visible: Vec<&RangeKey> = self
            .spans
            .iter()
            .filter(|r| r.covers(key, snapshot))
            .collect();
        let mut sets: Vec<&RangeKey> = visible
            .iter()
            .copied()
            .filter(|r| r.kind == RangeKeyKind::SET)
            .collect();
        sets.sort_by_key(|a| std::cmp::Reverse(a.seq));
        for set in sets {
            let deleted = visible.iter().any(|r| {
                r.seq > set.seq
                    && match r.kind {
                        RangeKeyKind::DEL => true,
                        RangeKeyKind::UNSET => r.suffix == set.suffix,
                        _ => false,
                    }
            });
            if !deleted {
                return Some(set.clone());
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyspan_stores() {
        let mut ds = RangeDelStore::default();
        ds.add(b"b", b"d", 10).unwrap();
        assert!(ds.covers(b"c", 10));
        assert!(!ds.covers(b"a", 10));
        assert!(!ds.covers(b"d", 10));
        assert!(!ds.covers(b"c", 9));
        assert_eq!(ds.count(), 1);
        // Empty range is ignored.
        ds.add(b"d", b"b", 20).unwrap();
        assert_eq!(ds.count(), 1);

        let mut ks = RangeKeyStore::default();
        ks.range_key_set(b"a", b"z", b"@1", b"v1", 5).unwrap();
        assert_eq!(ks.lookup(b"m", 10).unwrap().value, b"v1");
        assert!(ks.lookup(b"m", 4).is_none());
        assert!(ks.lookup(b"zz", 10).is_none());
        // UNSET suppresses only its own suffix; DEL suppresses all older SETs.
        ks.range_key_set(b"a", b"z", b"@2", b"v2", 6).unwrap();
        ks.range_key_set(b"a", b"z", b"@1", b"v3", 7).unwrap();
        ks.range_key_unset(b"a", b"z", b"@1", 8).unwrap();
        assert_eq!(ks.lookup(b"m", 10).unwrap().suffix, b"@2");
        assert_eq!(ks.lookup(b"m", 8).unwrap().suffix, b"@2");
        assert_eq!(ks.lookup(b"m", 7).unwrap().suffix, b"@1");
        ks.range_key_set(b"a", b"z", b"@3", b"v4", 9).unwrap();
        ks.range_key_delete(b"a", b"z", 10).unwrap();
        assert!(ks.lookup(b"m", 10).is_none());
        assert_eq!(ks.lookup(b"m", 9).unwrap().suffix, b"@3");
        assert_eq!(ks.range_key_delete(b"b", b"a", 1), Err(Error::EmptyRange));
        assert_eq!(
            ks.range_key_unset(b"b", b"b", b"@1", 1),
            Err(Error::EmptyRange)
        );
    }
}
