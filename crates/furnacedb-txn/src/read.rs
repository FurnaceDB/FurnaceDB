//! Read path: overlay materialization, point reads and bounded scans.
//!
//! [`scan`] owns the lazy snapshot+mirror merge iterator; this file keeps
//! point reads, visibility materialization and the `scan_prefix` facade.

use furnacedb_kv as kv;

use crate::error::{Error, Result};

use super::{Kv, MirrorOp, Txn};

mod scan;
pub use scan::{ScanBounds, TxnScanIter};

impl Txn {
    /// Materialize one mirror entry into its visible value, or `None` when the
    /// key is not visible.
    ///
    /// 对应 Go: `Txn.materialize`. `snap_base` is `None` when the snapshot has
    /// no visible value for the key. `merges` are assembled newest-first; the
    /// default merger renders oldest-first after the base.
    pub(super) fn materialize(
        &self,
        snap_base: Option<&[u8]>,
        m: &MirrorOp,
    ) -> Result<Option<Vec<u8>>> {
        if m.deleted {
            return Ok(None);
        }
        if m.merges.is_empty() {
            return Ok(m.base.clone());
        }
        let rev: Vec<Vec<u8>> = m.merges.iter().rev().cloned().collect();
        let base = match (m.base.as_deref(), snap_base) {
            (Some(base), _) => Some(base),
            (None, Some(base)) => Some(base),
            (None, None) => None,
        };
        let merger = self.db.merger();
        let out = (merger.assemble)(base, &rev)?;
        Ok(out)
    }

    fn get_active(&self, key: &[u8]) -> Result<Vec<u8>> {
        if let Some(m) = self.mirror.get(key) {
            if m.base.is_none() && !m.deleted && !m.merges.is_empty() {
                return match self.db.get_at(key, self.begin_seq) {
                    Ok(base) => self
                        .materialize(Some(&base), m)?
                        .ok_or(Error::Kv(kv::Error::NotFound)),
                    Err(kv::Error::NotFound) => self
                        .materialize(None, m)?
                        .ok_or(Error::Kv(kv::Error::NotFound)),
                    Err(err) => Err(Error::from(err)),
                };
            }
            return self
                .materialize(None, m)?
                .ok_or(Error::Kv(kv::Error::NotFound));
        }
        self.db.get_at(key, self.begin_seq).map_err(Error::from)
    }

    /// Point read with read-your-writes visibility.
    ///
    /// Returns [`Error::Kv`]`(kv::Error::NotFound)` when the key is absent or
    /// deleted at this transaction's snapshot/overlay. 对应 Go: `Txn.Get`.
    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.check_active()?;
        self.get_active(key)
    }

    /// Like [`Txn::get`] but maps absence (including a deleted key) to
    /// `Ok(None)`. Other errors still propagate.
    pub fn get_opt(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.check_active()?;
        match self.get_active(key) {
            Ok(value) => Ok(Some(value)),
            Err(Error::Kv(kv::Error::NotFound)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Scan all keys with `prefix` (empty prefix scans all keys), merging the
    /// pinned snapshot rows with this transaction's buffered overlay. Results
    /// are ordered by ascending key bytes.
    ///
    /// 对应 Go: `Txn.ScanPrefix`.
    pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Kv>> {
        let bounds = ScanBounds {
            prefix: if prefix.is_empty() {
                None
            } else {
                Some(prefix.to_vec())
            },
            ..ScanBounds::default()
        };
        self.scan_bounds(&bounds)
    }
}
