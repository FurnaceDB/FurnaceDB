//! Commit linearization: conflict validation followed by atomic batch apply.

use crate::errors::{Error, Result};
use crate::keys::SequenceNum;

use super::super::{DbInner, TxnCommitRequest, DB};

impl DbInner {
    /// Validate every transaction dependency and apply the buffered batch
    /// under the same database lock. Conflict checks are ordered cheapest
    /// first (point write set, range fence, read set, prefix sets, schemas).
    pub(super) fn commit_txn_locked(&mut self, req: TxnCommitRequest) -> Result<()> {
        for k in req.write_keys.iter() {
            if self.txns.point_conflict(k, req.begin_seq) {
                return self.note_conflict();
            }
        }
        let has_reads = !req.read_keys.is_empty() || !req.read_prefixes.is_empty();
        if req.check_range
            && (!req.write_keys.is_empty() || has_reads)
            && self.txns.range_conflict(req.begin_seq)
        {
            return self.note_conflict();
        }
        for k in req.read_keys.iter() {
            if self.txns.point_conflict(k, req.begin_seq) {
                return self.note_conflict();
            }
        }
        for pfx in req.read_prefixes.iter().chain(req.fence_prefixes.iter()) {
            if self.txns.prefix_conflict(pfx, req.begin_seq) {
                return self.note_conflict();
            }
        }
        for sc in req.schemas.iter() {
            let (has, cur_val) = match self.get_at_locked(&sc.key, self.last_seq) {
                Ok(v) => (true, Some(v)),
                Err(Error::NotFound) => (false, None),
                Err(e) => return Err(e),
            };
            let same = match &sc.value {
                Some(v) => has && cur_val.as_deref() == Some(v.as_slice()),
                None => !has,
            };
            if !same {
                return self.note_conflict();
            }
        }
        let mut req = req;
        self.apply_locked(&mut req.batch, crate::options::WriteOptions::default())
    }

    fn note_conflict(&mut self) -> Result<()> {
        self.metrics.write_conflicts += 1;
        Err(Error::TxnConflict)
    }
}

impl DB {
    // -- conflict probes / commit -------------------------------------------

    /// 返回 key 是否在 begin_seq 之后被点提交过。
    pub fn has_conflict(&self, begin_seq: SequenceNum, key: &[u8]) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns.point_conflict(key, begin_seq)
        })
    }

    /// 返回 begin_seq 之后是否提交过任何范围操作。
    pub fn range_conflicted(&self, begin_seq: SequenceNum) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns.range_conflict(begin_seq)
        })
    }

    /// 记录一次写冲突计数。
    pub fn note_write_conflict(&self) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.metrics.write_conflicts += 1;
        });
    }

    /// 原子校验并提交事务批次。
    pub fn commit_txn(&self, req: TxnCommitRequest) -> Result<()> {
        self.run(|g| g.commit_txn_locked(req))
    }
}
