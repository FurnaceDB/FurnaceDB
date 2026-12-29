//! Transaction lifecycle: begin, active-state guard, commit/rollback/abort
//! and construction of the atomic commit request.

use std::collections::{HashMap, HashSet};

use furnacedb_kv as kv;

use crate::error::{Error, Result};

use super::{PointOp, State, Txn};

impl Txn {
    /// Begin a transaction: pin the current snapshot and register the
    /// transaction with the database conflict tracker.
    ///
    /// 对应 Go: `Begin` in `txn/txn.go`.
    ///
    /// On registration failure the snapshot is released immediately.
    pub fn begin(db: &kv::DB) -> Result<Txn> {
        let snap = db.new_snapshot()?;
        let begin_seq = snapshot_seq(&snap);
        let id = db.next_txn_id();
        if let Err(err) = db.register_txn(id, begin_seq) {
            db.release_snapshot(snap);
            return Err(Error::from(err));
        }
        Ok(Txn {
            db: db.clone(),
            id,
            begin_seq,
            snap: Some(snap),
            ops: Vec::new(),
            mirror: HashMap::new(),
            sps: Vec::new(),
            next_unique_cursor: 0,
            schema_seen: HashMap::new(),
            rows_written: HashSet::new(),
            read_keys: HashSet::new(),
            read_prefixes: HashSet::new(),
            row_fences: HashSet::new(),
            state: State::Active,
        })
    }

    pub(super) fn check_active(&self) -> Result<()> {
        if self.state != State::Active {
            return Err(Error::TxnClosed);
        }
        Ok(())
    }
    fn build_commit_request(&self) -> Result<kv::TxnCommitRequest> {
        let mut batch = kv::Batch::new();
        for op in &self.ops {
            match op {
                PointOp::Set { key, value } => {
                    batch.set(key, value);
                }
                PointOp::Delete { key } => {
                    batch.delete(key);
                }
                PointOp::Merge { key, value } => {
                    batch.merge(key, value);
                }
            }
        }

        let write_keys: Vec<Vec<u8>> = self.mirror.keys().cloned().collect();
        let read_keys: Vec<Vec<u8>> = self.read_keys.iter().cloned().collect();
        let read_prefixes: Vec<Vec<u8>> = self.read_prefixes.iter().cloned().collect();
        let fence_prefixes: Vec<Vec<u8>> = self.row_fences.iter().cloned().collect();

        let mut schemas = Vec::with_capacity(self.rows_written.len());
        for table in &self.rows_written {
            let seen = match self.schema_seen.get(table) {
                Some(seen) => seen,
                None => return Err(Error::SchemaUntracked),
            };
            schemas.push(kv::TxnSchemaCheck {
                key: seen.catkey.clone(),
                value: seen.bytes.clone(),
            });
        }

        // Strict-serializable read dependencies also need the conservative
        // global range-delete check (range deletes do not enumerate point keys
        // in recent_writes).
        let check_range =
            !write_keys.is_empty() || !read_keys.is_empty() || !read_prefixes.is_empty();
        Ok(kv::TxnCommitRequest {
            begin_seq: self.begin_seq,
            batch,
            write_keys,
            read_keys,
            read_prefixes,
            fence_prefixes,
            schemas,
            check_range,
        })
    }

    fn release_snapshot(&mut self) {
        if let Some(snap) = self.snap.take() {
            self.db.release_snapshot(snap);
        }
    }

    pub(super) fn abort_active(&mut self) {
        if self.state != State::Active {
            return;
        }
        self.db.unregister_txn(self.id);
        self.release_snapshot();
        self.state = State::RolledBack;
    }

    /// Atomically validate conflicts and commit this transaction.
    ///
    /// The database validates write keys, range conflicts, read keys, row
    /// fences and schema observations and applies the buffered batch under a
    /// single lock. A conflict returns [`Error::WriteConflict`]. On any error
    /// the transaction is rolled back before returning: locks, unique-pending
    /// claims and the snapshot are released. On success the transaction is
    /// unregistered, the snapshot is released, and the transaction is closed.
    ///
    /// 对应 Go: `Txn.Commit`.
    pub fn commit(mut self) -> Result<()> {
        self.check_active()?;
        let req = match self.build_commit_request() {
            Ok(req) => req,
            Err(err) => {
                self.abort_active();
                return Err(err);
            }
        };
        match self.db.commit_txn(req) {
            Ok(()) => {
                self.db.unregister_txn(self.id);
                self.release_snapshot();
                self.state = State::Committed;
                Ok(())
            }
            Err(kv::Error::TxnConflict) => {
                self.abort_active();
                Err(Error::WriteConflict)
            }
            Err(err) => {
                self.abort_active();
                Err(Error::Kv(err))
            }
        }
    }

    /// Roll back this transaction, releasing its snapshot, row locks and
    /// pending unique claims. Consuming `self` makes the cleanup explicit and
    /// prevents further use.
    ///
    /// 对应 Go: `Txn.Rollback`.
    pub fn rollback(mut self) {
        self.abort_active();
    }
}

impl Drop for Txn {
    /// Dropping an active transaction rolls it back automatically.
    ///
    /// 对应 Go: `Txn.Deinit` (automatic abort when still active).
    fn drop(&mut self) {
        if self.state == State::Active {
            self.abort_active();
        }
    }
}

/// Begin a transaction; function form of [`Txn::begin`].
///
/// 对应 Go: `Begin`.
pub fn begin(db: &kv::DB) -> Result<Txn> {
    Txn::begin(db)
}

fn snapshot_seq(snap: &kv::Snapshot) -> kv::SequenceNum {
    snap.seq
}
