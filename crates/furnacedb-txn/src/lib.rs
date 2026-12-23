//! FurnaceDB snapshot-isolation transactions.
//!
//! 对应 Go: `txn/txn.go`（测试对应 `txn/txn_test.go`）
//! 对应 Zig: `src/txn/txn.zig`
//!
//! A [`Txn`] pins a database snapshot at [`begin`], buffers point writes with
//! an in-memory read-your-writes overlay, tracks schema, read-key and
//! row-fence dependencies, and commits atomically through
//! [`kv::DB::commit_txn`]. Conflicting transactions fail with
//! [`Error::WriteConflict`] (first-committer-wins) and are automatically
//! rolled back, releasing locks, unique-pending claims and the pinned
//! snapshot. Dropping an active transaction without committing rolls it back.

use std::collections::{HashMap, HashSet};
use std::fmt;

use furnacedb_kv as kv;

/// Transaction errors.
///
/// 对应 Go: `txn/txn.go` 中的哨兵错误；底层 `kv` 错误由 [`Error::Kv`] 携带。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A concurrent commit invalidated this transaction's write, read, fence
    /// or schema dependency. 对应 Go: `ErrWriteConflict`.
    WriteConflict,
    /// The transaction has already committed or rolled back.
    /// 对应 Go: `ErrTxnClosed`.
    TxnClosed,
    /// A row/resource lock or pending unique claim is held by another live
    /// transaction. 对应 Go: `ErrLockConflict`.
    LockConflict,
    /// Waiting for a lock exceeded the requested timeout.
    LockTimeout,
    /// Waiting for a lock would create a deadlock cycle.
    Deadlock,
    /// A row write was recorded for a table whose schema was never observed via
    /// [`Txn::note_schema`]. 对应 Go: `ErrSchemaUntracked`.
    SchemaUntracked,
    /// [`Txn::savepoint`] was called with a name that already exists.
    /// 对应 Go: `ErrDuplicateSavepoint`.
    DuplicateSavepoint,
    /// [`Txn::rollback_to`] or [`Txn::release_savepoint`] referenced an unknown
    /// savepoint. 对应 Go: `ErrNoSuchSavepoint`.
    NoSuchSavepoint,
    /// Internal transaction invariant violation. 对应 Go: `ErrInternal`.
    Internal,
    /// An error propagated from the underlying storage engine.
    Kv(kv::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::WriteConflict => f.write_str("furnacedb: write conflict"),
            Error::TxnClosed => f.write_str("furnacedb: transaction closed"),
            Error::LockConflict => f.write_str("furnacedb: lock conflict"),
            Error::LockTimeout => f.write_str("furnacedb: lock wait timeout"),
            Error::Deadlock => f.write_str("furnacedb: deadlock detected"),
            Error::SchemaUntracked => f.write_str("furnacedb: schema untracked"),
            Error::DuplicateSavepoint => f.write_str("furnacedb: duplicate savepoint"),
            Error::NoSuchSavepoint => f.write_str("furnacedb: no such savepoint"),
            Error::Internal => f.write_str("furnacedb: internal txn error"),
            Error::Kv(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Kv(err) => Some(err),
            _ => None,
        }
    }
}

impl From<kv::Error> for Error {
    fn from(err: kv::Error) -> Self {
        Error::Kv(err)
    }
}

/// Result alias for this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// One owned row returned by [`Txn::scan_prefix`].
///
/// 对应 Go: `txn.KV`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kv {
    /// User key bytes.
    pub key: Vec<u8>,
    /// User value bytes.
    pub value: Vec<u8>,
}

/// Alias matching Go's exported `KV` spelling.
pub type KV = Kv;

/// One buffered point mutation, kept in call order so savepoints can truncate
/// the transaction batch and so commit can rebuild the `kv::Batch` verbatim.
///
/// 对应 Go: `kv.Batch.Ops` entries appended by `Txn.Set/Delete/Merge`.
#[derive(Debug, Clone)]
enum PointOp {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Merge { key: Vec<u8>, value: Vec<u8> },
}

/// Buffered overlay state for one key.
///
/// 对应 Go: `mirrorOp` in `txn/txn.go`.
#[derive(Debug, Clone, Default)]
struct MirrorOp {
    /// Owned SET value; `None` means no SET base, `Some(vec![])` is a present
    /// empty value (Go distinguishes nil from non-nil empty slices).
    base: Option<Vec<u8>>,
    /// Whether the latest point mutation was a delete.
    deleted: bool,
    /// MERGE operands in call order (oldest-first).
    merges: Vec<Vec<u8>>,
}

/// First committed catalog observation for one table.
///
/// 对应 Go: `seenSchema` in `txn/txn.go`.
#[derive(Debug, Clone)]
struct SeenSchema {
    catkey: Vec<u8>,
    /// `None` expects the catalog key absent; `Some(bytes)` (including empty)
    /// expects an exact match.
    bytes: Option<Vec<u8>>,
}

/// Saved rollback point: batch length plus a clone of the mirror overlay.
///
/// 对应 Go: `savepoint` in `txn/txn.go`.
#[derive(Debug, Clone)]
struct Savepoint {
    name: Vec<u8>,
    batch_len: usize,
    mirror: HashMap<Vec<u8>, MirrorOp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    Committed,
    RolledBack,
}

/// A snapshot-isolation transaction.
///
/// 对应 Go: `Txn` in `txn/txn.go`.
///
/// Writes are buffered and visible only inside the transaction until
/// [`Txn::commit`] succeeds. Commit performs first-committer-wins conflict
/// validation and batch application atomically in the database. Reads observe
/// the snapshot pinned at [`Txn::begin`] merged with this transaction's own
/// writes.
pub struct Txn {
    db: kv::DB,
    id: u64,
    begin_seq: kv::SequenceNum,
    /// Snapshot guard, taken and released early on commit/rollback.
    snap: Option<kv::Snapshot>,
    /// Buffered point ops in call order (mirrors Go `batch.Ops` for savepoints
    /// and unique pending cursors).
    ops: Vec<PointOp>,
    /// Read-your-writes overlay keyed by user key.
    mirror: HashMap<Vec<u8>, MirrorOp>,
    /// Savepoints in creation order.
    sps: Vec<Savepoint>,
    /// First schema observation per table.
    schema_seen: HashMap<Vec<u8>, SeenSchema>,
    /// Tables that received row writes (schema checks at commit).
    rows_written: HashSet<Vec<u8>>,
    /// Keys read or depended on by this transaction.
    read_keys: HashSet<Vec<u8>>,
    /// User-key prefixes read by a strict-serializable transaction
    /// (anti-phantom dependency on any key inserted/updated/deleted/range-deleted
    /// in that prefix after `begin_seq`).
    read_prefixes: HashSet<Vec<u8>>,
    /// Key prefixes of tables whose entire row set this transaction depends on.
    row_fences: HashSet<Vec<u8>>,
    state: State,
}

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
            schema_seen: HashMap::new(),
            rows_written: HashSet::new(),
            read_keys: HashSet::new(),
            read_prefixes: HashSet::new(),
            row_fences: HashSet::new(),
            state: State::Active,
        })
    }

    fn check_active(&self) -> Result<()> {
        if self.state != State::Active {
            return Err(Error::TxnClosed);
        }
        Ok(())
    }

    fn mirror_for(&mut self, key: &[u8]) -> &mut MirrorOp {
        self.mirror.entry(key.to_vec()).or_default()
    }

    fn check_write_lock(&self, key: &[u8]) -> Result<()> {
        if self.db.locked_by_other(key, self.id) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    fn check_table_write_lock(&self, table: &[u8], key: &[u8]) -> Result<()> {
        if self.db.locked_by_other_in_table(table, key, self.id) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    /// If this transaction already holds a weaker lock on `key`, upgrade it
    /// to X before buffering a write. Transactions without an explicit lock
    /// keep the historical optimistic-write behavior.
    fn upgrade_lock_for_write(&mut self, key: &[u8]) -> Result<()> {
        if let Some(mode) = self.db.held_lock_mode(key, self.id) {
            if !mode.covers(kv::LockMode::Exclusive) {
                self.lock_mode(key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
            }
        }
        Ok(())
    }

    /// Acquire a row lock with an explicit mode and wait policy.
    ///
    /// `NoWait` fails immediately with [`Error::LockConflict`]; `Timeout`
    /// returns [`Error::LockTimeout`] after the deadline; `Forever` blocks
    /// until granted, cancelled, closed, or a deadlock cycle is detected
    /// ([`Error::Deadlock`]).
    pub fn lock_mode(&mut self, key: &[u8], mode: kv::LockMode, wait: kv::LockWait) -> Result<()> {
        self.check_active()?;
        self.db
            .acquire_lock(key, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire an exclusive row lock (fail-fast NOWAIT). Returns
    /// [`Error::LockConflict`] when another live transaction holds an
    /// incompatible lock.
    ///
    /// 对应 Go: `Txn.Lock`.
    pub fn lock(&mut self, key: &[u8]) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Exclusive, kv::LockWait::NoWait)
    }

    /// Return the lock mode currently held by this transaction on `key`.
    pub fn held_lock_mode(&self, key: &[u8]) -> Option<kv::LockMode> {
        self.db.held_lock_mode(key, self.id)
    }

    /// Acquire a shared (S) row lock fail-fast NOWAIT.
    pub fn lock_shared(&mut self, key: &[u8]) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Shared, kv::LockWait::NoWait)
    }

    /// Acquire an exclusive row lock using an explicit wait policy.
    pub fn lock_exclusive(&mut self, key: &[u8], wait: kv::LockWait) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Exclusive, wait)
    }

    /// Acquire a shared row lock using an explicit wait policy.
    pub fn lock_shared_wait(&mut self, key: &[u8], wait: kv::LockWait) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Shared, wait)
    }

    /// Acquire a table-level lock (`IS/IX/S/SIX/X/U`) with an explicit wait policy.
    pub fn lock_table(
        &mut self,
        table: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let resource = kv::LockResource::table(table.to_vec());
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a metadata/catalog lock with an explicit wait policy.
    pub fn lock_metadata(
        &mut self,
        name: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let resource = kv::LockResource::metadata(name.to_vec());
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a table-scoped row lock. Row locks automatically take the
    /// matching table intention lock first (S/U -> IS, X -> IX).
    pub fn lock_table_row(
        &mut self,
        table: &[u8],
        key: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let intent = match mode {
            kv::LockMode::Shared | kv::LockMode::Update => kv::LockMode::IntentionShared,
            kv::LockMode::Exclusive => kv::LockMode::IntentionExclusive,
            other => other,
        };
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table(table.to_vec()),
                self.id,
                intent,
                wait,
            )
            .map_err(map_kv_lock_error)?;
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table_row(table.to_vec(), key.to_vec()),
                self.id,
                mode,
                wait,
            )
            .map_err(map_kv_lock_error)
    }

    /// Acquire a half-open table key-range lock `[start, end)` (`end == None` is
    /// unbounded). Automatically takes the matching table intention lock.
    pub fn lock_table_range(
        &mut self,
        table: &[u8],
        start: &[u8],
        end: Option<&[u8]>,
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        if let Some(end) = end {
            if start >= end {
                return Err(Error::Kv(kv::Error::EmptyRange));
            }
        }
        let intent = match mode {
            kv::LockMode::Shared | kv::LockMode::Update => kv::LockMode::IntentionShared,
            kv::LockMode::Exclusive => kv::LockMode::IntentionExclusive,
            other => other,
        };
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table(table.to_vec()),
                self.id,
                intent,
                wait,
            )
            .map_err(map_kv_lock_error)?;
        let resource =
            kv::LockResource::table_range(table.to_vec(), start.to_vec(), end.map(|e| e.to_vec()));
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a prefix-range lock for keys in `table` starting with `prefix`.
    pub fn lock_table_prefix(
        &mut self,
        table: &[u8],
        prefix: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        let end = kv::prefix_successor(prefix);
        self.lock_table_range(table, prefix, end.as_deref(), mode, wait)
    }

    /// Return the lock mode held by this transaction on a table-scoped row.
    pub fn held_table_row_lock_mode(&self, table: &[u8], key: &[u8]) -> Option<kv::LockMode> {
        self.db.held_table_row_lock_mode(table, key, self.id)
    }

    /// Buffer a SET write. Visible only inside this transaction until commit.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Set`.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.base = Some(value.to_vec());
        m.deleted = false;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a point deletion tombstone.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Delete`.
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Delete { key: key.to_vec() });
        let m = self.mirror_for(key);
        m.base = None;
        m.deleted = true;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a MERGE operand. Merges fold over the snapshot base (or the
    /// buffered SET base) newest-first when read or scanned.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Merge`.
    pub fn merge(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Merge {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.merges.push(value.to_vec());
        Ok(())
    }

    /// Buffer a SET for a SQL table row. Respects table-scoped row locks and
    /// upgrades this transaction's own S/U row lock to X on write.
    pub fn set_in_table(&mut self, table: &[u8], key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_table_write_lock(table, key)?;
        if let Some(mode) = self.held_table_row_lock_mode(table, key) {
            if !mode.covers(kv::LockMode::Exclusive) {
                self.lock_table_row(table, key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
            }
        }
        self.ops.push(PointOp::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.base = Some(value.to_vec());
        m.deleted = false;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a DELETE for a SQL table row with the same lock semantics as
    /// [`Txn::set_in_table`].
    pub fn delete_in_table(&mut self, table: &[u8], key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_table_write_lock(table, key)?;
        if let Some(mode) = self.held_table_row_lock_mode(table, key) {
            if !mode.covers(kv::LockMode::Exclusive) {
                self.lock_table_row(table, key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
            }
        }
        self.ops.push(PointOp::Delete { key: key.to_vec() });
        let m = self.mirror_for(key);
        m.base = None;
        m.deleted = true;
        m.merges.clear();
        Ok(())
    }

    /// Materialize one mirror entry into its visible value, or `None` when the
    /// key is not visible.
    ///
    /// 对应 Go: `Txn.materialize`. `snap_base` is `None` when the snapshot has
    /// no visible value for the key. `merges` are assembled newest-first; the
    /// default merger renders oldest-first after the base.
    fn materialize(&self, snap_base: Option<&[u8]>, m: &MirrorOp) -> Result<Option<Vec<u8>>> {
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
        self.check_active()?;
        let mut rows: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
        let opts = kv::IterOptions {
            prefix: if prefix.is_empty() {
                None
            } else {
                Some(prefix.to_vec())
            },
            // Some(0) is meaningful: an empty snapshot must see nothing.
            snapshot: Some(self.begin_seq),
            ..kv::IterOptions::default()
        };
        let mut it = self.db.new_iter(opts)?;
        it.seek_to_first()?;
        while it.valid() {
            rows.insert(it.key().to_vec(), it.value().to_vec());
            it.next()?;
        }
        if let Some(err) = it.err().cloned() {
            return Err(Error::from(err));
        }
        drop(it);

        for (key, m) in &self.mirror {
            if !prefix.is_empty() && !key.starts_with(prefix) {
                continue;
            }
            let built = {
                let snap_base = rows.get(key).map(Vec::as_slice);
                self.materialize(snap_base, m)?
            };
            match built {
                Some(value) => {
                    rows.insert(key.clone(), value);
                }
                None => {
                    rows.remove(key);
                }
            }
        }

        let mut out: Vec<Kv> = rows
            .into_iter()
            .map(|(key, value)| Kv { key, value })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    /// Record the first committed catalog observation for `table`.
    ///
    /// `catkey` is the catalog key; `committed` is `None` when the key is
    /// expected to be absent, or `Some(bytes)` (including empty) for an exact
    /// value match. Only the first observation per table is kept (first-wins).
    ///
    /// 对应 Go: `Txn.NoteSchema`.
    pub fn note_schema(
        &mut self,
        table: &[u8],
        catkey: &[u8],
        committed: Option<&[u8]>,
    ) -> Result<()> {
        self.check_active()?;
        self.schema_seen
            .entry(table.to_vec())
            .or_insert_with(|| SeenSchema {
                catkey: catkey.to_vec(),
                bytes: committed.map(|bytes| bytes.to_vec()),
            });
        Ok(())
    }

    /// Record that `table` receives a row write; commit requires a tracked
    /// schema observation for it and verifies the catalog bytes are unchanged.
    ///
    /// 对应 Go: `Txn.NoteRowWrite`.
    pub fn note_row_write(&mut self, table: &[u8]) -> Result<()> {
        self.check_active()?;
        self.rows_written.insert(table.to_vec());
        Ok(())
    }

    /// Fence all rows of `table` under `key_prefix`: at commit, any committed
    /// row write to a key with that prefix after this transaction's begin
    /// sequence causes a write conflict. Also marks `table` as row-written so
    /// its schema observation is validated.
    ///
    /// 对应 Go: `Txn.FenceRows`.
    pub fn fence_rows(&mut self, table: &[u8], key_prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        self.rows_written.insert(table.to_vec());
        self.row_fences.insert(key_prefix.to_vec());
        Ok(())
    }

    /// Record a key this transaction depends on (for example a vector centroid
    /// read by DML); commit conflicts if the key was point-written after begin.
    ///
    /// 对应 Go: `Txn.NoteReadKey`.
    pub fn note_read_key(&mut self, key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.read_keys.insert(key.to_vec());
        Ok(())
    }

    /// Record a key prefix scanned by a strict-serializable transaction.
    ///
    /// At commit, any point write committed after `begin_seq` whose key starts
    /// with `prefix` conflicts, as does any range deletion committed after
    /// `begin_seq` (conservative anti-phantom dependency). Empty prefixes are
    /// valid and fence the entire keyspace.
    pub fn note_read_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        self.read_prefixes.insert(prefix.to_vec());
        Ok(())
    }

    fn find_savepoint(&self, name: &[u8]) -> Option<usize> {
        self.sps.iter().position(|sp| sp.name.as_slice() == name)
    }

    /// Create a named savepoint capturing the batch and overlay state.
    ///
    /// Returns [`Error::DuplicateSavepoint`] if `name` already exists.
    /// 对应 Go: `Txn.Savepoint`.
    pub fn savepoint(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        if self.find_savepoint(name).is_some() {
            return Err(Error::DuplicateSavepoint);
        }
        self.sps.push(Savepoint {
            name: name.to_vec(),
            batch_len: self.ops.len(),
            mirror: self.mirror.clone(),
        });
        Ok(())
    }

    /// Roll both the buffered writes and the read-your-writes overlay back to
    /// the state captured by savepoint `name`. Also truncates pending unique
    /// claims registered at or after that batch length. The savepoint itself
    /// is kept and may be rolled back to repeatedly.
    ///
    /// Returns [`Error::NoSuchSavepoint`] if `name` does not exist.
    /// 对应 Go: `Txn.RollbackTo`.
    pub fn rollback_to(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        let idx = self.find_savepoint(name).ok_or(Error::NoSuchSavepoint)?;
        let sp = self.sps[idx].clone();
        // A Txn only buffers point ops, so Go's guard for range/log entries in
        // the batch (returning ErrInternal) is unreachable here.
        if self.ops.len() > sp.batch_len {
            self.ops.truncate(sp.batch_len);
        }
        self.db.truncate_unique_pending(self.id, sp.batch_len);
        self.mirror = sp.mirror;
        Ok(())
    }

    /// Destroy savepoint `name`.
    ///
    /// Returns [`Error::NoSuchSavepoint`] if `name` does not exist.
    /// 对应 Go: `Txn.ReleaseSavepoint`.
    pub fn release_savepoint(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        let idx = self.find_savepoint(name).ok_or(Error::NoSuchSavepoint)?;
        self.sps.remove(idx);
        Ok(())
    }

    /// Claim a pending UNIQUE-index prefix for this transaction (fail-fast).
    /// Re-claiming the same prefix by the same owner succeeds; contention with
    /// another live owner returns [`Error::LockConflict`]; a reported unique
    /// conflict is kept as [`Error::Kv`]`(kv::Error::UniqueConflict)`.
    ///
    /// 对应 Go: `Txn.RegisterUnique`.
    pub fn register_unique(&mut self, prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        match self.db.claim_unique(prefix, self.id, self.ops.len()) {
            Ok(()) => Ok(()),
            Err(err) => Err(map_kv_lock_error(err)),
        }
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

    fn abort_active(&mut self) {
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

fn map_kv_lock_error(err: kv::Error) -> Error {
    match err {
        kv::Error::LockConflict => Error::LockConflict,
        kv::Error::LockTimeout => Error::LockTimeout,
        kv::Error::Deadlock => Error::Deadlock,
        kv::Error::UniqueConflict => Error::Kv(kv::Error::UniqueConflict),
        other => Error::Kv(other),
    }
}

fn snapshot_seq(snap: &kv::Snapshot) -> kv::SequenceNum {
    snap.seq
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};

    static NEXT_TEMP_DIR_ID: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> TempDir {
            let id = NEXT_TEMP_DIR_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "furnacedb-txn-test-{}-{}",
                std::process::id(),
                id
            ));
            std::fs::create_dir_all(&path).expect("create temp dir");
            TempDir { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    /// Test database + its unique temp dir; closed and removed on drop.
    struct TestDb {
        db: kv::DB,
        _dir: TempDir,
    }

    impl std::ops::Deref for TestDb {
        type Target = kv::DB;

        fn deref(&self) -> &kv::DB {
            &self.db
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = self.db.close();
        }
    }

    fn open_test_db() -> TestDb {
        let dir = TempDir::new();
        let db = kv::DB::open(&dir.path, kv::Options::for_tests()).expect("open test db");
        TestDb { db, _dir: dir }
    }

    fn must_get(db: &kv::DB, key: &[u8], want: &[u8]) {
        let got = db
            .get(key)
            .unwrap_or_else(|err| panic!("get {:?}: {err}", key));
        assert_eq!(got.as_slice(), want, "get {:?}", key);
    }

    fn expect_not_found(db: &kv::DB, key: &[u8]) {
        match db.get(key) {
            Err(kv::Error::NotFound) => {}
            other => panic!("get {:?}: expected NotFound, got {:?}", key, other),
        }
    }

    fn bytes(value: &[u8]) -> Vec<u8> {
        value.to_vec()
    }

    fn row(key: &[u8], value: &[u8]) -> Kv {
        Kv {
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    #[test]
    fn txn_read_your_writes_invisible_until_commit() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"v0"));
        tx.set(b"k", b"v1").unwrap();
        tx.set(b"new", b"n").unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"v1"));
        assert_eq!(tx.get(b"new").unwrap(), bytes(b"n"));
        must_get(&db, b"k", b"v0");
        expect_not_found(&db, b"new");
        tx.commit().unwrap();
        must_get(&db, b"k", b"v1");
        must_get(&db, b"new", b"n");
    }

    #[test]
    fn txn_rollback_and_repeatable_read() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.set(b"k", b"v1").unwrap();
        tx.delete(b"gone").unwrap();
        db.set(b"k", b"v2").unwrap();
        db.set(b"other", b"o").unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"v1"));
        // Snapshot isolation: writes committed after begin are not visible.
        assert_eq!(tx.get(b"other"), Err(Error::Kv(kv::Error::NotFound)));
        tx.rollback();
        must_get(&db, b"k", b"v2");
        must_get(&db, b"other", b"o");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_scan_overlay() {
        let db = open_test_db();
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.set(b"b", b"20").unwrap();
        tx.delete(b"c").unwrap();
        tx.set(b"d", b"4").unwrap();
        let rows = tx.scan_prefix(b"").unwrap();
        assert_eq!(
            rows,
            vec![row(b"a", b"1"), row(b"b", b"20"), row(b"d", b"4")]
        );
        // Prefix filter.
        let rows2 = tx.scan_prefix(b"b").unwrap();
        assert_eq!(rows2, vec![row(b"b", b"20")]);
        tx.rollback();
    }

    #[test]
    fn txn_merge_folds_over_snapshot_base() {
        let db = open_test_db();
        db.set(b"k", b"base").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.merge(b"k", b"m1").unwrap();
        tx.merge(b"k", b"m2").unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"base,m1,m2"));
        must_get(&db, b"k", b"base");
        tx.commit().unwrap();
        must_get(&db, b"k", b"base,m1,m2");
    }

    #[test]
    fn txn_merge_scan_overlay_and_missing_base() {
        let db = open_test_db();
        db.set(b"a", b"A").unwrap();
        db.set(b"b", b"B").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.merge(b"a", b"x").unwrap();
        tx.merge(b"a", b"y").unwrap();
        tx.delete(b"b").unwrap();
        tx.set(b"c", b"C").unwrap();
        tx.merge(b"d", b"D1").unwrap();
        tx.merge(b"d", b"D2").unwrap();
        let rows = tx.scan_prefix(b"").unwrap();
        assert_eq!(
            rows,
            vec![row(b"a", b"A,x,y"), row(b"c", b"C"), row(b"d", b"D1,D2"),]
        );
        tx.commit().unwrap();
        must_get(&db, b"a", b"A,x,y");
        expect_not_found(&db, b"b");
        must_get(&db, b"c", b"C");
        must_get(&db, b"d", b"D1,D2");
    }

    #[test]
    fn txn_write_write_conflict() {
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.set(b"k", b"from-t1").unwrap();
        t2.set(b"k", b"from-t2").unwrap();
        t1.commit().unwrap();
        assert_eq!(t2.commit(), Err(Error::WriteConflict));
        must_get(&db, b"k", b"from-t1");
        assert_eq!(db.get_metrics().write_conflicts, 1);
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_disjoint_and_read_only_commit() {
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        let ro = Txn::begin(&db).unwrap();
        t1.set(b"a", b"1").unwrap();
        t2.set(b"b", b"2").unwrap();
        t1.commit().unwrap();
        t2.commit().unwrap();
        ro.commit().unwrap();
        assert_eq!(db.get_metrics().write_conflicts, 0);
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
        must_get(&db, b"a", b"1");
        must_get(&db, b"b", b"2");
    }

    #[test]
    fn txn_read_prefix_detects_phantom_writes_and_range_deletes() {
        let db = open_test_db();
        db.set(b"t/1", b"v1").unwrap();

        // Concurrent point insert into a scanned prefix conflicts at commit.
        let mut tx = Txn::begin(&db).unwrap();
        tx.note_read_prefix(b"t/").unwrap();
        let mut other = Txn::begin(&db).unwrap();
        other.set(b"t/2", b"v2").unwrap();
        other.commit().unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));

        // Read-only strict-serializable transaction also detects phantoms.
        let mut ro = Txn::begin(&db).unwrap();
        ro.note_read_prefix(b"t/").unwrap();
        db.set(b"t/3", b"v3").unwrap();
        assert_eq!(ro.commit(), Err(Error::WriteConflict));

        // A concurrent range delete may invalidate any read prefix.
        let mut tx2 = Txn::begin(&db).unwrap();
        tx2.note_read_prefix(b"t/").unwrap();
        let mut rb = db.new_batch();
        rb.delete_range(b"t/0", b"t0");
        db.apply(&mut rb).unwrap();
        assert_eq!(tx2.commit(), Err(Error::WriteConflict));

        // Disjoint prefix does not conflict with a concurrent write.
        let mut ok = Txn::begin(&db).unwrap();
        ok.note_read_prefix(b"u/").unwrap();
        db.set(b"t/4", b"v4").unwrap();
        ok.commit().unwrap();

        // Empty prefix fences the whole keyspace.
        let mut all = Txn::begin(&db).unwrap();
        all.note_read_prefix(b"").unwrap();
        db.set(b"z", b"1").unwrap();
        assert_eq!(all.commit(), Err(Error::WriteConflict));
    }

    #[test]
    fn txn_concurrent_range_conflicts() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.set(b"k", b"v1").unwrap();
        let mut rb = db.new_batch();
        rb.delete_range(b"m", b"z");
        db.apply(&mut rb).unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));
        must_get(&db, b"k", b"v0");
    }

    #[test]
    fn txn_schema_conflict() {
        let db = open_test_db();
        db.set(b"cat/T", b"schema-v1").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        let c = db.get(b"cat/T").unwrap();
        assert_eq!(c, bytes(b"schema-v1"));
        tx.note_schema(b"T", b"cat/T", Some(&c)).unwrap();
        tx.set(b"row/1", b"v").unwrap();
        tx.note_row_write(b"T").unwrap();
        db.set(b"cat/T", b"schema-v2").unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));
        expect_not_found(&db, b"row/1");

        // Concurrent create: both observe the catalog key absent at snapshot.
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.set(b"cat/U", b"s1").unwrap();
        t1.note_schema(b"U", b"cat/U", None).unwrap();
        t2.set(b"cat/U", b"s1").unwrap();
        t2.note_schema(b"U", b"cat/U", None).unwrap();
        t1.commit().unwrap();
        assert_eq!(t2.commit(), Err(Error::WriteConflict));
        must_get(&db, b"cat/U", b"s1");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_schema_untracked_first_wins_and_empty_value() {
        let db = open_test_db();
        db.set(b"cat/T", b"s1").unwrap();

        // Row write without any schema observation fails and auto-rolls back.
        let mut tx = Txn::begin(&db).unwrap();
        tx.set(b"row/1", b"v").unwrap();
        tx.note_row_write(b"T").unwrap();
        assert_eq!(tx.commit(), Err(Error::SchemaUntracked));
        expect_not_found(&db, b"row/1");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        // First schema observation wins; a later duplicate is ignored.
        let mut tx = Txn::begin(&db).unwrap();
        tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
        tx.note_schema(b"T", b"cat/T", None).unwrap();
        tx.set(b"row/2", b"v2").unwrap();
        tx.note_row_write(b"T").unwrap();
        db.set(b"cat/T", b"s2").unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));
        expect_not_found(&db, b"row/2");

        // Present empty catalog bytes are distinct from absence.
        db.set(b"cat/E", b"").unwrap();
        let mut ok = Txn::begin(&db).unwrap();
        ok.note_schema(b"E", b"cat/E", Some(b"")).unwrap();
        ok.set(b"row/e", b"ok").unwrap();
        ok.note_row_write(b"E").unwrap();
        ok.commit().unwrap();
        must_get(&db, b"row/e", b"ok");

        // Absent expectation succeeds while the catalog key stays absent.
        let mut absent = Txn::begin(&db).unwrap();
        absent.note_schema(b"N", b"cat/N", None).unwrap();
        absent.set(b"row/n", b"ok").unwrap();
        absent.note_row_write(b"N").unwrap();
        absent.commit().unwrap();
        must_get(&db, b"row/n", b"ok");

        // Absent expectation conflicts once the catalog key appears.
        let mut absent_conflict = Txn::begin(&db).unwrap();
        absent_conflict.note_schema(b"M", b"cat/M", None).unwrap();
        absent_conflict.set(b"row/m", b"v").unwrap();
        absent_conflict.note_row_write(b"M").unwrap();
        db.set(b"cat/M", b"created").unwrap();
        assert_eq!(absent_conflict.commit(), Err(Error::WriteConflict));
        expect_not_found(&db, b"row/m");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_row_locks() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.lock(b"k").unwrap();
        // Same owner may re-lock.
        t1.lock(b"k").unwrap();
        assert_eq!(t2.set(b"k", b"vX"), Err(Error::LockConflict));
        assert_eq!(t2.delete(b"k"), Err(Error::LockConflict));
        assert_eq!(t2.merge(b"k", b"m"), Err(Error::LockConflict));
        assert_eq!(t2.lock(b"k"), Err(Error::LockConflict));
        // Same owner writes while holding the lock.
        t1.set(b"k", b"v1").unwrap();
        t2.set(b"other", b"o").unwrap();
        t1.commit().unwrap();
        t2.commit().unwrap();
        must_get(&db, b"k", b"v1");
        must_get(&db, b"other", b"o");

        // Commit released t1's lock.
        let mut t3 = Txn::begin(&db).unwrap();
        t3.lock(b"k").unwrap();
        t3.set(b"k", b"v2").unwrap();
        t3.commit().unwrap();
        must_get(&db, b"k", b"v2");

        // Rollback releases locks.
        let mut t4 = Txn::begin(&db).unwrap();
        t4.lock(b"ln").unwrap();
        t4.rollback();
        let mut t5 = Txn::begin(&db).unwrap();
        t5.lock(b"ln").unwrap();
        t5.set(b"ln", b"v").unwrap();
        t5.commit().unwrap();
        must_get(&db, b"ln", b"v");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_savepoints() {
        let db = open_test_db();
        let mut tx = Txn::begin(&db).unwrap();
        tx.set(b"a", b"1").unwrap();
        tx.savepoint(b"sp1").unwrap();
        tx.set(b"b", b"2").unwrap();
        tx.delete(b"a").unwrap();
        tx.rollback_to(b"sp1").unwrap();
        assert_eq!(tx.get(b"a").unwrap(), bytes(b"1"));
        assert_eq!(tx.get(b"b"), Err(Error::Kv(kv::Error::NotFound)));
        tx.set(b"c", b"3").unwrap();
        tx.rollback_to(b"sp1").unwrap();
        assert_eq!(tx.get(b"c"), Err(Error::Kv(kv::Error::NotFound)));
        assert_eq!(tx.savepoint(b"sp1"), Err(Error::DuplicateSavepoint));
        assert_eq!(tx.rollback_to(b"nope"), Err(Error::NoSuchSavepoint));
        assert_eq!(tx.release_savepoint(b"nope"), Err(Error::NoSuchSavepoint));
        tx.release_savepoint(b"sp1").unwrap();
        assert_eq!(tx.rollback_to(b"sp1"), Err(Error::NoSuchSavepoint));
        tx.commit().unwrap();
        must_get(&db, b"a", b"1");
        expect_not_found(&db, b"b");
        expect_not_found(&db, b"c");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_savepoint_rolls_back_merge_ops() {
        let db = open_test_db();
        db.set(b"k", b"base").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.savepoint(b"sp").unwrap();
        tx.merge(b"k", b"m1").unwrap();
        tx.set(b"k", b"override").unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"override"));
        tx.rollback_to(b"sp").unwrap();
        assert_eq!(tx.get(b"k").unwrap(), bytes(b"base"));
        tx.commit().unwrap();
        must_get(&db, b"k", b"base");
    }

    #[test]
    fn txn_register_unique_pending_and_savepoint_truncation() {
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.register_unique(b"u").unwrap();
        assert_eq!(t2.register_unique(b"u"), Err(Error::LockConflict));
        // Re-claiming by the same owner succeeds.
        t1.register_unique(b"u").unwrap();
        t1.commit().unwrap();
        // Claim released on unregister: t2 may now claim it.
        t2.register_unique(b"u").unwrap();
        t2.rollback();

        let mut t3 = Txn::begin(&db).unwrap();
        t3.register_unique(b"v").unwrap();
        let mut t4 = Txn::begin(&db).unwrap();
        assert_eq!(t4.register_unique(b"v"), Err(Error::LockConflict));
        // A failed claim does not close the transaction.
        t4.rollback();

        // Savepoint rollback truncates pending claims registered at or after it.
        let mut t5 = Txn::begin(&db).unwrap();
        t5.register_unique(b"p1").unwrap(); // cursor 0
        t5.set(b"a", b"1").unwrap(); // ops length 1
        t5.savepoint(b"sp").unwrap(); // batch_len 1
        t5.register_unique(b"p2").unwrap(); // cursor 1
        t5.rollback_to(b"sp").unwrap();

        let mut t6 = Txn::begin(&db).unwrap();
        t6.register_unique(b"p2").unwrap(); // truncated, so claimable
        assert_eq!(t6.register_unique(b"p1"), Err(Error::LockConflict));
        t6.rollback();
        t3.rollback();
        t5.rollback();

        let mut t7 = Txn::begin(&db).unwrap();
        t7.register_unique(b"p1").unwrap();
        t7.register_unique(b"p2").unwrap();
        t7.rollback();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_commit_failure_releases_locks_snapshot_and_unique_pending() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t2.lock(b"lk").unwrap();
        t2.set(b"lk", b"x").unwrap();
        t2.register_unique(b"u2").unwrap();
        t2.note_read_key(b"k").unwrap();
        t1.set(b"k", b"v1").unwrap();
        t1.commit().unwrap();

        // t2's read dependency on k conflicts with t1's committed write.
        assert_eq!(t2.commit(), Err(Error::WriteConflict));
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
        expect_not_found(&db, b"lk");
        must_get(&db, b"k", b"v1");

        // Locks and pending unique claims were released by the failed commit.
        let mut t3 = Txn::begin(&db).unwrap();
        t3.lock(b"lk").unwrap();
        t3.register_unique(b"u2").unwrap();
        t3.rollback();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_snapshot_pins_released() {
        let db = open_test_db();
        db.set(b"k", b"v0").unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        let mut t1 = Txn::begin(&db).unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 1);
        t1.set(b"k", b"v1").unwrap();
        t1.commit().unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        let mut t2 = Txn::begin(&db).unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 1);
        t2.set(b"k", b"v2").unwrap();
        t2.rollback();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        let mut t3 = Txn::begin(&db).unwrap();
        let mut t4 = Txn::begin(&db).unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 2);
        t3.set(b"k", b"w3").unwrap();
        t4.set(b"k", b"w4").unwrap();
        t3.commit().unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 1);
        assert_eq!(t4.commit(), Err(Error::WriteConflict));
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        {
            let mut t5 = Txn::begin(&db).unwrap();
            t5.set(b"k", b"dropped").unwrap();
            assert_eq!(db.get_metrics().pinned_snapshots, 1);
            // t5 drops while active: Drop rolls back and releases the pin.
        }
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        // Drop also releases row locks.
        {
            let mut t6 = Txn::begin(&db).unwrap();
            t6.lock(b"drop-lock").unwrap();
        }
        let mut t7 = Txn::begin(&db).unwrap();
        t7.lock(b"drop-lock").unwrap();
        t7.rollback();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn txn_empty_snapshot_sees_nothing() {
        let db = open_test_db();
        let tx = Txn::begin(&db).unwrap();
        db.set(b"k", b"v").unwrap();
        assert_eq!(tx.get(b"k"), Err(Error::Kv(kv::Error::NotFound)));
        assert_eq!(tx.get_opt(b"k").unwrap(), None);
        let rows = tx.scan_prefix(b"").unwrap();
        assert!(rows.is_empty(), "empty snapshot scan saw rows: {rows:?}");
        // Read-only commit must not conflict.
        tx.commit().unwrap();
        must_get(&db, b"k", b"v");
    }

    #[test]
    fn txn_note_read_key_conflict_and_success() {
        let db = open_test_db();
        db.set(b"rk", b"v0").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        assert_eq!(tx.get(b"rk").unwrap(), bytes(b"v0"));
        tx.note_read_key(b"rk").unwrap();
        db.set(b"rk", b"v1").unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
        must_get(&db, b"rk", b"v1");

        let mut tx = Txn::begin(&db).unwrap();
        assert_eq!(tx.get(b"rk").unwrap(), bytes(b"v1"));
        tx.note_read_key(b"rk").unwrap();
        tx.commit().unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        // A missing key read is also a dependency: a concurrent insert conflicts.
        let mut absent = Txn::begin(&db).unwrap();
        assert_eq!(absent.get_opt(b"missing").unwrap(), None);
        absent.note_read_key(b"missing").unwrap();
        db.set(b"missing", b"v").unwrap();
        assert_eq!(absent.commit(), Err(Error::WriteConflict));
        must_get(&db, b"missing", b"v");
    }

    #[test]
    fn txn_fence_rows_conflicts_on_prefix_writes() {
        let db = open_test_db();
        db.set(b"cat/T", b"s1").unwrap();

        // FenceRows marks the table row-written; missing schema is untracked.
        let mut tx = Txn::begin(&db).unwrap();
        tx.fence_rows(b"T", b"row/").unwrap();
        assert_eq!(tx.commit(), Err(Error::SchemaUntracked));
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        // Concurrent write under the fenced prefix causes a write conflict.
        let mut tx = Txn::begin(&db).unwrap();
        tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
        tx.fence_rows(b"T", b"row/").unwrap();
        tx.set(b"other", b"o").unwrap();
        db.set(b"row/1", b"v").unwrap();
        assert_eq!(tx.commit(), Err(Error::WriteConflict));
        expect_not_found(&db, b"other");
        assert_eq!(db.get_metrics().pinned_snapshots, 0);

        // Writes outside the fenced prefix do not conflict.
        let mut tx = Txn::begin(&db).unwrap();
        tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
        tx.fence_rows(b"T", b"row/").unwrap();
        tx.set(b"other", b"ok").unwrap();
        db.set(b"unrelated", b"u").unwrap();
        tx.commit().unwrap();
        must_get(&db, b"other", b"ok");
        must_get(&db, b"unrelated", b"u");
        must_get(&db, b"row/1", b"v");
    }

    #[test]
    fn txn_get_opt_distinguishes_absent_and_empty() {
        let db = open_test_db();
        db.set(b"empty", b"").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        assert_eq!(tx.get(b"empty").unwrap(), bytes(b""));
        assert_eq!(tx.get_opt(b"empty").unwrap(), Some(bytes(b"")));
        assert_eq!(tx.get_opt(b"missing").unwrap(), None);
        assert_eq!(tx.get(b"missing"), Err(Error::Kv(kv::Error::NotFound)));
        tx.set(b"new-empty", b"").unwrap();
        assert_eq!(tx.get_opt(b"new-empty").unwrap(), Some(bytes(b"")));
        tx.delete(b"empty").unwrap();
        assert_eq!(tx.get_opt(b"empty").unwrap(), None);
        assert_eq!(tx.get(b"empty"), Err(Error::Kv(kv::Error::NotFound)));
        tx.commit().unwrap();
        must_get(&db, b"new-empty", b"");
        expect_not_found(&db, b"empty");
    }

    #[test]
    fn closed_txn_rejects_all_operations() {
        let db = open_test_db();
        db.set(b"k", b"v").unwrap();
        let mut tx = Txn::begin(&db).unwrap();
        tx.abort_active();
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
        assert_eq!(tx.get(b"k"), Err(Error::TxnClosed));
        assert_eq!(tx.get_opt(b"k"), Err(Error::TxnClosed));
        assert_eq!(tx.scan_prefix(b""), Err(Error::TxnClosed));
        assert_eq!(tx.lock(b"k"), Err(Error::TxnClosed));
        assert_eq!(tx.set(b"k", b"v2"), Err(Error::TxnClosed));
        assert_eq!(tx.delete(b"k"), Err(Error::TxnClosed));
        assert_eq!(tx.merge(b"k", b"m"), Err(Error::TxnClosed));
        assert_eq!(tx.note_schema(b"T", b"cat/T", None), Err(Error::TxnClosed));
        assert_eq!(tx.note_row_write(b"T"), Err(Error::TxnClosed));
        assert_eq!(tx.fence_rows(b"T", b"row/"), Err(Error::TxnClosed));
        assert_eq!(tx.note_read_key(b"k"), Err(Error::TxnClosed));
        assert_eq!(tx.note_read_prefix(b"p/"), Err(Error::TxnClosed));
        assert_eq!(tx.savepoint(b"sp"), Err(Error::TxnClosed));
        assert_eq!(tx.rollback_to(b"sp"), Err(Error::TxnClosed));
        assert_eq!(tx.release_savepoint(b"sp"), Err(Error::TxnClosed));
        assert_eq!(tx.register_unique(b"u"), Err(Error::TxnClosed));
        assert_eq!(tx.commit(), Err(Error::TxnClosed));
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }

    #[test]
    fn concurrent_commits_same_key_serialize_atomically() {
        let db = open_test_db();
        for round in 0..25 {
            db.set(b"race", b"base").unwrap();
            let mut tx1 = Txn::begin(&db).unwrap();
            let mut tx2 = Txn::begin(&db).unwrap();
            tx1.set(b"race", b"one").unwrap();
            tx2.set(b"race", b"two").unwrap();
            let start = Arc::new(Barrier::new(3));
            let (r1, r2) = std::thread::scope(|scope| {
                let start1 = Arc::clone(&start);
                let h1 = scope.spawn(move || {
                    start1.wait();
                    tx1.commit()
                });
                let start2 = Arc::clone(&start);
                let h2 = scope.spawn(move || {
                    start2.wait();
                    tx2.commit()
                });
                start.wait();
                (
                    h1.join().expect("tx1 thread panicked"),
                    h2.join().expect("tx2 thread panicked"),
                )
            });
            let mut ok_count = 0;
            for res in [&r1, &r2] {
                match res {
                    Ok(()) => ok_count += 1,
                    Err(Error::WriteConflict) => {}
                    Err(err) => panic!("round {round}: unexpected commit err {err}"),
                }
            }
            assert_eq!(
                ok_count, 1,
                "round {round}: {ok_count} concurrent commits succeeded (r1={r1:?}, r2={r2:?})"
            );
            let expected: &[u8] = if r1.is_ok() { b"one" } else { b"two" };
            assert_eq!(db.get(b"race").unwrap().as_slice(), expected);
            assert_eq!(db.get_metrics().pinned_snapshots, 0);
        }
    }

    #[test]
    fn txn_shared_exclusive_locks_and_upgrade() {
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        let mut t3 = Txn::begin(&db).unwrap();

        t1.lock_shared(b"k").unwrap();
        t2.lock_shared(b"k").unwrap();
        assert_eq!(t3.lock(b"k"), Err(Error::LockConflict));
        assert_eq!(t1.lock(b"k"), Err(Error::LockConflict));
        // Another shared holder conflicts with an implicit X write check.
        assert_eq!(t1.set(b"k", b"v"), Err(Error::LockConflict));

        t2.rollback();
        // With the other S holder gone, t1 upgrades S -> X.
        t1.lock(b"k").unwrap();
        assert_eq!(t1.held_lock_mode(b"k"), Some(kv::LockMode::Exclusive));
        assert_eq!(t3.lock_shared(b"k"), Err(Error::LockConflict));
        t1.lock_shared(b"k").unwrap(); // X already covers S
        t1.rollback();

        t3.lock_shared(b"k").unwrap();
        let st = db.lock_stats();
        assert_eq!(st.active_locks, 1);
        assert_eq!(st.upgrades, 1);
        assert_eq!(st.conflict_rejects, 3);
    }

    #[test]
    fn txn_lock_wait_wakes_on_release_and_timeout_is_clean() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        t1.lock(b"k").unwrap();

        // Timeout path: no waiter left, exact timeout error and metric.
        let mut t2 = Txn::begin(&db).unwrap();
        let started = Instant::now();
        assert_eq!(
            t2.lock_exclusive(b"k", kv::LockWait::Timeout(Duration::from_millis(30))),
            Err(Error::LockTimeout)
        );
        assert!(started.elapsed() >= Duration::from_millis(20));
        assert_eq!(db.lock_stats().waiting_transactions, 0);
        assert_eq!(db.lock_stats().timeouts, 1);
        assert_eq!(db.get_metrics().lock_timeouts, 1);

        // Blocking path: a waiter wakes when the holder rolls back.
        let handle = db.db.clone();
        let (tx, rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let mut t3 = Txn::begin(&handle).unwrap();
            let res = t3.lock_exclusive(b"k", kv::LockWait::Forever);
            tx.send(res).unwrap();
            t3.rollback();
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.lock_stats().waiting_transactions != 1 {
            assert!(Instant::now() < deadline, "waiter was not enqueued");
            std::thread::sleep(Duration::from_millis(1));
        }
        t1.rollback();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
        thread.join().unwrap();
        let st = db.lock_stats();
        assert_eq!(st.waiting_transactions, 0);
        assert_eq!(st.active_locks, 0);
        assert!(st.waits >= 1);
    }

    #[test]
    fn txn_table_range_prefix_locks_conflict_with_rows() {
        use std::time::{Duration, Instant};
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        t1.lock_table_prefix(b"t", b"p/", kv::LockMode::Shared, kv::LockWait::NoWait)
            .unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        assert_eq!(
            t2.lock_table_row(b"t", b"p/a", kv::LockMode::Exclusive, kv::LockWait::NoWait),
            Err(Error::LockConflict)
        );
        t2.rollback();
        let mut t3 = Txn::begin(&db).unwrap();
        t3.lock_table_row(b"t", b"q/a", kv::LockMode::Exclusive, kv::LockWait::NoWait)
            .unwrap();
        let mut t4 = Txn::begin(&db).unwrap();
        assert_eq!(
            t4.lock_table_prefix(
                b"t",
                b"p/sub/",
                kv::LockMode::Exclusive,
                kv::LockWait::NoWait
            ),
            Err(Error::LockConflict)
        );
        t4.rollback();
        t1.rollback();

        let mut t5 = Txn::begin(&db).unwrap();
        t5.lock_table_row(b"t", b"p/a", kv::LockMode::Exclusive, kv::LockWait::NoWait)
            .unwrap();
        let mut t6 = Txn::begin(&db).unwrap();
        let started = Instant::now();
        assert_eq!(
            t6.lock_table_prefix(
                b"t",
                b"p/",
                kv::LockMode::Shared,
                kv::LockWait::Timeout(Duration::from_millis(25))
            ),
            Err(Error::LockTimeout)
        );
        assert!(started.elapsed() >= Duration::from_millis(15));
        t3.rollback();
        t5.rollback();
        t6.rollback();
        // Once the conflicting row X is gone, the range S lock succeeds.
        let mut t7 = Txn::begin(&db).unwrap();
        t7.lock_table_prefix(b"t", b"p/", kv::LockMode::Shared, kv::LockWait::NoWait)
            .unwrap();
        t7.rollback();
    }

    #[test]
    fn txn_table_row_and_metadata_lock_hierarchy() {
        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        let mut t3 = Txn::begin(&db).unwrap();
        t1.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
            .unwrap();
        t2.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
            .unwrap();
        assert_eq!(
            t3.lock_table(b"t", kv::LockMode::Exclusive, kv::LockWait::NoWait),
            Err(Error::LockConflict)
        );
        // Row S acquires table IS automatically (covered by existing table S).
        t1.lock_table_row(b"t", b"r1", kv::LockMode::Shared, kv::LockWait::NoWait)
            .unwrap();
        assert_eq!(
            t1.held_table_row_lock_mode(b"t", b"r1"),
            Some(kv::LockMode::Shared)
        );
        assert!(t1
            .lock_table_row(b"t", b"r1", kv::LockMode::Exclusive, kv::LockWait::NoWait)
            .is_err());
        // Two row-X locks on different rows only need compatible table IX.
        t2.rollback();
        t3.rollback();
        t1.rollback();

        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.lock_table_row(b"t", b"r1", kv::LockMode::Exclusive, kv::LockWait::NoWait)
            .unwrap();
        t2.lock_table_row(b"t", b"r2", kv::LockMode::Exclusive, kv::LockWait::NoWait)
            .unwrap();
        assert_eq!(
            t2.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait),
            Err(Error::LockConflict)
        );
        assert_eq!(
            t2.lock_metadata(b"cat:t", kv::LockMode::Shared, kv::LockWait::NoWait),
            Ok(())
        );
        let mut t3 = Txn::begin(&db).unwrap();
        assert_eq!(
            t3.lock_metadata(b"cat:t", kv::LockMode::Exclusive, kv::LockWait::NoWait),
            Err(Error::LockConflict)
        );
        t1.rollback();
        t2.rollback();
        t3.rollback();
    }

    #[test]
    fn txn_lock_deadlock_detected_via_wait_for_graph() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let db = open_test_db();
        let mut t1 = Txn::begin(&db).unwrap();
        let mut t2 = Txn::begin(&db).unwrap();
        t1.lock(b"a").unwrap();
        t2.lock(b"b").unwrap();

        let (tx, rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let res = t2.lock_exclusive(b"a", kv::LockWait::Forever);
            tx.send(res).unwrap();
            t2.rollback();
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.lock_stats().waiting_transactions != 1 {
            assert!(Instant::now() < deadline, "t2 did not wait on a");
            std::thread::sleep(Duration::from_millis(1));
        }
        // T1 waiting on b (held by T2) would form T1 -> T2 -> T1.
        assert_eq!(
            t1.lock_exclusive(b"b", kv::LockWait::Forever),
            Err(Error::Deadlock)
        );
        assert_eq!(db.lock_stats().deadlocks, 1);
        assert_eq!(db.get_metrics().lock_deadlocks, 1);
        t1.rollback();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
        thread.join().unwrap();
        assert_eq!(db.lock_stats().active_locks, 0);
    }
}
