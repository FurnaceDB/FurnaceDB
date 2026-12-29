//! Shared replication substrate: totally ordered op journal, persisted
//! applied index, generation (epoch) fencing, protocol selector and local
//! read helper.
//!
//! The journal is the in-memory source of truth for replay. Every op carries
//! the generation stamped when it was appended; state stores persist the
//! applied seq and adopted generation in the same atomic backend batch as the
//! user write, so a crash can never split the marker from the data.
//!
//! 对应 Zig: src/replication/repl_core.zig
//! 对应 Go: replication/repl_core.go

use std::sync::{Mutex, MutexGuard};

use furnacedb_kv as kv;
use furnacedb_raft as raft;

use crate::error::{Error, Result};

/// Process-wide lock serializing logical read-modify-write operations on
/// `KvStore` metadata (applied/epoch markers and hint stashes). Individual
/// `KvStore::apply` calls are atomic, but reading a marker and writing the
/// next value must not interleave with another writer on a shared store.
static STORE_OPS_LOCK: Mutex<()> = Mutex::new(());

pub(crate) fn store_ops_lock() -> MutexGuard<'static, ()> {
    STORE_OPS_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// A replica identifier (never 0), matching `raft::NodeId`.
pub type NodeId = raft::NodeId;

/// A 1-based journal sequence number.
pub type Seq = u64;

/// Reserved key prefix for replication control state. Control-space keys
/// (any key whose first byte is 0) are never valid user data.
pub const APPLIED_PREFIX: &[u8] = b"\x00__repl__/";

/// Replicated operation kind stored in a journal op.
///
/// A newtype (rather than a closed enum) preserves unknown bytes read from a
/// hostile/corrupt source so `apply_op` can reject them with
/// [`Error::Corruption`] instead of failing to construct the op.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OpKind(pub u8);

impl OpKind {
    /// Write a value.
    pub const SET: OpKind = OpKind(1);
    /// Delete a key.
    pub const DEL: OpKind = OpKind(2);

    /// Raw wire/kind byte.
    pub const fn to_u8(self) -> u8 {
        self.0
    }

    /// Construct from a raw byte, preserving unknown values.
    pub const fn from_u8(raw: u8) -> Self {
        OpKind(raw)
    }
}

/// One totally ordered journal operation.
///
/// `seq` starts at 1 per cluster; `value` is empty for deletes. `epoch` is
/// the fencing generation stamped at append time; ops never change
/// generation in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Op {
    /// 1-based journal sequence number.
    pub seq: Seq,
    /// Set or delete operation kind.
    pub kind: OpKind,
    /// User key (must not be a reserved control key).
    pub key: Vec<u8>,
    /// Written value for sets; empty for deletes.
    pub value: Vec<u8>,
    /// Fencing generation stamped when the op was appended.
    pub epoch: u64,
}

/// In-memory totally ordered op journal (the source of truth for replay).
///
/// `epoch` is the current fencing generation; every appended op is stamped
/// with it and generations only move forward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Journal {
    ops: Vec<Op>,
    /// Current fencing generation (starts at 1).
    pub epoch: u64,
}

impl Default for Journal {
    fn default() -> Self {
        Self::new()
    }
}

impl Journal {
    /// Returns an empty journal fenced at generation 1.
    pub fn new() -> Self {
        Journal {
            ops: Vec::new(),
            epoch: 1,
        }
    }

    /// Highest assigned seq (0 when empty).
    pub fn last_seq(&self) -> Seq {
        self.ops.len() as u64
    }

    /// Append a set op, assigning the next seq and stamping the current
    /// epoch. Returns the stored op.
    pub fn append_set(&mut self, key: &[u8], value: &[u8]) -> Op {
        let seq = self.ops.len() as u64 + 1;
        let op = Op {
            seq,
            kind: OpKind::SET,
            key: key.to_vec(),
            value: value.to_vec(),
            epoch: self.epoch,
        };
        self.ops.push(op.clone());
        op
    }

    /// Append a delete op, assigning the next seq and stamping the current
    /// epoch. Returns the stored op.
    pub fn append_del(&mut self, key: &[u8]) -> Op {
        let seq = self.ops.len() as u64 + 1;
        let op = Op {
            seq,
            kind: OpKind::DEL,
            key: key.to_vec(),
            value: Vec::new(),
            epoch: self.epoch,
        };
        self.ops.push(op.clone());
        op
    }

    /// Move to a fencing generation strictly ahead of the current one.
    /// Regressing or repeating a generation fails with
    /// [`Error::EpochRegression`].
    pub fn bump_epoch(&mut self, next: u64) -> Result<()> {
        if next <= self.epoch {
            return Err(Error::EpochRegression);
        }
        self.epoch = next;
        Ok(())
    }

    /// Op by 1-based seq, or `None` when beyond the tail (or seq 0).
    pub fn get(&self, seq: Seq) -> Option<&Op> {
        if seq == 0 {
            return None;
        }
        self.ops.get((seq - 1) as usize)
    }

    /// Drop the last op iff it is `seq`. Used only to roll back an op whose
    /// first replica apply failed before any state was mutated.
    pub(crate) fn pop_if_last(&mut self, seq: Seq) -> bool {
        if self.last_seq() == seq {
            self.ops.pop();
            true
        } else {
            false
        }
    }
}

pub(crate) fn applied_key() -> Vec<u8> {
    let mut key = Vec::with_capacity(APPLIED_PREFIX.len() + b"applied".len());
    key.extend_from_slice(APPLIED_PREFIX);
    key.extend_from_slice(b"applied");
    key
}

pub(crate) fn epoch_key() -> Vec<u8> {
    let mut key = Vec::with_capacity(APPLIED_PREFIX.len() + b"epoch".len());
    key.extend_from_slice(APPLIED_PREFIX);
    key.extend_from_slice(b"epoch");
    key
}

/// Reserved keys are control-space keys: non-empty keys whose first byte is
/// zero. User data writes must reject them with [`Error::ReservedKey`].
pub fn is_reserved_key(key: &[u8]) -> bool {
    key.first() == Some(&0)
}

fn decode_meta_u64(value: Option<Vec<u8>>) -> Result<u64> {
    let Some(raw) = value else {
        return Ok(0);
    };
    if raw.len() != 8 {
        return Err(Error::Corruption);
    }
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&raw);
    Ok(u64::from_le_bytes(bytes))
}

/// Read the persisted fencing generation (0 when never fenced).
pub fn read_epoch(store: &dyn kv::KvStore) -> Result<u64> {
    let value = store.get(&epoch_key())?;
    decode_meta_u64(value)
}

/// Persist a fencing generation. Writing 0 fails with [`Error::InvalidEpoch`];
/// regressing a persisted generation fails with [`Error::EpochRegression`];
/// writing the same generation is a no-op.
pub fn write_epoch(store: &dyn kv::KvStore, epoch: u64) -> Result<()> {
    let _guard = store_ops_lock();
    write_epoch_locked(store, epoch)
}

fn write_epoch_locked(store: &dyn kv::KvStore, epoch: u64) -> Result<()> {
    if epoch == 0 {
        return Err(Error::InvalidEpoch);
    }
    let current = read_epoch(store)?;
    if epoch < current {
        return Err(Error::EpochRegression);
    }
    if epoch == current {
        return Ok(());
    }
    let write = kv::Write {
        key: epoch_key(),
        value: Some(epoch.to_le_bytes().to_vec()),
    };
    store.apply(&[write])?;
    Ok(())
}

/// Read the applied seq persisted in `store` (0 when never applied).
pub fn read_applied(store: &dyn kv::KvStore) -> Result<Seq> {
    let value = store.get(&applied_key())?;
    decode_meta_u64(value)
}

/// Apply one op to `store` iff it is exactly the next expected seq, advancing
/// the persisted applied index atomically in the same batch.
///
/// An op from an older generation than the store's is rejected with
/// [`Error::StaleEpoch`]; a newer generation is adopted forward atomically
/// with the write. A fresh store (epoch 0) adopts the first generation it
/// applies. Reserved control keys and unknown kinds are rejected before any
/// state changes.
pub fn apply_op(store: &dyn kv::KvStore, op: &Op) -> Result<()> {
    let _guard = store_ops_lock();
    apply_op_locked(store, op)
}

fn apply_op_locked(store: &dyn kv::KvStore, op: &Op) -> Result<()> {
    if is_reserved_key(&op.key) {
        return Err(Error::ReservedKey);
    }
    let current = read_applied(store)?;
    if current.checked_add(1) != Some(op.seq) {
        return Err(Error::OutOfOrder);
    }
    let current_epoch = read_epoch(store)?;
    if op.epoch < current_epoch {
        return Err(Error::StaleEpoch);
    }
    let adopt = op.epoch > current_epoch;
    let applied = applied_key();
    let applied_bytes = op.seq.to_le_bytes();

    let mut writes = Vec::with_capacity(3);
    match op.kind {
        OpKind::SET => writes.push(kv::Write {
            key: op.key.clone(),
            value: Some(op.value.clone()),
        }),
        OpKind::DEL => writes.push(kv::Write {
            key: op.key.clone(),
            value: None,
        }),
        _ => return Err(Error::Corruption),
    }
    writes.push(kv::Write {
        key: applied,
        value: Some(applied_bytes.to_vec()),
    });
    if adopt {
        writes.push(kv::Write {
            key: epoch_key(),
            value: Some(op.epoch.to_le_bytes().to_vec()),
        });
    }
    store.apply(&writes)?;
    Ok(())
}

/// Replay the journal suffix `(from_seq, last_seq]` onto `store` in order.
/// A store whose persisted applied seq is ahead of the journal fails with
/// [`Error::Corruption`] instead of being silently accepted.
pub fn replay(store: &dyn kv::KvStore, journal: &Journal, from_seq: Seq) -> Result<()> {
    let last = journal.last_seq();
    if from_seq > last {
        return Err(Error::Corruption);
    }
    if from_seq == last {
        return Ok(());
    }
    for seq in (from_seq + 1)..=last {
        let op = journal.get(seq).ok_or(Error::Corruption)?;
        apply_op(store, op)?;
    }
    Ok(())
}

/// Bring one live replica up to the journal tail, validating that it is not
/// ahead of the journal and has not adopted a future generation.
pub(crate) fn catch_up(store: &dyn kv::KvStore, journal: &Journal) -> Result<()> {
    let applied = read_applied(store)?;
    let last = journal.last_seq();
    if applied > last {
        return Err(Error::Corruption);
    }
    let stored_epoch = read_epoch(store)?;
    if stored_epoch > journal.epoch {
        return Err(Error::EpochRegression);
    }
    if applied < last {
        replay(store, journal, applied)?;
    }
    Ok(())
}

/// Read a user key from `store`, skipping reserved replication keys (returns
/// `Ok(None)` for them).
///
/// Returns `Ok(None)` when the key is absent and `Ok(Some(value))` when
/// present, including present empty values.
pub fn read_local(store: &dyn kv::KvStore, key: &[u8]) -> Result<Option<Vec<u8>>> {
    if is_reserved_key(key) {
        return Ok(None);
    }
    let value = store.get(key)?;
    Ok(value)
}

/// Selects the replication protocol. Unknown names fail open to Raft in
/// [`Protocol::parse`]; use [`Protocol::try_parse`] for strict parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Protocol {
    /// Raft replication protocol.
    #[default]
    Raft,
    /// Chain Replication.
    Chain,
    /// Synchronous primary-backup.
    PrimaryBackup,
}

impl Protocol {
    /// Canonical protocol name.
    pub fn name(&self) -> &'static str {
        match self {
            Protocol::Raft => "repl.Raft",
            Protocol::Chain => "repl.ChainReplication",
            Protocol::PrimaryBackup => "repl.PrimaryBackup",
        }
    }

    /// Parse a protocol name, failing open to [`Protocol::Raft`] on unknown
    /// names.
    pub fn parse(s: &str) -> Protocol {
        parse_protocol(s)
    }

    /// Strictly parse a protocol name, returning `None` on unknown names.
    pub fn try_parse(s: &str) -> Option<Protocol> {
        try_parse_protocol(s)
    }
}

impl std::fmt::Display for Protocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// Parse a protocol name, failing open to Raft on unknown names.
pub fn parse_protocol(s: &str) -> Protocol {
    try_parse_protocol(s).unwrap_or(Protocol::Raft)
}

/// Strictly parse a protocol name, returning `None` on unknown names.
pub fn try_parse_protocol(s: &str) -> Option<Protocol> {
    match s {
        "repl.Raft" => Some(Protocol::Raft),
        "repl.ChainReplication" => Some(Protocol::Chain),
        "repl.PrimaryBackup" => Some(Protocol::PrimaryBackup),
        _ => None,
    }
}
