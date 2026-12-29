//! Chain Replication (head writes, tail reads, tail-acked receipts,
//! fail-stop failover with explicit epoch fencing).
//!
//! `ChainCluster` owns real on-disk FurnaceDB replicas plus the shared op
//! journal. Writes enter at the head (`order[0]`) and are acknowledged only
//! after the tail applied them; linearizable reads go to the tail, while
//! stale reads may hit any live member. Killed members keep their disk
//! directories for `rejoin`, which replays the missed journal suffix.
//!
//! 对应 Zig: src/replication/chain.zig
//! 对应 Go: replication/chain.go

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::repl_core::{
    apply_op, catch_up, is_reserved_key, read_applied, read_epoch, read_local, replay, write_epoch,
    Journal, NodeId, Op, Seq,
};
use crate::support::store_of;

/// Acknowledges a chain write: it was applied end-to-end through the tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ChainReceipt {
    /// Journal sequence number assigned to the written op.
    pub seq: Seq,
    /// Tail node that acknowledged the op end-to-end.
    pub tail: NodeId,
}

/// A chain of FurnaceDB-backed replicas (`head -> ... -> tail`).
///
/// Owns the DBs, directories and journal. Writes are journaled and
/// propagated in `order`; reads target the tail (linearizable) or any live
/// member (possibly stale). `Drop` closes every open replica DB; the on-disk
/// directories are kept.
pub struct ChainCluster {
    /// Root directory holding one `n<id>` subdirectory per replica.
    pub base_dir: PathBuf,
    /// Head to tail, live members only.
    pub order: Vec<NodeId>,
    /// Open replica DB handles by node id.
    pub dbs: HashMap<NodeId, kv::DB>,
    /// On-disk replica directory by node id (kept after kill).
    pub dirs: HashMap<NodeId, PathBuf>,
    /// Explicitly killed/offline members (disk kept for rejoin).
    pub down: HashSet<NodeId>,
    /// Shared totally ordered op journal.
    pub journal: Journal,
}

impl ChainCluster {
    /// Opens `n` replicas (ids `1..=n`, head=1, tail=n) under `base_dir`.
    ///
    /// Returns [`Error::EmptyChain`] when `n < 1`.
    pub fn open(base_dir: impl AsRef<Path>, n: usize) -> Result<Self> {
        if n == 0 {
            return Err(Error::EmptyChain);
        }
        let base_dir = base_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&base_dir).map_err(|e| Error::from_io(&e))?;
        let mut cluster = ChainCluster {
            base_dir,
            order: Vec::with_capacity(n),
            dbs: HashMap::with_capacity(n),
            dirs: HashMap::with_capacity(n),
            down: HashSet::new(),
            journal: Journal::new(),
        };
        for id in 1..=n as NodeId {
            if let Err(err) = cluster.add_node(id) {
                cluster.close();
                return Err(err);
            }
            cluster.order.push(id);
        }
        Ok(cluster)
    }

    pub(crate) fn node_dir_name(&self, id: NodeId) -> PathBuf {
        self.base_dir.join(format!("n{id}"))
    }

    fn add_node(&mut self, id: NodeId) -> Result<()> {
        let dirname = self.node_dir_name(id);
        std::fs::create_dir_all(&dirname).map_err(|e| Error::from_io(&e))?;
        self.dirs.insert(id, dirname.clone());
        match kv::DB::open(&dirname, kv::Options::for_tests()) {
            Ok(db) => {
                let has_state = {
                    let store = store_of(&db);
                    match (read_applied(&store), read_epoch(&store)) {
                        (Ok(applied), Ok(epoch)) => Ok(applied != 0 || epoch != 0),
                        (Err(err), _) | (_, Err(err)) => Err(err),
                    }
                };
                match has_state {
                    Ok(false) => {
                        self.dbs.insert(id, db);
                        Ok(())
                    }
                    Ok(true) => {
                        let _ = db.close();
                        self.dirs.remove(&id);
                        Err(Error::UnsupportedReopen)
                    }
                    Err(err) => {
                        let _ = db.close();
                        self.dirs.remove(&id);
                        Err(err)
                    }
                }
            }
            Err(err) => {
                self.dirs.remove(&id);
                Err(Error::from(err))
            }
        }
    }

    /// Closes every replica DB. The on-disk directories are kept.
    pub fn close(&mut self) {
        for (_, db) in self.dbs.drain() {
            let _ = db.close();
        }
        self.dirs.clear();
        self.order.clear();
        self.down.clear();
        self.journal = Journal::new();
    }

    /// Live head id, or 0 when the chain is empty.
    pub fn head(&self) -> NodeId {
        self.order.first().copied().unwrap_or(0)
    }

    /// Live tail id, or 0 when the chain is empty.
    pub fn tail(&self) -> NodeId {
        self.order.last().copied().unwrap_or(0)
    }

    /// Whether `id` is a live chain member right now.
    pub fn is_member(&self, id: NodeId) -> bool {
        !self.down.contains(&id) && self.dbs.contains_key(&id)
    }

    /// Applied seq of one node (0 when down/unknown or metadata is corrupt).
    pub fn applied_index(&self, id: NodeId) -> Seq {
        if self.down.contains(&id) {
            return 0;
        }
        let Some(db) = self.dbs.get(&id) else {
            return 0;
        };
        let store = store_of(db);
        read_applied(&store).unwrap_or(0)
    }

    /// Whole-chain liveness gate, called before journaling so a failed write
    /// leaves no trace.
    fn check_live(&self) -> Result<()> {
        if self.order.is_empty() {
            return Err(Error::EmptyChain);
        }
        for &id in &self.order {
            if !self.is_member(id) {
                return Err(Error::NodeDown);
            }
        }
        Ok(())
    }

    fn ensure_all_caught_up(&self) -> Result<()> {
        for &id in &self.order {
            let db = self.dbs.get(&id).ok_or(Error::NodeDown)?;
            let store = store_of(db);
            catch_up(&store, &self.journal)?;
        }
        Ok(())
    }

    fn quarantine(&mut self, id: NodeId) {
        if let Some(db) = self.dbs.remove(&id) {
            let _ = db.close();
        }
        self.down.insert(id);
    }

    fn propagate(&mut self, op: &Op, applied: &mut usize) -> Result<()> {
        let order = self.order.clone();
        for id in order {
            let res = {
                let db = self.dbs.get(&id).ok_or(Error::NodeDown)?;
                let store = store_of(db);
                apply_op(&store, op)
            };
            match res {
                Ok(()) => *applied += 1,
                Err(err) => {
                    self.quarantine(id);
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Writes through the head; acknowledged after the tail applied it.
    pub fn write(&mut self, key: &[u8], value: &[u8]) -> Result<ChainReceipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        self.check_live()?;
        self.ensure_all_caught_up()?;
        let op = self.journal.append_set(key, value);
        let mut applied = 0usize;
        if let Err(err) = self.propagate(&op, &mut applied) {
            if applied == 0 {
                self.journal.pop_if_last(op.seq);
            }
            return Err(err);
        }
        Ok(ChainReceipt {
            seq: op.seq,
            tail: self.tail(),
        })
    }

    /// Deletes through the head (a tombstone walks the chain like any op).
    pub fn delete(&mut self, key: &[u8]) -> Result<ChainReceipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        self.check_live()?;
        self.ensure_all_caught_up()?;
        let op = self.journal.append_del(key);
        let mut applied = 0usize;
        if let Err(err) = self.propagate(&op, &mut applied) {
            if applied == 0 {
                self.journal.pop_if_last(op.seq);
            }
            return Err(err);
        }
        Ok(ChainReceipt {
            seq: op.seq,
            tail: self.tail(),
        })
    }

    /// Linearizable read from the tail (sees every acked write).
    /// `Ok(None)` means absent; `Ok(Some(empty))` means present empty.
    pub fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let tail = self.tail();
        if tail == 0 {
            return Err(Error::EmptyChain);
        }
        if !self.is_member(tail) {
            return Err(Error::NodeDown);
        }
        let db = self.dbs.get(&tail).ok_or(Error::NodeDown)?;
        let store = store_of(db);
        read_local(&store, key)
    }

    /// Possibly-stale read from any live member.
    pub fn read_stale(&self, id: NodeId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        if !self.is_member(id) {
            return Err(Error::UnknownNode);
        }
        let db = self.dbs.get(&id).ok_or(Error::UnknownNode)?;
        let store = store_of(db);
        read_local(&store, key)
    }

    /// Crashes a member (disk kept for `rejoin`). Down members block writes
    /// until `reconfigure` or `rejoin`.
    pub fn kill(&mut self, id: NodeId) -> Result<()> {
        let Some(db) = self.dbs.remove(&id) else {
            return Err(Error::UnknownNode);
        };
        let _ = db.close();
        self.down.insert(id);
        Ok(())
    }

    /// Excises down members from the chain (head/tail move as needed) and
    /// fences the generation forward.
    ///
    /// `new_epoch` must strictly exceed the journal's current generation,
    /// else [`Error::EpochRegression`].
    pub fn reconfigure(&mut self, new_epoch: u64) -> Result<()> {
        if new_epoch == 0 || new_epoch <= self.journal.epoch {
            return Err(Error::EpochRegression);
        }
        let kept: Vec<NodeId> = self
            .order
            .iter()
            .copied()
            .filter(|id| !self.down.contains(id) && self.dbs.contains_key(id))
            .collect();
        if kept.is_empty() {
            // No live members remain: clear the chain view but do not fence
            // the generation or touch any node store.
            self.order.clear();
            return Err(Error::EmptyChain);
        }
        // Catch retained members up under the old generation before fencing:
        // replaying old-epoch ops onto a fenced node would fail StaleEpoch.
        for &id in &kept {
            let db = self.dbs.get(&id).ok_or(Error::NodeDown)?;
            let store = store_of(db);
            catch_up(&store, &self.journal)?;
        }
        self.journal.bump_epoch(new_epoch)?;
        let mut first_err: Option<Error> = None;
        for &id in &kept {
            let res = match self.dbs.get(&id) {
                Some(db) => {
                    let store = store_of(db);
                    write_epoch(&store, new_epoch)
                }
                None => Err(Error::NodeDown),
            };
            if let Err(err) = res {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        self.order = kept;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    /// Reopens a killed node at the tail and replays the journal suffix it
    /// missed, in order.
    ///
    /// A node whose disk claims a newer generation than the journal fails
    /// with [`Error::EpochRegression`] instead of silently merging. Failed
    /// rejoin closes and removes the handle; the node is no longer marked
    /// down (matching Zig fetchRemove-before-open).
    pub fn rejoin(&mut self, id: NodeId) -> Result<()> {
        if self.dbs.contains_key(&id) {
            return Err(Error::AlreadyUp);
        }
        self.down.remove(&id);
        let Some(dirname) = self.dirs.get(&id).cloned() else {
            return Err(Error::UnknownNode);
        };
        let db = kv::DB::open(&dirname, kv::Options::for_tests())?;
        self.dbs.insert(id, db);
        if let Err(err) = self.rejoin_replay(id) {
            if let Some(db) = self.dbs.remove(&id) {
                let _ = db.close();
            }
            return Err(err);
        }
        // Rejoin always places the node at the tail. If it was killed without
        // an intervening reconfigure, its old slot is still in `order`; remove
        // it first so `order` never contains duplicates (which would apply ops
        // twice and trip ErrOutOfOrder after already journaling the op).
        let mut order: Vec<NodeId> = self
            .order
            .iter()
            .copied()
            .filter(|&existing| existing != id)
            .collect();
        order.push(id);
        self.order = order;
        Ok(())
    }

    fn rejoin_replay(&self, id: NodeId) -> Result<()> {
        let db = self.dbs.get(&id).cloned().ok_or(Error::UnknownNode)?;
        let store = store_of(&db);
        let from = read_applied(&store)?;
        let stored_epoch = read_epoch(&store)?;
        if stored_epoch > self.journal.epoch {
            return Err(Error::EpochRegression);
        }
        replay(&store, &self.journal, from)?;
        write_epoch(&store, self.journal.epoch)?;
        Ok(())
    }
}

impl Drop for ChainCluster {
    fn drop(&mut self) {
        self.close();
    }
}

/// Opens `n` replicas (ids `1..=n`, head=1, tail=n) under `base_dir`.
pub fn open_chain_cluster(base_dir: impl AsRef<Path>, n: usize) -> Result<ChainCluster> {
    ChainCluster::open(base_dir, n)
}
