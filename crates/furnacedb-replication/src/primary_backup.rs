//! Synchronous primary-backup replication with all or majority ack policies.
//!
//! `PBCluster` owns three real on-disk FurnaceDB replicas (ids 1..=3), the
//! shared op journal and the current primary id. Writes are journaled only
//! after the policy gate accepts them, applied on the primary first and then
//! on live backups in ascending id order, and acknowledged according to the
//! fixed [`AckPolicy`]. Down backups under majority policy miss the op and
//! catch up through `rejoin` replay.
//!
//! 对应 Zig: src/replication/primary_backup.zig
//! 对应 Go: replication/primary_backup.go

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::repl_core::{
    apply_op, catch_up, is_reserved_key, read_applied, read_epoch, read_local, replay, write_epoch,
    Journal, NodeId, Op, Seq,
};
use crate::support::store_of;

/// Chooses when a primary-backup write is acknowledged. The policy is fixed
/// at open for the cluster lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum AckPolicy {
    /// Requires every member to apply (a down member blocks writes with
    /// [`Error::NodeDown`]).
    #[default]
    All,
    /// Requires primary + majority of 3 (2 of 3) applied.
    Majority,
}

/// Acknowledges a primary-backup write, durable per the ack policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BackupReceipt {
    /// Journal sequence number assigned to the written op.
    pub seq: Seq,
    /// Primary node that served the write.
    pub primary: NodeId,
}

/// A synchronous primary-backup cluster of 3 replicas.
///
/// Owns the DBs, directories and journal. `Drop` closes every open replica
/// DB; the on-disk directories are kept for restore/rejoin.
pub struct PBCluster {
    /// Root directory holding one `n<id>` subdirectory per replica.
    pub base_dir: PathBuf,
    /// Current primary id; 0 means no primary.
    pub primary: NodeId,
    /// Open replica DB handles by node id.
    pub dbs: HashMap<NodeId, kv::DB>,
    /// On-disk replica directory by node id (kept after kill).
    pub dirs: HashMap<NodeId, PathBuf>,
    /// Explicitly killed/offline members (disk kept for rejoin).
    pub down: HashSet<NodeId>,
    /// Fixed ack policy for this cluster's lifetime.
    pub policy: AckPolicy,
    /// Shared totally ordered op journal.
    pub journal: Journal,
}

impl PBCluster {
    /// Opens 3 replicas (ids 1..=3, primary=1) under `base_dir`.
    pub fn open(base_dir: impl AsRef<Path>, policy: AckPolicy) -> Result<Self> {
        let base_dir = base_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&base_dir).map_err(|e| Error::from_io(&e))?;
        let mut cluster = PBCluster {
            base_dir,
            primary: 1,
            dbs: HashMap::with_capacity(3),
            dirs: HashMap::with_capacity(3),
            down: HashSet::new(),
            policy,
            journal: Journal::new(),
        };
        for id in 1..=3 as NodeId {
            if let Err(err) = cluster.add_node(id) {
                cluster.close();
                return Err(err);
            }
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
        self.down.clear();
        self.journal = Journal::new();
    }

    /// Live primary id, or 0 after the primary is killed until failover.
    pub fn live_primary(&self) -> NodeId {
        let primary = self.primary;
        if primary == 0 {
            return 0;
        }
        if self.down.contains(&primary) {
            return 0;
        }
        if !self.dbs.contains_key(&primary) {
            return 0;
        }
        primary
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

    fn applied_index_checked(&self, id: NodeId) -> Result<Seq> {
        let db = self.dbs.get(&id).ok_or(Error::UnknownNode)?;
        let store = store_of(db);
        read_applied(&store)
    }

    fn live_nodes(&self) -> Vec<NodeId> {
        let mut out = Vec::with_capacity(3);
        for id in 1..=3 as NodeId {
            if !self.down.contains(&id) && self.dbs.contains_key(&id) {
                out.push(id);
            }
        }
        out
    }

    /// Live backup ids excluding the primary and down nodes, ascending.
    fn live_backups(&self) -> Vec<NodeId> {
        self.live_nodes()
            .into_iter()
            .filter(|&id| self.primary == 0 || id != self.primary)
            .collect()
    }

    fn need_acks(&self) -> usize {
        match self.policy {
            AckPolicy::All => 3,
            AckPolicy::Majority => 2,
        }
    }

    /// Policy gate checked before journaling: deterministic refusals leave no
    /// trace anywhere.
    fn check_policy(&self) -> Result<NodeId> {
        let primary = self.live_primary();
        if primary == 0 {
            return Err(Error::NoPrimary);
        }
        if self.policy == AckPolicy::All {
            for id in 1..=3 as NodeId {
                if self.down.contains(&id) || !self.dbs.contains_key(&id) {
                    return Err(Error::NodeDown);
                }
            }
        } else {
            let live = 1 + self.live_backups().len();
            if live < self.need_acks() {
                return Err(Error::NoQuorum);
            }
        }
        Ok(primary)
    }

    fn ensure_live_caught_up(&self) -> Result<()> {
        for id in self.live_nodes() {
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

    fn replicate(&mut self, op: &Op, primary: NodeId) -> (usize, Result<()>) {
        let primary_res = match self.dbs.get(&primary) {
            Some(db) => {
                let store = store_of(db);
                apply_op(&store, op)
            }
            None => Err(Error::NoPrimary),
        };
        if let Err(err) = primary_res {
            self.quarantine(primary);
            return (0, Err(err));
        }
        let mut acked: usize = 1;
        let mut first_err: Option<Error> = None;
        for id in self.live_backups() {
            let res = match self.dbs.get(&id) {
                Some(db) => {
                    let store = store_of(db);
                    apply_op(&store, op)
                }
                None => continue,
            };
            match res {
                Ok(()) => acked += 1,
                Err(err) => {
                    self.quarantine(id);
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        if acked < self.need_acks() {
            return (acked, Err(first_err.unwrap_or(Error::NoQuorum)));
        }
        (acked, Ok(()))
    }

    /// Replicates a write: the primary applies first, then live backups in
    /// order; ack per policy.
    pub fn write(&mut self, key: &[u8], value: &[u8]) -> Result<BackupReceipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let primary = self.check_policy()?;
        self.ensure_live_caught_up()?;
        let op = self.journal.append_set(key, value);
        let (applied, res) = self.replicate(&op, primary);
        if let Err(err) = res {
            if applied == 0 {
                self.journal.pop_if_last(op.seq);
            }
            return Err(err);
        }
        Ok(BackupReceipt {
            seq: op.seq,
            primary,
        })
    }

    /// Replicates a delete.
    pub fn delete(&mut self, key: &[u8]) -> Result<BackupReceipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let primary = self.check_policy()?;
        self.ensure_live_caught_up()?;
        let op = self.journal.append_del(key);
        let (applied, res) = self.replicate(&op, primary);
        if let Err(err) = res {
            if applied == 0 {
                self.journal.pop_if_last(op.seq);
            }
            return Err(err);
        }
        Ok(BackupReceipt {
            seq: op.seq,
            primary,
        })
    }

    /// Linearizable read from the live primary (stable-primary assumption).
    /// `Ok(None)` means absent; `Ok(Some(empty))` means present empty.
    pub fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let primary = self.live_primary();
        if primary == 0 {
            return Err(Error::NoPrimary);
        }
        let db = self.dbs.get(&primary).ok_or(Error::NoPrimary)?;
        let store = store_of(db);
        read_local(&store, key)
    }

    /// Possibly-stale read from any live node.
    pub fn read_stale(&self, id: NodeId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        if self.down.contains(&id) {
            return Err(Error::UnknownNode);
        }
        let Some(db) = self.dbs.get(&id) else {
            return Err(Error::UnknownNode);
        };
        let store = store_of(db);
        read_local(&store, key)
    }

    /// Crashes a node (disk kept for `rejoin`).
    pub fn kill(&mut self, id: NodeId) -> Result<()> {
        let Some(db) = self.dbs.remove(&id) else {
            return Err(Error::UnknownNode);
        };
        let _ = db.close();
        self.down.insert(id);
        Ok(())
    }

    /// Promotes the live backup with the highest applied seq, fencing the
    /// generation forward first.
    ///
    /// `new_epoch` must strictly exceed the journal's current generation,
    /// else [`Error::EpochRegression`].
    pub fn failover(&mut self, new_epoch: u64) -> Result<NodeId> {
        if new_epoch == 0 || new_epoch <= self.journal.epoch {
            return Err(Error::EpochRegression);
        }
        let candidates: Vec<NodeId> = self.live_backups();
        if candidates.is_empty() {
            return Err(Error::NoCandidate);
        }
        let live = self.live_nodes();
        // Preflight persisted epochs before mutating journal or stores.
        for &id in &live {
            let db = self.dbs.get(&id).ok_or(Error::UnknownNode)?;
            let store = store_of(db);
            let stored = read_epoch(&store)?;
            if stored > self.journal.epoch {
                return Err(Error::EpochRegression);
            }
        }
        // Catch every live node up to the journal tail before choosing a
        // primary, so a lagging live replica cannot be promoted stale and
        // replay never happens after the generation fence advances.
        for &id in &live {
            let db = self.dbs.get(&id).ok_or(Error::NoCandidate)?;
            let store = store_of(db);
            catch_up(&store, &self.journal)?;
        }
        let mut best: NodeId = 0;
        let mut best_applied: Seq = 0;
        for &id in &candidates {
            let applied = self.applied_index_checked(id)?;
            if best == 0 || applied > best_applied {
                best = id;
                best_applied = applied;
            }
        }
        if best == 0 {
            return Err(Error::NoCandidate);
        }
        self.journal.bump_epoch(new_epoch)?;
        let mut first_err: Option<Error> = None;
        for &id in &live {
            let res = match self.dbs.get(&id) {
                Some(db) => {
                    let store = store_of(db);
                    write_epoch(&store, new_epoch)
                }
                None => Err(Error::UnknownNode),
            };
            if let Err(err) = res {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        self.primary = best;
        Ok(best)
    }

    /// Reopens a killed node and replays the missed journal suffix in order.
    ///
    /// A disk claiming a newer generation than the journal fails with
    /// [`Error::EpochRegression`].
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

impl Drop for PBCluster {
    fn drop(&mut self) {
        self.close();
    }
}

/// Opens 3 replicas (ids 1..=3, primary=1) under `base_dir`.
pub fn open_pb_cluster(base_dir: impl AsRef<Path>, policy: AckPolicy) -> Result<PBCluster> {
    PBCluster::open(base_dir, policy)
}
