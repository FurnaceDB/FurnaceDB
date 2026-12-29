//! User-facing primary-backup replication facade over the deterministic Raft
//! cluster: live roles, write routing, tiered reads (linearizable vs stale),
//! replication-lag observability, bounded waits and failover with a hard
//! receipt guarantee.
//!
//! # Ownership
//!
//! [`Replication`] owns the [`Cluster`] by value, which keeps the Raft
//! simulator's `&mut self` methods ergonomic and avoids a mutex on every
//! operation. Access the underlying cluster through [`Replication::cluster`]
//! / [`Replication::cluster_mut`], or recover ownership with
//! [`Replication::into_cluster`]. Methods that advance the simulator
//! (`write`, `delete`, `read`, `wait_synced`, `failover`) take `&mut self`;
//! observation-only queries take `&self`.
//!
//! 对应 Zig: src/replication/replication.zig
//! 对应 Go: replication/replication.go

use std::sync::Arc;

use furnacedb_kv as kv;
use furnacedb_raft as raft;

use crate::error::{Error, Result};
use crate::repl_core::{is_reserved_key, NodeId};

/// A 1-based Raft log position (0 = "no entry").
pub type Index = raft::Index;

/// Alias for the Raft simulator cluster.
pub type Cluster = raft::Cluster;

/// Live primary-backup role of one node. Unknown/down nodes have no role
/// (`Role` queries return `None`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// The node is the single live leader.
    Primary,
    /// The node is up but not the leader.
    Secondary,
}

/// Acknowledges a replicated write: `index` is committed and applied on
/// every reachable node, and `primary` served it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Receipt {
    /// Committed and fully-applied Raft log index of the write.
    pub index: Index,
    /// Primary node that accepted the proposal.
    pub primary: NodeId,
}

/// Extended status surface the facade needs from the Raft cluster to report
/// commit/applied indices and lag. The deterministic [`Cluster`] implements
/// this trait; alternate providers (tests/adapters) may be supplied via
/// [`Replication::with_status_override`].
pub trait ClusterStatus {
    /// Whether `id` is a live node in the cluster.
    fn node_up(&self, id: NodeId) -> bool;
    /// Applied log index of `id` (0 when unknown/down).
    fn node_applied_index(&self, id: NodeId) -> Index;
    /// Highest commit index over live nodes (0 when none).
    fn max_commit_index(&self) -> Index;
    /// Highest applied index over live nodes (0 when none).
    fn max_applied_index(&self) -> Index;
}

impl ClusterStatus for Cluster {
    fn node_up(&self, id: NodeId) -> bool {
        Cluster::node_up(self, id)
    }

    fn node_applied_index(&self, id: NodeId) -> Index {
        Cluster::node_applied_index(self, id)
    }

    fn max_commit_index(&self) -> Index {
        Cluster::max_commit_index(self)
    }

    fn max_applied_index(&self) -> Index {
        Cluster::max_applied_index(self)
    }
}

/// Rounds the write/read helper waits before returning [`Error::Timeout`].
pub const WRITE_WAIT_ROUNDS: usize = 200;

/// Primary-backup facade owning a live Raft cluster.
pub struct Replication {
    cluster: Cluster,
    status_override: Option<Arc<dyn ClusterStatus>>,
    disable_status: bool,
}

impl Replication {
    /// Wraps a live cluster (taking ownership).
    pub fn new(cluster: Cluster) -> Self {
        Replication {
            cluster,
            status_override: None,
            disable_status: false,
        }
    }

    /// Borrow the underlying cluster.
    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    /// Mutably borrow the underlying cluster.
    pub fn cluster_mut(&mut self) -> &mut Cluster {
        &mut self.cluster
    }

    /// Recover ownership of the underlying cluster.
    pub fn into_cluster(self) -> Cluster {
        self.cluster
    }

    /// Supply an alternate status provider (test seam / adapter).
    pub fn with_status_override(mut self, status: Arc<dyn ClusterStatus>) -> Self {
        self.status_override = Some(status);
        self
    }

    /// Simulate a cluster without the [`ClusterStatus`] surface; lag/sync/
    /// failover queries then fail loudly where required.
    pub fn without_status(mut self) -> Self {
        self.disable_status = true;
        self
    }

    /// Set or clear the alternate status provider.
    pub fn set_status_override(&mut self, status: Option<Arc<dyn ClusterStatus>>) {
        self.status_override = status;
    }

    /// Enable or disable the status surface (test seam).
    pub fn set_status_disabled(&mut self, disabled: bool) {
        self.disable_status = disabled;
    }

    pub(crate) fn status(&self) -> Option<&dyn ClusterStatus> {
        if self.disable_status {
            return None;
        }
        if let Some(over) = &self.status_override {
            return Some(over.as_ref());
        }
        Some(&self.cluster)
    }

    /// Whether `id` is a live node in the cluster. Uses the O(1) status
    /// query when available, else falls back to a side-effect-free local
    /// read probe (`ReadLocal` returns ErrUnknownNode for down/unknown ids).
    pub(crate) fn node_exists(&self, id: NodeId) -> bool {
        if let Some(status) = self.status() {
            return status.node_up(id);
        }
        if id == 0 {
            return false;
        }
        let probe = raft::encode_get(&[]);
        self.cluster.read_local(id, &probe).is_ok()
    }

    /// Live primary id, or 0 when there is no single leader (election, tie,
    /// or majority loss). Callers must treat 0 as a normal state, not an
    /// error.
    pub fn primary(&self) -> NodeId {
        self.cluster.leader().unwrap_or(0)
    }

    /// Live role of `id`: [`Role::Primary`] iff it is the single leader,
    /// [`Role::Secondary`] iff it is up but not leader, and `None` iff
    /// unknown/down. Roles are never cached.
    pub fn role(&self, id: NodeId) -> Option<Role> {
        if !self.node_exists(id) {
            return None;
        }
        match self.cluster.leader() {
            Some(leader) if leader == id => Some(Role::Primary),
            _ => Some(Role::Secondary),
        }
    }

    /// Proposes a replicated write on the primary, waits for commit, then
    /// waits until every reachable node applied it, and returns the receipt.
    ///
    /// Failure contract:
    /// - [`Error::NoLeader`]: no single primary right now; nothing was
    ///   proposed.
    /// - [`Error::Timeout`]: commit/apply did not finish in
    ///   [`WRITE_WAIT_ROUNDS`] rounds; the entry may still commit later, so
    ///   retrying the same write is safe, but a receipt is only returned for
    ///   fully-synced writes.
    /// - Reserved control keys fail with [`Error::ReservedKey`] before any
    ///   proposal.
    pub fn write(&mut self, key: &[u8], value: &[u8]) -> Result<Receipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let op = raft::encode_set(key, value);
        let proposal = self.cluster.propose(&op).map_err(map_cluster_err)?;
        self.cluster
            .wait_committed(proposal.index, WRITE_WAIT_ROUNDS)
            .map_err(map_cluster_err)?;
        self.cluster
            .wait_applied(proposal.index, WRITE_WAIT_ROUNDS)
            .map_err(map_cluster_err)?;
        Ok(Receipt {
            index: proposal.index,
            primary: proposal.leader,
        })
    }

    /// Proposes a replicated delete (tombstone replicated like any write).
    pub fn delete(&mut self, key: &[u8]) -> Result<Receipt> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let op = raft::encode_del(key);
        let proposal = self.cluster.propose(&op).map_err(map_cluster_err)?;
        self.cluster
            .wait_committed(proposal.index, WRITE_WAIT_ROUNDS)
            .map_err(map_cluster_err)?;
        self.cluster
            .wait_applied(proposal.index, WRITE_WAIT_ROUNDS)
            .map_err(map_cluster_err)?;
        Ok(Receipt {
            index: proposal.index,
            primary: proposal.leader,
        })
    }

    /// Linearizable read routed to the primary via ReadIndex (sees every
    /// committed write). Fails with [`Error::NoLeader`] when there is no
    /// single primary. `Ok(None)` means absent.
    pub fn read(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        let query = raft::encode_get(key);
        let raw = self
            .cluster
            .read_on_leader(&query, WRITE_WAIT_ROUNDS)
            .map_err(map_cluster_err)?;
        decode_read(&raw)
    }

    /// Possibly-stale read from one node (any role): cheap and quorum-free,
    /// but may lag the primary by `lag(id)`. Fails with
    /// [`Error::UnknownNode`] when `id` is down or never existed.
    pub fn read_stale(&self, id: NodeId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if is_reserved_key(key) {
            return Err(Error::ReservedKey);
        }
        if !self.node_exists(id) {
            return Err(Error::UnknownNode);
        }
        let query = raft::encode_get(key);
        let raw = self
            .cluster
            .read_local(id, &query)
            .map_err(map_cluster_err)?;
        decode_read(&raw)
    }

    /// Highest commit index over live nodes (0 when none). Returns 0 when
    /// the cluster does not expose [`ClusterStatus`].
    pub fn commit_index(&self) -> Index {
        self.status().map(|s| s.max_commit_index()).unwrap_or(0)
    }

    /// Applied index of one node (0 when unknown/down or when the cluster
    /// does not expose [`ClusterStatus`]).
    pub fn applied_index(&self, id: NodeId) -> Index {
        self.status().map(|s| s.node_applied_index(id)).unwrap_or(0)
    }

    /// Replication lag of `id` in log entries: `max_commit_index -
    /// applied_index`, saturating (never underflows).
    ///
    /// `None` when the node is unknown/down (a dead node is gone, not
    /// lagging) and also when the cluster lacks [`ClusterStatus`].
    pub fn lag(&self, id: NodeId) -> Option<u64> {
        if !self.node_exists(id) {
            return None;
        }
        let status = self.status()?;
        let commit = status.max_commit_index();
        let applied = status.node_applied_index(id);
        Some(commit.saturating_sub(applied))
    }

    /// Ticks until `id` has applied `index` (bounded by `max_rounds`). Fails
    /// with [`Error::UnknownNode`] when down, [`Error::StatusUnavailable`]
    /// without a status surface, and [`Error::Timeout`] when it cannot catch
    /// up in time.
    pub fn wait_synced(&mut self, id: NodeId, index: Index, max_rounds: usize) -> Result<()> {
        if !self.node_exists(id) {
            return Err(Error::UnknownNode);
        }
        if self.status().is_none() {
            return Err(Error::StatusUnavailable);
        }
        let is_synced = |status: Option<&dyn ClusterStatus>| {
            status.is_some_and(|s| s.node_applied_index(id) >= index)
        };
        if is_synced(self.status()) {
            return Ok(());
        }
        for _ in 0..max_rounds {
            self.cluster.tick().map_err(map_cluster_err)?;
            if is_synced(self.status()) {
                return Ok(());
            }
        }
        Err(Error::Timeout)
    }

    /// Crashes the current primary and waits until a new single primary
    /// emerges and the cluster settles, returning the new primary.
    ///
    /// Every write acked with a [`Receipt`] before failover stays readable
    /// afterwards (Raft commit rule). Uncommitted proposals without a
    /// receipt may be lost. The killed ex-primary keeps its disk state and
    /// can restart later as a secondary.
    ///
    /// The status precheck runs **before** killing anyone: without a status
    /// surface the settle wait cannot run, so failover fails with
    /// [`Error::StatusUnavailable`] leaving the cluster untouched.
    pub fn failover(&mut self, max_rounds: usize) -> Result<NodeId> {
        let old = self.cluster.leader().ok_or(Error::NoLeader)?;
        if self.status().is_none() {
            return Err(Error::StatusUnavailable);
        }
        self.cluster.kill(old).map_err(map_cluster_err)?;
        let new_id = self
            .cluster
            .run_until_leader(max_rounds)
            .map_err(map_cluster_err)?;
        if new_id == old {
            // Impossible with a functioning cluster (the old leader was
            // killed); return a loud error instead of panicking.
            return Err(Error::Corruption);
        }
        let rounds = max_rounds.min(10);
        self.cluster.tick_n(rounds).map_err(map_cluster_err)?;
        let max_applied = self
            .status()
            .ok_or(Error::StatusUnavailable)?
            .max_applied_index();
        self.cluster
            .wait_applied(max_applied, max_rounds)
            .map_err(map_cluster_err)?;
        Ok(new_id)
    }
}

/// Decodes a state-machine read result: `0` = absent,
/// `1 ++ uvarint(len) ++ value` = present. Malformed buffers fail with
/// [`Error::Corruption`].
pub(crate) fn decode_read(raw: &[u8]) -> Result<Option<Vec<u8>>> {
    if raw.is_empty() {
        return Err(Error::Corruption);
    }
    if raw[0] == 0 {
        return Ok(None);
    }
    if raw[0] != 1 {
        return Err(Error::Corruption);
    }
    let (value_len, prefix_len) = kv::decode_uvarint(&raw[1..]).map_err(|_| Error::Corruption)?;
    let value = kv::checked_slice(raw, 1 + prefix_len, value_len).map_err(|_| Error::Corruption)?;
    if 1 + prefix_len + value.len() != raw.len() {
        return Err(Error::Corruption);
    }
    Ok(Some(value.to_vec()))
}

/// Maps Raft cluster sentinels onto the facade's error vocabulary; other
/// raft failures are preserved as [`Error::Raft`].
pub(crate) fn map_cluster_err(err: raft::Error) -> Error {
    match err {
        raft::Error::NoLeader => Error::NoLeader,
        raft::Error::Timeout => Error::Timeout,
        raft::Error::UnknownNode => Error::UnknownNode,
        raft::Error::AlreadyUp => Error::AlreadyUp,
        other => Error::Raft(other),
    }
}

/// Wraps a live cluster (taking ownership); alias for [`Replication::new`].
pub fn init_replication(cluster: Cluster) -> Replication {
    Replication::new(cluster)
}
