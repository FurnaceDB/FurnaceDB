//! Deterministic tick-driven in-process Raft cluster simulator.
//!
//! 对应 Zig: `src/raft/raft_cluster.zig`；对应 Go: `raft/raft_cluster.go`。
//!
//! Owns N Raft nodes, each backed by a real on-disk KV database
//! ([`furnacedb_kv::DB::open`] + [`furnacedb_kv::DbStore`]) and a
//! [`FurnaceStateMachine`]. Time advances only through explicit [`Cluster::tick`]
//! rounds (inbox drain, timers, delivery); links can drop or isolate nodes,
//! and nodes can be killed and restarted from their persisted state. No
//! threads, sockets or wall clock: scenarios are fully deterministic.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use furnacedb_kv::{DbStore, KvStore, Options, DB};

use crate::message::{ClientResponse, Envelope, ResponseKind};
use crate::node::{Config, Node, RaftMetrics};
use crate::persist::save_voters;
use crate::store::{FurnaceStateMachine, StateMachine};
use crate::types::{ConfOp, Error, Index, NodeId, RequestId, Result, Voter};

/// Local in-process client pseudo-ID used as `reply_to`.
const LOCAL_CLIENT: NodeId = 0;

/// Result of proposing a write on the current leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposal {
    /// Node that accepted the proposal.
    pub leader: NodeId,
    /// Appended log index.
    pub index: Index,
    /// Harness-assigned client request id.
    pub id: RequestId,
}

/// Result of a membership proposal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfResult {
    /// Node that accepted the proposal.
    pub leader: NodeId,
    /// Appended log index of the conf entry.
    pub index: Index,
}

/// Deterministic in-process Raft simulator.
pub struct Cluster {
    base_dir: PathBuf,
    seed: u64,
    config: Config,
    size: usize,
    nodes: HashMap<NodeId, Node>,
    stores: HashMap<NodeId, Arc<FurnaceStateMachine>>,
    dbs: HashMap<NodeId, DB>,
    dirs: HashMap<NodeId, PathBuf>,
    down: HashSet<NodeId>,
    isolated: HashSet<NodeId>,
    next_req_id: u64,
    now_ms: i64,
}

impl Cluster {
    /// Creates `n` nodes (ids `1..=n`) with identical `config` under
    /// `base_dir` and returns the ready simulator.
    ///
    /// Returns [`Error::InvalidClusterSize`] when `n == 0`.
    pub fn open(base_dir: impl AsRef<Path>, n: usize, config: Config, seed: u64) -> Result<Self> {
        if n < 1 {
            return Err(Error::InvalidClusterSize);
        }
        let base_dir = base_dir.as_ref().to_path_buf();
        fs::create_dir_all(&base_dir).map_err(io_err)?;
        let mut c = Self {
            base_dir,
            seed,
            config,
            size: n,
            nodes: HashMap::new(),
            stores: HashMap::new(),
            dbs: HashMap::new(),
            dirs: HashMap::new(),
            down: HashSet::new(),
            isolated: HashSet::new(),
            next_req_id: 1,
            now_ms: 0,
        };
        for id in 1..=n as NodeId {
            if let Err(e) = c.add_node(id) {
                c.close();
                return Err(e);
            }
        }
        Ok(c)
    }

    fn node_dir(&self, id: NodeId) -> PathBuf {
        self.base_dir.join(format!("n{id}"))
    }

    /// All static peer ids (`1..=size`) except `id`.
    fn peer_list(&self, id: NodeId) -> Vec<NodeId> {
        let mut out = Vec::with_capacity(self.size.saturating_sub(1));
        for pid in 1..=self.size as NodeId {
            if pid != id {
                out.push(pid);
            }
        }
        out
    }

    fn add_node(&mut self, id: NodeId) -> Result<()> {
        let dirname = self.node_dir(id);
        fs::create_dir_all(&dirname).map_err(io_err)?;
        let db = DB::open(&dirname, Options::for_tests()).map_err(Error::Kv)?;
        let store: Arc<dyn KvStore> = Arc::new(DbStore::from_db(&db));
        let fsm = match FurnaceStateMachine::new(store.clone()) {
            Ok(f) => Arc::new(f),
            Err(e) => {
                let _ = db.close();
                return Err(e);
            }
        };
        let peers = self.peer_list(id);
        let sm: Arc<dyn StateMachine> = fsm.clone();
        let nd = match Node::open(
            id,
            &peers,
            self.config.clone(),
            sm,
            store,
            self.seed.wrapping_add(id),
            self.now_ms,
        ) {
            Ok(n) => n,
            Err(e) => {
                let _ = db.close();
                let _ = fsm;
                return Err(e);
            }
        };
        self.dirs.insert(id, dirname);
        self.dbs.insert(id, db);
        self.stores.insert(id, fsm);
        self.nodes.insert(id, nd);
        Ok(())
    }

    /// Closes all live node/state-machine/DB handles. Each node's on-disk
    /// state under `base_dir` is kept and reloaded by a later [`Cluster::open`].
    pub fn close(&mut self) {
        for nd in self.nodes.values_mut() {
            nd.close();
        }
        self.stores.clear();
        for (_, db) in self.dbs.drain() {
            let _ = db.close();
        }
        self.nodes.clear();
        self.stores.clear();
        self.dirs.clear();
        self.down.clear();
        self.isolated.clear();
    }

    fn is_up(&self, id: NodeId) -> bool {
        self.nodes.contains_key(&id) && !self.down.contains(&id)
    }

    /// Advances the logical clock by one `config.tick_ms`, ticks every live
    /// node at the new time, then delivers all outboxes subject to
    /// down/isolation drops.
    pub fn tick(&mut self) -> Result<()> {
        self.now_ms += self.config.tick_ms as i64;
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                continue;
            }
            let Some(nd) = self.nodes.get_mut(&id) else {
                continue;
            };
            nd.tick(self.now_ms)?;
        }
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                if let Some(nd) = self.nodes.get_mut(&id) {
                    let _ = nd.take_outbox();
                }
                continue;
            }
            let out = match self.nodes.get_mut(&id) {
                Some(nd) => nd.take_outbox(),
                None => continue,
            };
            for env in out {
                self.deliver(&env);
            }
        }
        Ok(())
    }

    /// Runs `n` deterministic tick rounds, stopping on the first error.
    pub fn tick_n(&mut self, n: usize) -> Result<()> {
        for _ in 0..n {
            self.tick()?;
        }
        Ok(())
    }

    fn deliver(&mut self, env: &Envelope) {
        if !self.is_up(env.from) || !self.is_up(env.to) {
            return;
        }
        if self.isolated.contains(&env.from) || self.isolated.contains(&env.to) {
            return;
        }
        if let Some(target) = self.nodes.get_mut(&env.to) {
            target.receive(env.clone());
        }
    }

    /// Returns the live leader id when exactly one node considers itself
    /// leader (split brain returns `None`).
    pub fn leader(&self) -> Option<NodeId> {
        let mut found = None;
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                continue;
            }
            if self.nodes.get(&id).map(|n| n.is_leader()).unwrap_or(false) {
                if found.is_some() {
                    return None;
                }
                found = Some(id);
            }
        }
        found
    }

    /// Sums the Raft counters over all live nodes.
    pub fn raft_metrics(&self) -> RaftMetrics {
        let mut acc = RaftMetrics::default();
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                continue;
            }
            if let Some(nd) = self.nodes.get(&id) {
                add_metrics(&mut acc, &nd.metrics);
            }
        }
        acc
    }

    /// Ticks until a single leader emerges (bounded by `max_rounds`).
    pub fn run_until_leader(&mut self, max_rounds: usize) -> Result<NodeId> {
        for _ in 0..max_rounds {
            if let Some(id) = self.leader() {
                return Ok(id);
            }
            self.tick()?;
        }
        Err(Error::NoLeader)
    }

    /// Proposes a write command on the current leader.
    pub fn propose(&mut self, command: &[u8]) -> Result<Proposal> {
        let lid = self.leader().ok_or(Error::NoLeader)?;
        let id = self.next_req_id;
        self.next_req_id += 1;
        let nd = self.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
        let idx = match nd.propose(command, LOCAL_CLIENT, id) {
            Ok(idx) => idx,
            Err(Error::NotLeader) => return Err(Error::NoLeader),
            Err(e) => return Err(e),
        };
        Ok(Proposal {
            leader: lid,
            index: idx,
            id,
        })
    }

    /// Proposes a single-step voter add on the current leader.
    pub fn propose_conf_add(&mut self, node: NodeId, addr: &[u8]) -> Result<ConfResult> {
        self.propose_conf(ConfOp::Add, node, addr)
    }

    /// Proposes a single-step voter remove on the current leader.
    pub fn propose_conf_remove(&mut self, node: NodeId) -> Result<ConfResult> {
        self.propose_conf(ConfOp::Remove, node, &[])
    }

    fn propose_conf(&mut self, op: ConfOp, node: NodeId, addr: &[u8]) -> Result<ConfResult> {
        let lid = self.leader().ok_or(Error::NoLeader)?;
        let id = self.next_req_id;
        self.next_req_id += 1;
        let nd = self.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
        let idx = match nd.propose_conf_change(op, node, addr, LOCAL_CLIENT, id) {
            Ok(idx) => idx,
            Err(Error::NotLeader) => return Err(Error::NoLeader),
            Err(e) => return Err(e),
        };
        Ok(ConfResult {
            leader: lid,
            index: idx,
        })
    }

    /// Adds a node to the simulator as a NON-voter seeded with
    /// `initial_voters` (the live membership), persisting them before the node
    /// opens so it follows passively until a committed conf change admits it.
    pub fn join_node(&mut self, id: NodeId, initial_voters: &[Voter]) -> Result<()> {
        let dirname = self.node_dir(id);
        if self.nodes.contains_key(&id) || self.dirs.contains_key(&id) || dirname.exists() {
            return Err(Error::AlreadyUp);
        }
        self.down.remove(&id);
        fs::create_dir_all(&dirname).map_err(io_err)?;
        let existed = self.dirs.contains_key(&id);
        self.dirs.insert(id, dirname.clone());
        let cleanup = |c: &mut Self| {
            if !existed {
                c.dirs.remove(&id);
                let _ = fs::remove_dir_all(&dirname);
            }
        };
        // Seed the voter table on disk first: Node::open prefers persisted
        // voters over static args, so the joining node opens without a
        // self-vote.
        if let Err(e) = self.seed_voters(&dirname, initial_voters) {
            cleanup(self);
            return Err(e);
        }
        match self.open_live_node(id, &dirname) {
            Ok(()) => Ok(()),
            Err(e) => {
                cleanup(self);
                Err(e)
            }
        }
    }

    fn seed_voters(&self, dirname: &Path, initial_voters: &[Voter]) -> Result<()> {
        let db = DB::open(dirname, Options::for_tests()).map_err(Error::Kv)?;
        let store = DbStore::from_db(&db);
        let res = save_voters(&store, 0, initial_voters);
        drop(store);
        let close_res = db.close();
        res?;
        close_res.map_err(Error::Kv)
    }

    fn open_live_node(&mut self, id: NodeId, dirname: &Path) -> Result<()> {
        let db = DB::open(dirname, Options::for_tests()).map_err(Error::Kv)?;
        let store: Arc<dyn KvStore> = Arc::new(DbStore::from_db(&db));
        let fsm = match FurnaceStateMachine::new(store.clone()) {
            Ok(f) => Arc::new(f),
            Err(e) => {
                let _ = db.close();
                return Err(e);
            }
        };
        let peers = self.peer_list(id);
        let sm: Arc<dyn StateMachine> = fsm.clone();
        let nd = match Node::open(
            id,
            &peers,
            self.config.clone(),
            sm,
            store,
            self.seed.wrapping_add(id),
            self.now_ms,
        ) {
            Ok(n) => n,
            Err(e) => {
                let _ = db.close();
                return Err(e);
            }
        };
        self.dbs.insert(id, db);
        self.stores.insert(id, fsm);
        self.nodes.insert(id, nd);
        Ok(())
    }

    /// Returns a sorted copy of the current leader's voter list.
    pub fn current_voters(&self) -> Result<Vec<Voter>> {
        let lid = self.leader().ok_or(Error::NoLeader)?;
        Ok(self.nodes.get(&lid).map(|n| n.voters()).unwrap_or_default())
    }

    /// Ticks until some live node has committed `index` (bounded).
    pub fn wait_committed(&mut self, index: Index, max_rounds: usize) -> Result<()> {
        for _ in 0..max_rounds {
            for id in self.sorted_node_ids() {
                if !self.is_up(id) {
                    continue;
                }
                if self
                    .nodes
                    .get(&id)
                    .map(|n| n.log.commit_index >= index)
                    .unwrap_or(false)
                {
                    return Ok(());
                }
            }
            self.tick()?;
        }
        Err(Error::Timeout)
    }

    /// Ticks until every voter of the leader's current config (at least a
    /// quorum, among live non-isolated nodes) has applied `index`.
    pub fn wait_applied(&mut self, index: Index, max_rounds: usize) -> Result<()> {
        for _ in 0..max_rounds {
            let mut ready = false;
            if let Some(lid) = self.leader() {
                if let Some(ldr) = self.nodes.get(&lid) {
                    let quorum = ldr.cluster_size() / 2 + 1;
                    let mut checked = 0usize;
                    let mut done = true;
                    for id in self.sorted_node_ids() {
                        if !self.is_up(id) || self.isolated.contains(&id) {
                            continue;
                        }
                        if !ldr.voter_addrs.contains_key(&id) {
                            continue;
                        }
                        checked += 1;
                        if self
                            .nodes
                            .get(&id)
                            .map(|n| n.applied_index < index)
                            .unwrap_or(true)
                        {
                            done = false;
                        }
                    }
                    ready = checked >= quorum && done;
                }
            }
            if ready {
                return Ok(());
            }
            self.tick()?;
        }
        Err(Error::Timeout)
    }

    /// Performs a full linearizable read from the current leader (ReadIndex
    /// flow), bounded by `max_rounds`.
    pub fn read_on_leader(&mut self, command: &[u8], max_rounds: usize) -> Result<Vec<u8>> {
        let lid = self.leader().ok_or(Error::NoLeader)?;
        let id = self.next_req_id;
        self.next_req_id += 1;
        {
            let nd = self.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
            match nd.client_read(command, LOCAL_CLIENT, id) {
                Ok(()) => {}
                Err(Error::NotLeader) => return Err(Error::NoLeader),
                Err(e) => return Err(e),
            }
        }
        enum Outcome {
            Pending,
            Ok,
            Aborted,
            Unexpected,
        }
        for _ in 0..max_rounds {
            self.tick()?;
            let mut outcome = Outcome::Pending;
            let mut out = Vec::new();
            for nid in self.sorted_node_ids() {
                if !self.is_up(nid) || !matches!(outcome, Outcome::Pending) {
                    continue;
                }
                let resp = match self.nodes.get_mut(&nid) {
                    Some(nd) => nd.take_response_for(id),
                    None => continue,
                };
                if let Some(r) = resp {
                    if r.response.kind == ResponseKind::Read {
                        out = r.response.data.clone();
                        outcome = Outcome::Ok;
                    } else if r.response.kind == ResponseKind::Err {
                        outcome = Outcome::Aborted;
                    } else {
                        outcome = Outcome::Unexpected;
                    }
                }
            }
            match outcome {
                Outcome::Pending => {}
                Outcome::Ok => return Ok(out),
                Outcome::Aborted => return Err(Error::Aborted),
                Outcome::Unexpected => return Err(Error::UnexpectedResponse),
            }
        }
        Err(Error::Timeout)
    }

    /// Crashes a node: closes its live handles while keeping its on-disk
    /// directory for restart.
    pub fn kill(&mut self, id: NodeId) -> Result<()> {
        let mut nd = match self.nodes.remove(&id) {
            Some(n) => n,
            None => return Err(Error::UnknownNode),
        };
        nd.close();
        self.stores.remove(&id);
        if let Some(db) = self.dbs.remove(&id) {
            let _ = db.close();
        }
        self.down.insert(id);
        Ok(())
    }

    /// Restarts a killed node from its persisted on-disk state.
    pub fn restart(&mut self, id: NodeId) -> Result<()> {
        if self.nodes.contains_key(&id) {
            return Err(Error::AlreadyUp);
        }
        self.down.remove(&id);
        let dirname = match self.dirs.get(&id) {
            Some(d) => d.clone(),
            None => return Err(Error::UnknownNode),
        };
        self.open_live_node(id, &dirname)
    }

    /// Symmetrically partitions one node away (drops both directions).
    pub fn isolate(&mut self, id: NodeId) {
        self.isolated.insert(id);
    }

    /// Removes an isolation partition.
    pub fn heal(&mut self, id: NodeId) {
        self.isolated.remove(&id);
    }

    /// Drains one live node's completed client responses.
    pub fn take_responses(&mut self, id: NodeId) -> Vec<ClientResponse> {
        if !self.is_up(id) {
            return Vec::new();
        }
        self.nodes
            .get_mut(&id)
            .map(|n| n.take_responses())
            .unwrap_or_default()
    }

    /// Performs a direct (possibly stale) read from one node's state machine.
    pub fn read_local(&self, id: NodeId, command: &[u8]) -> Result<Vec<u8>> {
        if !self.is_up(id) {
            return Err(Error::UnknownNode);
        }
        let fsm = self.stores.get(&id).ok_or(Error::UnknownNode)?;
        fsm.read(command)
    }

    /// Reports whether `id` is a known, live (not killed) node in the cluster.
    pub fn node_up(&self, id: NodeId) -> bool {
        self.is_up(id)
    }

    /// Returns the applied log index of a live node, or 0 for an unknown or
    /// down node.
    pub fn node_applied_index(&self, id: NodeId) -> Index {
        if !self.is_up(id) {
            return 0;
        }
        self.nodes.get(&id).map(|n| n.applied_index).unwrap_or(0)
    }

    /// Returns the highest `Log.CommitIndex` over all live nodes, or 0 when
    /// none exist.
    pub fn max_commit_index(&self) -> Index {
        let mut max = 0;
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                continue;
            }
            if let Some(nd) = self.nodes.get(&id) {
                if nd.log.commit_index > max {
                    max = nd.log.commit_index;
                }
            }
        }
        max
    }

    /// Returns the highest `AppliedIndex` over all live nodes, or 0 when none
    /// exist.
    pub fn max_applied_index(&self) -> Index {
        let mut max = 0;
        for id in self.sorted_node_ids() {
            if !self.is_up(id) {
                continue;
            }
            if let Some(nd) = self.nodes.get(&id) {
                if nd.applied_index > max {
                    max = nd.applied_index;
                }
            }
        }
        max
    }

    fn sorted_node_ids(&self) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        ids.sort_unstable();
        ids
    }
}

/// Opens a deterministic cluster (free-function spelling matching Go's
/// `OpenCluster`).
pub fn open_cluster(
    base_dir: impl AsRef<Path>,
    n: usize,
    config: Config,
    seed: u64,
) -> Result<Cluster> {
    Cluster::open(base_dir, n, config, seed)
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.close();
    }
}

fn io_err(e: std::io::Error) -> Error {
    Error::Io {
        kind: e.kind(),
        message: e.to_string(),
    }
}

fn add_metrics(acc: &mut RaftMetrics, m: &RaftMetrics) {
    acc.elections_started += m.elections_started;
    acc.elections_won += m.elections_won;
    acc.heartbeats_sent += m.heartbeats_sent;
    acc.appends_sent += m.appends_sent;
    acc.snapshots_sent += m.snapshots_sent;
    acc.snapshots_installed += m.snapshots_installed;
    acc.entries_applied += m.entries_applied;
    acc.reads_served += m.reads_served;
    acc.client_aborts += m.client_aborts;
    acc.requests_deduped += m.requests_deduped;
}

#[cfg(test)]
mod tests;
