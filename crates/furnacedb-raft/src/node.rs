//! Single-threaded, transport-agnostic Raft node state machine.
//!
//! 对应 Zig: src/raft/raft_node.zig
//! 对应 Go: raft/raft_node.go

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use furnacedb_kv::KvStore;

use crate::log::RaftLog;
use crate::message::{
    AppendMessage, AppendResponseMessage, CampaignMessage, CampaignResponseMessage, ClientError,
    ClientRequestMessage, ClientResponse, ClientResponseMessage, Envelope, HeartbeatMessage,
    HeartbeatResponseMessage, Message, ReadMessage, ReadResponseMessage, Request, RequestKind,
    Response, ResponseKind, SnapshotMessage, SnapshotResponseMessage, Status,
};
use crate::persist::{
    delete_log_range, load_commit, load_hard_state, load_log_entries, load_snapshot, load_voters,
    replace_log_suffix, save_commit, save_hard_state, save_snapshot, save_snapshot_state,
    save_voters, write_log_entry, Snapshot,
};
use crate::store::StateMachine;
use crate::types::{
    ConfChange, ConfOp, Error, Index, NodeId, ReadSequence, RequestId, Result, Term, Voter,
    LOCAL_CLIENT, MAX_CONF_ADDR, RESERVED_CMD_BYTE,
};

mod client;
mod driver;
mod election;
mod follower;
mod leader;
mod membership;
mod replication;
mod snapshot;

#[cfg(test)]
mod tests;

/// Timing and size knobs for a [`Node`].
///
/// All timeouts are wall-clock milliseconds (not ticks): the node compares
/// them against the `now_ms` passed to [`Node::tick`]. The simulator passes a
/// logical clock (deterministic); the TCP driver passes wall time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Shortest election timeout in ms.
    pub election_timeout_min_ms: u32,
    /// Exclusive upper bound on the election timeout in ms.
    pub election_timeout_max_ms: u32,
    /// Leader heartbeat interval in ms.
    pub heartbeat_interval_ms: u32,
    /// Logical step per simulator tick and max production pump interval.
    pub tick_ms: u32,
    /// Maximum entries per Append message.
    pub max_append_entries: usize,
    /// Auto-snapshot trigger once entries beyond the snapshot reach this
    /// (0 disables).
    pub snapshot_threshold: usize,
    /// Resend cadence for an unacknowledged snapshot (must be positive).
    pub snapshot_retry_ms: u32,
    /// Client-request dedup cache capacity (FIFO; must be positive).
    pub dedup_capacity: usize,
    /// How long a TCP client handler waits for a response (must be positive).
    pub client_timeout_ms: u32,
    /// Largest single client command admitted.
    pub max_command_bytes: usize,
    /// Byte budget per Append message on top of the count cap (must be >=
    /// `max_command_bytes`).
    pub max_append_bytes: usize,
    /// Per-peer send-queue depth in envelopes.
    pub send_queue_items: usize,
    /// Per-peer send-queue byte cap.
    pub send_queue_bytes: usize,
    /// Maximum simultaneous accepted TCP connections (peer + client).
    pub max_connections: usize,
    /// Maximum envelopes buffered in the inbound network inbox.
    pub max_inbox_messages: usize,
    /// Maximum reassembled chunked-transfer envelope size in bytes.
    pub max_reassembly_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 30,
            tick_ms: 10,
            max_append_entries: 100,
            snapshot_threshold: 1024,
            snapshot_retry_ms: 30000,
            dedup_capacity: 4096,
            client_timeout_ms: 10000,
            max_command_bytes: 8 << 20,
            max_append_bytes: 32 << 20,
            send_queue_items: 1024,
            send_queue_bytes: 64 << 20,
            max_connections: 256,
            max_inbox_messages: 4096,
            max_reassembly_bytes: 256 << 20,
        }
    }
}

impl Config {
    /// Validate operator-facing timing and size knobs strictly.
    pub fn validate(&self) -> Result<()> {
        if self.election_timeout_min_ms == 0
            || self.election_timeout_max_ms <= self.election_timeout_min_ms
        {
            return Err(Error::InvalidConfig);
        }
        if self.heartbeat_interval_ms == 0 || self.tick_ms == 0 || self.max_append_entries == 0 {
            return Err(Error::InvalidConfig);
        }
        if (self.election_timeout_min_ms as u64)
            < 3u64.saturating_mul(self.heartbeat_interval_ms as u64)
        {
            return Err(Error::InvalidConfig);
        }
        if self.max_append_bytes < self.max_command_bytes {
            return Err(Error::InvalidConfig);
        }
        if self.snapshot_retry_ms == 0 || self.dedup_capacity == 0 || self.client_timeout_ms == 0 {
            return Err(Error::InvalidConfig);
        }
        if self.send_queue_items == 0
            || self.send_queue_bytes == 0
            || self.max_connections == 0
            || self.max_inbox_messages == 0
            || self.max_reassembly_bytes == 0
        {
            return Err(Error::InvalidConfig);
        }
        Ok(())
    }

    /// Loopback-fast test configuration matching Go's `TestConfig`.
    pub fn for_tests() -> Self {
        Config {
            election_timeout_min_ms: 40,
            election_timeout_max_ms: 80,
            heartbeat_interval_ms: 10,
            max_append_entries: 100,
            snapshot_threshold: 0,
            snapshot_retry_ms: 200,
            ..Config::default()
        }
    }

    /// Alias for [`Config::for_tests`].
    pub fn test_config() -> Self {
        Self::for_tests()
    }
}

/// Alias for [`Config`].
pub type NodeConfig = Config;

/// Production/WAN-sane default configuration.
pub fn default_config() -> Config {
    Config::default()
}

/// Loopback-fast test configuration (alias for `Config::for_tests`).
pub fn test_config() -> Config {
    Config::for_tests()
}

/// Current role of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RoleTag {
    /// Follower role.
    #[default]
    Follower,
    /// Candidate role.
    Candidate,
    /// Leader role.
    Leader,
}

/// Cumulative per-node Raft counters (best-effort observability). Survives
/// role changes and resets on restart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RaftMetrics {
    /// Elections started.
    pub elections_started: u64,
    /// Elections won.
    pub elections_won: u64,
    /// Heartbeat envelopes sent (per peer).
    pub heartbeats_sent: u64,
    /// Append envelopes sent.
    pub appends_sent: u64,
    /// Snapshot envelopes sent.
    pub snapshots_sent: u64,
    /// Snapshots installed.
    pub snapshots_installed: u64,
    /// Entries advanced through apply.
    pub entries_applied: u64,
    /// Reads answered via ReadIndex.
    pub reads_served: u64,
    /// Client-visible aborts emitted by pending work.
    pub client_aborts: u64,
    /// Duplicate requests observed by the dedup layer.
    pub requests_deduped: u64,
}

impl RaftMetrics {
    /// Accumulate `self`'s counters into `acc`.
    pub fn add_into(&self, acc: &mut RaftMetrics) {
        acc.elections_started += self.elections_started;
        acc.elections_won += self.elections_won;
        acc.heartbeats_sent += self.heartbeats_sent;
        acc.appends_sent += self.appends_sent;
        acc.snapshots_sent += self.snapshots_sent;
        acc.snapshots_installed += self.snapshots_installed;
        acc.entries_applied += self.entries_applied;
        acc.reads_served += self.reads_served;
        acc.client_aborts += self.client_aborts;
        acc.requests_deduped += self.requests_deduped;
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ForwardedRequest {
    pub(super) sent_ms: i64,
    pub(super) reply_to: NodeId,
}

#[derive(Debug)]
struct FollowerState {
    /// Known leader ID (0 = unknown).
    leader: NodeId,
    election_deadline_ms: i64,
    forwarded: HashMap<RequestId, ForwardedRequest>,
}

impl FollowerState {
    fn new() -> Self {
        FollowerState {
            leader: 0,
            election_deadline_ms: 0,
            forwarded: HashMap::new(),
        }
    }
}

#[derive(Debug)]
struct CandidateState {
    votes: HashSet<NodeId>,
    election_deadline_ms: i64,
}

#[derive(Debug, Clone, Copy, Default)]
struct PeerProgress {
    match_index: Index,
    next_index: Index,
    read_ack: ReadSequence,
}

#[derive(Debug, Clone, Copy)]
struct PendingWrite {
    reply_to: NodeId,
    id: RequestId,
}

#[derive(Debug, Clone)]
struct PendingRead {
    seq: ReadSequence,
    reply_to: NodeId,
    id: RequestId,
    command: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
struct SnapshotInflight {
    last_index: Index,
    sent_ms: i64,
}

#[derive(Debug)]
struct LeaderState {
    progress: HashMap<NodeId, PeerProgress>,
    pending_writes: HashMap<Index, PendingWrite>,
    pending_reads: Vec<PendingRead>,
    snapshot_inflight: HashMap<NodeId, SnapshotInflight>,
    read_seq: ReadSequence,
    last_heartbeat_ms: i64,
}

#[derive(Debug)]
enum RoleState {
    Follower(FollowerState),
    Candidate(CandidateState),
    Leader(LeaderState),
}

impl RoleState {
    fn tag(&self) -> RoleTag {
        match self {
            RoleState::Follower(_) => RoleTag::Follower,
            RoleState::Candidate(_) => RoleTag::Candidate,
            RoleState::Leader(_) => RoleTag::Leader,
        }
    }
}

#[derive(Debug)]
struct DedupSlot {
    done: bool,
    response: Response,
}

#[derive(Debug)]
struct DedupCache {
    map: HashMap<RequestId, DedupSlot>,
    order: Vec<RequestId>,
    capacity: usize,
}

impl DedupCache {
    fn new(capacity: usize) -> Self {
        DedupCache {
            map: HashMap::new(),
            order: Vec::new(),
            capacity,
        }
    }
}

#[derive(Debug)]
enum DedupOutcome {
    Fresh,
    InFlight,
    Done(Response),
}

enum AbortWork {
    None,
    Follower(Vec<(RequestId, NodeId)>),
    Leader(Vec<PendingWrite>, Vec<PendingRead>),
}

/// The Raft node state machine. Transport-agnostic and single-threaded:
/// messages flow through `inbox`/`outbox` slices drained by the harness, and
/// every [`Node::tick`] advances wall/logical time by the supplied `now_ms`.
pub struct Node {
    /// This node's ID.
    pub id: NodeId,
    /// Sorted list of other voters, excluding self; rebuilt from
    /// `voter_addrs` on conf apply.
    pub peers: Vec<NodeId>,
    /// Maps every voter (including self while a voter) to its dial address.
    /// Single source of truth for membership.
    pub voter_addrs: HashMap<NodeId, Vec<u8>>,
    /// Log index that produced the current voter set (0 = initial/static).
    pub voters_index: Index,
    /// Node configuration.
    pub config: Config,
    /// Current term.
    pub term: Term,
    /// Node voted for in `term`, or `None` if none.
    pub voted_for: Option<NodeId>,
    /// In-memory replicated log.
    pub log: RaftLog,
    /// Recover-time commit index snapshot (active commit index lives on
    /// `log.commit_index`).
    pub commit_index: Index,
    /// Highest applied log index.
    pub applied_index: Index,
    /// Current time in ms, set by `tick` before any work.
    pub now_ms: i64,
    /// Remote envelopes delivered via `receive`, awaiting `tick`.
    pub inbox: Vec<Envelope>,
    /// Envelopes produced by the node awaiting transport drain.
    pub outbox: Vec<Envelope>,
    /// Completed client responses awaiting harness drain.
    pub responses: Vec<ClientResponse>,
    /// State machine applied through Raft.
    pub sm: Arc<dyn StateMachine>,
    /// Persistence handle.
    pub store: Arc<dyn KvStore>,
    /// Cumulative per-node Raft counters.
    pub metrics: RaftMetrics,
    dedup: DedupCache,
    rng: u64,
    role: RoleState,
}
