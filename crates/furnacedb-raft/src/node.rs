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
    save_commit, save_hard_state, save_snapshot, save_voters, write_log_entries, write_log_entry,
    Snapshot,
};
use crate::store::StateMachine;
use crate::types::{
    ConfChange, ConfOp, Error, Index, NodeId, ReadSequence, RequestId, Result, Term, Voter,
    LOCAL_CLIENT, MAX_CONF_ADDR, RESERVED_CMD_BYTE,
};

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
        }
    }
}

impl Config {
    /// Validate operator-facing timing and size knobs strictly.
    pub fn validate(&self) -> Result<()> {
        if self.election_timeout_max_ms <= self.election_timeout_min_ms {
            return Err(Error::InvalidConfig);
        }
        if (self.election_timeout_min_ms as u64) < 3u64 * (self.heartbeat_interval_ms as u64) {
            return Err(Error::InvalidConfig);
        }
        if self.max_append_bytes < self.max_command_bytes {
            return Err(Error::InvalidConfig);
        }
        if self.snapshot_retry_ms == 0 {
            return Err(Error::InvalidConfig);
        }
        if self.dedup_capacity == 0 {
            return Err(Error::InvalidConfig);
        }
        if self.client_timeout_ms == 0 {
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

#[derive(Debug)]
struct FollowerState {
    /// Known leader ID (0 = unknown).
    leader: NodeId,
    election_deadline_ms: i64,
    forwarded: HashMap<RequestId, i64>,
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
    Follower(Vec<RequestId>),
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

impl Node {
    /// Open a node, recovering durable state (term/vote/log/commit/snapshot).
    ///
    /// `peers` must exclude `id`. `now_ms` seeds the initial election
    /// deadline. The backend and state machine stay owned by the caller via
    /// their `Arc`s.
    pub fn open(
        id: NodeId,
        peers: &[NodeId],
        config: Config,
        sm: Arc<dyn StateMachine>,
        store: Arc<dyn KvStore>,
        seed: u64,
        now_ms: i64,
    ) -> Result<Node> {
        if peers.contains(&id) {
            return Err(Error::InvalidNode);
        }
        config.validate()?;

        // Membership sources, in precedence order:
        // 1. persisted voters (restart after conf changes resumes the current
        //    set);
        // 2. static open args (fresh cluster).
        let mut voter_addrs: HashMap<NodeId, Vec<u8>> = HashMap::new();
        let mut init_voters_index: Index = 0;
        if let Some(vs) = load_voters(store.as_ref())? {
            init_voters_index = vs.voters_index;
            for v in vs.voters {
                voter_addrs.entry(v.id).or_insert(v.addr);
            }
        } else {
            voter_addrs.insert(id, Vec::new());
            for &p in peers {
                voter_addrs.entry(p).or_default();
            }
        }

        let rng = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        let dedup = DedupCache::new(config.dedup_capacity);
        let mut node = Node {
            id,
            peers: Vec::new(),
            voter_addrs,
            voters_index: init_voters_index,
            config,
            term: 0,
            voted_for: None,
            log: RaftLog::new(),
            commit_index: 0,
            applied_index: 0,
            now_ms,
            inbox: Vec::new(),
            outbox: Vec::new(),
            responses: Vec::new(),
            sm,
            store,
            metrics: RaftMetrics::default(),
            dedup,
            rng,
            role: RoleState::Follower(FollowerState::new()),
        };
        node.rebuild_peers();

        // Recover durable state.
        let hs = load_hard_state(node.store.as_ref())?;
        node.term = hs.term;
        node.voted_for = hs.voted_for;
        if let Some(snap) = load_snapshot(node.store.as_ref())? {
            if snap.last_index == 0 {
                if snap.last_term != 0 {
                    return Err(Error::Corruption);
                }
            } else if snap.last_term == 0 {
                return Err(Error::Corruption);
            }
            node.log.base_index = snap.last_index;
            node.log.base_term = snap.last_term;
        }
        let from = node.log.base_index.checked_add(1).ok_or(Error::Overflow)?;
        let loaded = load_log_entries(node.store.as_ref(), from)?;
        // Validate recovered log invariants before exposing the node.
        let mut expected: Option<Index> = Some(from);
        let mut prev_term = node.log.base_term;
        for e in loaded {
            if expected != Some(e.index) {
                return Err(Error::Corruption);
            }
            e.validate()?;
            if e.term == 0 || e.term < prev_term {
                return Err(Error::Corruption);
            }
            prev_term = e.term;
            expected = e.index.checked_add(1);
            node.log.entries.push(e);
        }
        let commit = load_commit(node.store.as_ref())?;
        let last = node.log.last_index();
        if commit.index > last {
            return Err(Error::Corruption);
        }
        let mut recovered_commit = commit.index.min(last);
        if recovered_commit < node.log.base_index {
            recovered_commit = node.log.base_index;
        }
        node.commit_index = recovered_commit;
        // Keep recover-time field and live Log.CommitIndex in sync so reads
        // never observe a gap before the next tick/election.
        node.log.commit_index = recovered_commit;
        let sm_applied = node.sm.get_applied_index();
        node.applied_index = sm_applied.max(node.log.base_index);
        node.role = RoleState::Follower(FollowerState::new());
        node.reset_election_timer();
        // Replay committed-but-unapplied entries now that log.commit_index is
        // restored.
        node.apply_committed()?;
        Ok(node)
    }

    /// Release the node's internal references (the store and state machine
    /// remain owned by the caller).
    pub fn close(&mut self) {
        self.inbox.clear();
        self.outbox.clear();
        self.responses.clear();
        self.dedup = DedupCache::new(0);
        self.role = RoleState::Follower(FollowerState::new());
    }

    /// Current voter set including self, sorted by ID, as a deep copy.
    pub fn voters(&self) -> Vec<Voter> {
        let mut out: Vec<Voter> = self
            .voter_addrs
            .iter()
            .map(|(&id, addr)| Voter {
                id,
                addr: addr.clone(),
            })
            .collect();
        out.sort_by_key(|v| v.id);
        out
    }

    /// Whether this node is currently a voter.
    pub fn is_voter(&self) -> bool {
        self.voter_addrs.contains_key(&self.id)
    }

    /// Rebuild `peers` (sorted, excludes self) from the membership table.
    fn rebuild_peers(&mut self) {
        let mut list: Vec<NodeId> = self
            .voter_addrs
            .keys()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        list.sort_unstable();
        self.peers = list;
    }

    /// Current role.
    pub fn role_tag(&self) -> RoleTag {
        self.role.tag()
    }

    /// Whether this node currently leads.
    pub fn is_leader(&self) -> bool {
        matches!(self.role, RoleState::Leader(_))
    }

    /// Known leader ID, or [`LOCAL_CLIENT`] (0) when unknown.
    pub fn leader_id(&self) -> NodeId {
        match &self.role {
            RoleState::Follower(f) => f.leader,
            RoleState::Leader(_) => self.id,
            RoleState::Candidate(_) => 0,
        }
    }

    /// Voter count of this node's current config. Self counts only while it
    /// is actually a voter.
    pub fn cluster_size(&self) -> usize {
        let mut size = self.peers.len();
        if self.is_voter() {
            size += 1;
        }
        size
    }

    /// Strict majority quorum size for the current config.
    pub fn majority(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    fn rand_below(&mut self, bound: u32) -> u32 {
        if bound == 0 {
            return 0;
        }
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        let v = x.wrapping_mul(2_685_821_657_736_338_717);
        (v % u64::from(bound)) as u32
    }

    fn draw_election_timeout(&mut self) -> u32 {
        let span = self
            .config
            .election_timeout_max_ms
            .saturating_sub(self.config.election_timeout_min_ms);
        self.config
            .election_timeout_min_ms
            .saturating_add(self.rand_below(span))
    }

    fn reset_election_timer(&mut self) {
        let timeout = self.draw_election_timeout();
        let deadline = self.now_ms.saturating_add(i64::from(timeout));
        match &mut self.role {
            RoleState::Follower(f) => f.election_deadline_ms = deadline,
            RoleState::Candidate(c) => c.election_deadline_ms = deadline,
            RoleState::Leader(_) => {}
        }
    }

    fn send(&mut self, to: NodeId, message: Message) {
        self.outbox.push(Envelope {
            from: self.id,
            to,
            term: self.term,
            message,
        });
    }

    /// Move the outbox out for transport; the node starts a fresh one.
    pub fn take_outbox(&mut self) -> Vec<Envelope> {
        std::mem::take(&mut self.outbox)
    }

    /// Move completed client responses out for the harness.
    pub fn take_responses(&mut self) -> Vec<ClientResponse> {
        std::mem::take(&mut self.responses)
    }

    /// Deliver one remote envelope into the inbox.
    pub fn receive(&mut self, env: Envelope) {
        self.inbox.push(env);
    }

    fn respond(&mut self, reply_to: NodeId, id: RequestId, response: Response) {
        if reply_to == LOCAL_CLIENT || reply_to == self.id {
            self.responses.push(ClientResponse { id, response });
        } else {
            self.send(
                reply_to,
                Message::ClientResponse(ClientResponseMessage {
                    reply_to,
                    id,
                    response,
                }),
            );
        }
    }

    fn dedup_begin(&mut self, id: RequestId) -> Result<DedupOutcome> {
        if let Some(slot) = self.dedup.map.get(&id) {
            self.metrics.requests_deduped += 1;
            if !slot.done {
                return Ok(DedupOutcome::InFlight);
            }
            return Ok(DedupOutcome::Done(slot.response.clone()));
        }
        if self.dedup.map.len() >= self.dedup.capacity {
            let mut victim: Option<(usize, RequestId)> = None;
            for (i, &oid) in self.dedup.order.iter().enumerate() {
                if let Some(slot) = self.dedup.map.get(&oid) {
                    if !slot.done {
                        continue; // never evict a live request
                    }
                    victim = Some((i, oid));
                    break;
                }
            }
            let Some((i, oid)) = victim else {
                // All slots in flight: more concurrent distinct requests than
                // the operator sized for. Loud, never silently double-apply.
                return Err(Error::TooManyPendingRequests);
            };
            self.dedup.map.remove(&oid);
            self.dedup.order.remove(i);
        }
        self.dedup.map.insert(
            id,
            DedupSlot {
                done: false,
                response: Response::default(),
            },
        );
        self.dedup.order.push(id);
        Ok(DedupOutcome::Fresh)
    }

    fn dedup_finish(&mut self, id: RequestId, response: Response) {
        if let Some(slot) = self.dedup.map.get_mut(&id) {
            slot.done = true;
            slot.response = response;
        }
    }

    fn dedup_cancel(&mut self, id: RequestId) {
        self.dedup.map.remove(&id);
        self.dedup.order.retain(|&oid| oid != id);
    }

    /// Complete one client request: cache the outcome for retries, then
    /// answer this caller. Aborts are never cached.
    fn complete_client(&mut self, reply_to: NodeId, id: RequestId, response: Response) {
        if self.dedup.map.contains_key(&id) {
            if response.kind == ResponseKind::Err {
                self.dedup_cancel(id);
            } else {
                self.dedup_finish(id, response.clone());
            }
        }
        self.respond(reply_to, id, response);
    }

    /// Advance one deterministic step: drain the inbox, then run role timers.
    pub fn tick(&mut self, now_ms: i64) -> Result<()> {
        self.now_ms = now_ms;
        while !self.inbox.is_empty() {
            let env = self.inbox.remove(0);
            self.on_message(&env)?;
        }
        match self.role_tag() {
            RoleTag::Follower => {
                let deadline = match &self.role {
                    RoleState::Follower(f) => f.election_deadline_ms,
                    _ => return Ok(()),
                };
                if now_ms >= deadline {
                    if !self.is_voter() {
                        // Removed nodes never campaign.
                        self.reset_election_timer();
                    } else {
                        return self.start_election();
                    }
                }
            }
            RoleTag::Candidate => {
                let deadline = match &self.role {
                    RoleState::Candidate(c) => c.election_deadline_ms,
                    _ => return Ok(()),
                };
                if now_ms >= deadline {
                    if !self.is_voter() {
                        // Removed mid-candidacy: campaigns would only bump
                        // terms.
                        self.step_down_same_term();
                    } else {
                        return self.start_election();
                    }
                }
            }
            RoleTag::Leader => {
                let interval = i64::from(self.config.heartbeat_interval_ms);
                let last_hb = match &self.role {
                    RoleState::Leader(l) => l.last_heartbeat_ms,
                    _ => return Ok(()),
                };
                if now_ms.saturating_sub(last_hb) >= interval {
                    if let RoleState::Leader(l) = &mut self.role {
                        l.last_heartbeat_ms = now_ms;
                    }
                    self.broadcast_heartbeat()?;
                }
            }
        }
        Ok(())
    }

    /// Dispatch one envelope through term and role rules.
    pub fn on_message(&mut self, env: &Envelope) -> Result<()> {
        // Client traffic is an application-level relay, not a Raft term
        // claim: stale terms must not drop it and higher terms must not
        // depose the receiver.
        let is_client = matches!(
            &env.message,
            Message::ClientRequest(_) | Message::ClientResponse(_)
        );
        if !is_client {
            // Ignore election campaigns from senders not in our current voter
            // configuration. A node removed by a committed conf change may
            // keep its old voter table and campaign with a higher term until
            // the operator stops it; letting that message depose the live
            // leader or earn votes would disrupt the cluster. (Non-campaign
            // RPCs keep normal handling so legacy/direct append tests and
            // client relays are unaffected; removed nodes cannot lead.)
            let is_campaign = matches!(&env.message, Message::Campaign(_));
            if is_campaign && env.from != self.id && !self.voter_addrs.contains_key(&env.from) {
                return Ok(());
            }
            if env.term < self.term {
                return Ok(()); // stale: drop
            }
            if env.term > self.term {
                self.step_down(env.term)?;
            }
        }
        match self.role_tag() {
            RoleTag::Follower => self.on_follower_message(env),
            RoleTag::Candidate => self.on_candidate_message(env),
            RoleTag::Leader => self.on_leader_message(env),
        }
    }

    /// Step down to a leaderless follower in a newer term, aborting
    /// everything tied to the old term.
    fn step_down(&mut self, term: Term) -> Result<()> {
        if term < self.term {
            return Err(Error::Corruption);
        }
        self.term = term;
        self.voted_for = None;
        save_hard_state(self.store.as_ref(), term, None)?;
        self.abort_pending();
        self.reset_to_follower();
        self.reset_election_timer();
        Ok(())
    }

    /// Step down within the same term on a competing leader/candidate claim.
    /// Term and vote are preserved.
    fn step_down_same_term(&mut self) {
        self.abort_pending();
        self.reset_to_follower();
        self.reset_election_timer();
    }

    fn reset_to_follower(&mut self) {
        self.role = RoleState::Follower(FollowerState::new());
    }

    /// Abort everything tied to the current role/term with client-visible
    /// aborts.
    fn abort_pending(&mut self) {
        let work = match &mut self.role {
            RoleState::Follower(f) => {
                let mut ids: Vec<RequestId> = f.forwarded.keys().copied().collect();
                ids.sort_unstable();
                f.forwarded.clear();
                AbortWork::Follower(ids)
            }
            RoleState::Candidate(_) => AbortWork::None,
            RoleState::Leader(l) => {
                let mut indices: Vec<Index> = l.pending_writes.keys().copied().collect();
                indices.sort_unstable();
                let mut writes = Vec::with_capacity(indices.len());
                for idx in indices {
                    if let Some(pw) = l.pending_writes.remove(&idx) {
                        writes.push(pw);
                    }
                }
                l.pending_writes.clear();
                let reads = std::mem::take(&mut l.pending_reads);
                l.snapshot_inflight.clear();
                AbortWork::Leader(writes, reads)
            }
        };
        match work {
            AbortWork::None => {}
            AbortWork::Follower(ids) => {
                for id in ids {
                    self.complete_client(
                        LOCAL_CLIENT,
                        id,
                        Response::from_error(ClientError::Abort),
                    );
                    self.metrics.client_aborts += 1;
                }
            }
            AbortWork::Leader(writes, reads) => {
                for pw in writes {
                    self.complete_client(
                        pw.reply_to,
                        pw.id,
                        Response::from_error(ClientError::Abort),
                    );
                    self.metrics.client_aborts += 1;
                }
                for r in reads {
                    self.complete_client(
                        r.reply_to,
                        r.id,
                        Response::from_error(ClientError::Abort),
                    );
                    self.metrics.client_aborts += 1;
                }
            }
        }
    }

    /// Campaign for leadership: bump term, vote self, solicit peer votes.
    fn start_election(&mut self) -> Result<()> {
        self.abort_pending();
        self.metrics.elections_started += 1;
        self.term = self.term.checked_add(1).ok_or(Error::Overflow)?;
        self.voted_for = Some(self.id);
        save_hard_state(self.store.as_ref(), self.term, self.voted_for)?;
        let mut votes = HashSet::new();
        votes.insert(self.id);
        self.role = RoleState::Candidate(CandidateState {
            votes,
            election_deadline_ms: 0,
        });
        self.reset_election_timer();
        let last_index = self.log.last_index();
        let last_term = self.log.last_term();
        for p in self.peers.clone() {
            self.send(
                p,
                Message::Campaign(CampaignMessage {
                    last_index,
                    last_term,
                }),
            );
        }
        self.check_election_won()
    }

    fn check_election_won(&mut self) -> Result<()> {
        let votes = match &self.role {
            RoleState::Candidate(c) => c.votes.len(),
            _ => return Ok(()),
        };
        // A removed candidate must never win on stale votes.
        if !self.is_voter() {
            return Ok(());
        }
        if votes >= self.majority() {
            return self.become_leader();
        }
        Ok(())
    }

    fn become_leader(&mut self) -> Result<()> {
        if !matches!(self.role, RoleState::Candidate(_)) {
            return Err(Error::Corruption);
        }
        self.metrics.elections_won += 1;
        let next = self
            .log
            .last_index()
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        let mut progress = HashMap::new();
        for p in self.peers.clone() {
            progress.insert(
                p,
                PeerProgress {
                    match_index: 0,
                    next_index: next,
                    read_ack: 0,
                },
            );
        }
        self.role = RoleState::Leader(LeaderState {
            progress,
            pending_writes: HashMap::new(),
            pending_reads: Vec::new(),
            snapshot_inflight: HashMap::new(),
            read_seq: 0,
            last_heartbeat_ms: 0,
        });
        // Commit a noop in the new term (§5.4.2) and announce immediately.
        self.append_and_replicate(None)?;
        self.advance_commit()?;
        self.broadcast_heartbeat()?;
        // Just announced: next heartbeat due a full interval from now.
        if let RoleState::Leader(l) = &mut self.role {
            l.last_heartbeat_ms = self.now_ms;
        }
        Ok(())
    }

    /// Append one entry at the current term, persist it, and eagerly push it
    /// to every peer. `None` is the leader-election noop; `Some` is a client
    /// command subject to admission control.
    fn append_and_replicate(&mut self, command: Option<Vec<u8>>) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        if let Some(cmd) = &command {
            if cmd.len() > self.config.max_command_bytes {
                return Err(Error::CommandTooLarge);
            }
            if cmd.first() == Some(&RESERVED_CMD_BYTE) {
                return Err(Error::ReservedCommand);
            }
        }
        let idx = self.log.append(self.term, command)?;
        let stored = self.log.get(idx).cloned().ok_or(Error::Corruption)?;
        write_log_entry(self.store.as_ref(), &stored)?;
        for p in self.peers.clone() {
            self.replicate_to(p)?;
        }
        // Deliberately does NOT advance the commit index: callers register
        // pending client state first.
        Ok(idx)
    }

    /// Apply a committed conf entry: mutate membership, persist it, and fix
    /// up leader tracking. Runs on every node at the same log position.
    fn apply_conf_change(&mut self, index: Index, cf: &ConfChange) -> Result<()> {
        // Monotonicity guard: a snapshot may already have carried a newer
        // config than this entry.
        if index <= self.voters_index {
            return Ok(());
        }
        match cf.op {
            ConfOp::Add => {
                self.voter_addrs.insert(cf.node, cf.addr.clone());
            }
            ConfOp::Remove => {
                self.voter_addrs.remove(&cf.node);
            }
        }
        self.rebuild_peers();
        self.voters_index = index;
        // Persist BEFORE fixing leader tracking.
        let voters = self.voters();
        save_voters(self.store.as_ref(), index, &voters)?;
        // Candidate votes were cast under the old config: drop them all.
        if let RoleState::Candidate(c) = &mut self.role {
            c.votes.clear();
        }
        let voter_ids: HashSet<NodeId> = self.voter_addrs.keys().copied().collect();
        let new_peers = self.peers.clone();
        let fresh_next = if self.log.base_index != 0 {
            self.log.base_index
        } else {
            1
        };
        if let RoleState::Leader(l) = &mut self.role {
            // Drop tracking for removed peers.
            let removed: Vec<NodeId> = l
                .progress
                .keys()
                .copied()
                .filter(|pid| !voter_ids.contains(pid))
                .collect();
            for pid in removed {
                l.progress.remove(&pid);
                l.snapshot_inflight.remove(&pid);
            }
            // Seed tracking for fresh voters (never replicated to before).
            for p in &new_peers {
                if !l.progress.contains_key(p) {
                    l.progress.insert(
                        *p,
                        PeerProgress {
                            match_index: 0,
                            next_index: fresh_next,
                            read_ack: 0,
                        },
                    );
                }
            }
        }
        // A leader that just removed ITSELF steps down immediately.
        if self.is_leader() && !self.is_voter() {
            self.abort_pending();
            self.reset_to_follower();
            self.reset_election_timer();
        }
        Ok(())
    }

    /// Local leader client-write entrypoint. Non-leaders refuse. Deduped by
    /// request ID.
    pub fn propose(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        match self.dedup_begin(id)? {
            DedupOutcome::Fresh => {}
            DedupOutcome::InFlight => return Err(Error::RequestInFlight),
            DedupOutcome::Done(r) => match r.kind {
                ResponseKind::Write => {
                    let idx = if r.data.len() >= 8 {
                        let mut arr = [0u8; 8];
                        arr.copy_from_slice(&r.data[..8]);
                        Index::from_le_bytes(arr)
                    } else {
                        0
                    };
                    self.respond(reply_to, id, r);
                    return Ok(idx);
                }
                ResponseKind::Err => {
                    let err = r.err;
                    self.respond(reply_to, id, r);
                    return Err(match err {
                        ClientError::Abort => Error::Aborted,
                        ClientError::NotLeader => Error::NotLeader,
                    });
                }
                ResponseKind::Read | ResponseKind::Status => {
                    return Err(Error::RequestIdReused);
                }
            },
        }
        let idx = match self.append_and_replicate(Some(command.to_vec())) {
            Ok(idx) => idx,
            Err(e) => {
                self.dedup_cancel(id);
                return Err(e);
            }
        };
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_writes.insert(idx, PendingWrite { reply_to, id });
        }
        if let Err(e) = self.advance_commit() {
            self.dedup_cancel(id);
            return Err(e);
        }
        Ok(idx)
    }

    /// Leader-only membership-change entrypoint: append exactly one voter
    /// add/remove as a replicated log entry. Single-step discipline: at most
    /// one unapplied conf entry may exist anywhere.
    pub fn propose_conf_change(
        &mut self,
        op: ConfOp,
        node: NodeId,
        addr: &[u8],
        reply_to: NodeId,
        id: RequestId,
    ) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        if node == 0 {
            return Err(Error::InvalidNode);
        }
        if addr.len() > MAX_CONF_ADDR {
            return Err(Error::InvalidNode);
        }
        let member = node == self.id || self.is_voter_member(node);
        match op {
            ConfOp::Add => {
                if member {
                    return Err(Error::AlreadyVoter);
                }
                if addr.is_empty() {
                    return Err(Error::InvalidNode);
                }
            }
            ConfOp::Remove => {
                if !member {
                    return Err(Error::NotVoter);
                }
                if !addr.is_empty() {
                    return Err(Error::InvalidNode);
                }
                // The last voter cannot be removed.
                if self.voter_count() <= 1 {
                    return Err(Error::LastVoter);
                }
            }
        }
        if self.unapplied_conf()?.is_some() {
            return Err(Error::ConfChangeInFlight);
        }
        let cf = ConfChange {
            op,
            node,
            addr: addr.to_vec(),
        };
        let idx = self.append_conf_entry(cf)?;
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_writes.insert(idx, PendingWrite { reply_to, id });
        }
        // May apply synchronously (already-quorate): if this change removed
        // us, apply_conf_change stepped down and aborted other pending work.
        self.advance_commit()?;
        Ok(idx)
    }

    fn is_voter_member(&self, node: NodeId) -> bool {
        if node == self.id {
            self.is_voter()
        } else {
            self.peers.contains(&node)
        }
    }

    fn voter_count(&self) -> usize {
        self.voter_addrs.len()
    }

    /// Oldest unapplied conf entry index, or `None`.
    fn unapplied_conf(&self) -> Result<Option<Index>> {
        let Some(mut idx) = self.applied_index.checked_add(1) else {
            return Ok(None);
        };
        let last = self.log.last_index();
        while idx <= last {
            let e = self.log.get(idx).ok_or(Error::Corruption)?;
            if e.is_conf() {
                return Ok(Some(idx));
            }
            let Some(next) = idx.checked_add(1) else {
                return Ok(None);
            };
            idx = next;
        }
        Ok(None)
    }

    /// Append a conf entry at the current term and replicate it.
    fn append_conf_entry(&mut self, cf: ConfChange) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        let idx = self.log.append_conf(self.term, cf)?;
        let stored = self.log.get(idx).cloned().ok_or(Error::Corruption)?;
        write_log_entry(self.store.as_ref(), &stored)?;
        for p in self.peers.clone() {
            self.replicate_to(p)?;
        }
        Ok(idx)
    }

    /// Local leader client-read entrypoint (ReadIndex flow).
    pub fn client_read(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        match self.dedup_begin(id)? {
            DedupOutcome::Fresh => {}
            DedupOutcome::InFlight => return Err(Error::RequestInFlight),
            DedupOutcome::Done(r) => {
                self.respond(reply_to, id, r);
                return Ok(());
            }
        }
        let seq = if let RoleState::Leader(l) = &mut self.role {
            l.read_seq = l.read_seq.checked_add(1).ok_or(Error::Overflow)?;
            let seq = l.read_seq;
            l.pending_reads.push(PendingRead {
                seq,
                reply_to,
                id,
                command: command.to_vec(),
            });
            seq
        } else {
            return Err(Error::NotLeader);
        };
        let no_peers = self.peers.is_empty();
        for p in self.peers.clone() {
            self.send(p, Message::Read(ReadMessage { seq }));
        }
        if no_peers {
            self.advance_reads();
        }
        Ok(())
    }

    /// Local client status entrypoint: served immediately by the leader.
    pub fn client_status(&mut self, reply_to: NodeId, id: RequestId) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        let status = Status {
            leader: self.id,
            term: self.term,
            commit_index: self.log.commit_index,
            applied_index: self.applied_index,
        };
        self.respond(reply_to, id, Response::status(status));
        Ok(())
    }

    fn broadcast_heartbeat(&mut self) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::Corruption);
        }
        if !(self.log.last_term() == self.term || self.log.last_index() == self.log.base_index) {
            return Err(Error::Corruption);
        }
        self.metrics.heartbeats_sent += self.peers.len() as u64;
        let last_index = self.log.last_index();
        let commit_index = self.log.commit_index;
        let read_seq = match &self.role {
            RoleState::Leader(l) => l.read_seq,
            _ => 0,
        };
        for p in self.peers.clone() {
            self.send(
                p,
                Message::Heartbeat(HeartbeatMessage {
                    last_index,
                    commit_index,
                    read_seq,
                }),
            );
        }
        Ok(())
    }

    /// Push entries (or a snapshot) toward one peer's `next_index`.
    fn replicate_to(&mut self, peer: NodeId) -> Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let last_idx = self.log.last_index();
        let last_plus_one = last_idx.checked_add(1).ok_or(Error::Overflow)?;
        let (mut next_idx, match_idx) = match &self.role {
            RoleState::Leader(l) => match l.progress.get(&peer) {
                Some(p) => (p.next_index, p.match_index),
                None => return Ok(()),
            },
            _ => return Ok(()),
        };
        // Cap stale tracking at log end + 1.
        if next_idx > last_plus_one {
            next_idx = last_plus_one;
            if let RoleState::Leader(l) = &mut self.role {
                if let Some(p) = l.progress.get_mut(&peer) {
                    p.next_index = next_idx;
                }
            }
        }
        let caught_up = next_idx == last_plus_one && match_idx == last_idx;
        if caught_up {
            return Ok(());
        }
        if next_idx <= self.log.base_index {
            // Retry stale inflight snapshots: the marker only clears on a
            // response, so a dropped image would otherwise wedge this peer
            // forever. A live transfer is left alone.
            if let RoleState::Leader(l) = &self.role {
                if let Some(inflight) = l.snapshot_inflight.get(&peer) {
                    if self.now_ms.saturating_sub(inflight.sent_ms)
                        < i64::from(self.config.snapshot_retry_ms)
                    {
                        return Ok(());
                    }
                }
            }
            let snap = load_snapshot(self.store.as_ref())?.ok_or(Error::Corruption)?;
            if let RoleState::Leader(l) = &mut self.role {
                l.snapshot_inflight.insert(
                    peer,
                    SnapshotInflight {
                        last_index: snap.last_index,
                        sent_ms: self.now_ms,
                    },
                );
            }
            let data = snap.data.clone();
            let (send_voters, send_voters_index) = if !snap.voters.is_empty() {
                (snap.voters.clone(), snap.voters_index)
            } else {
                (self.voters(), self.voters_index)
            };
            self.send(
                peer,
                Message::Snapshot(SnapshotMessage {
                    last_index: snap.last_index,
                    last_term: snap.last_term,
                    data,
                    voters: send_voters,
                    voters_index: send_voters_index,
                }),
            );
            self.metrics.snapshots_sent += 1;
            return Ok(());
        }
        let base_idx = next_idx.checked_sub(1).ok_or(Error::Corruption)?;
        let base_term = if base_idx == 0 {
            0
        } else if base_idx == self.log.base_index {
            self.log.base_term
        } else {
            self.log.get(base_idx).ok_or(Error::Corruption)?.term
        };
        let max_entries =
            u64::try_from(self.config.max_append_entries).map_err(|_| Error::Overflow)?;
        let end = match next_idx.checked_add(max_entries) {
            Some(v) if v < last_plus_one => v,
            _ => last_plus_one,
        };
        let mut entries = Vec::new();
        // Byte budget alongside the count cap: estimated as payload + fixed
        // per-entry overhead. The first entry always ships even over budget.
        const ENTRY_OVERHEAD: u64 = 64;
        let mut budgeted: u64 = 0;
        let mut idx = next_idx;
        while idx < end {
            let e = self.log.get(idx).ok_or(Error::Corruption)?;
            let mut e_size = ENTRY_OVERHEAD;
            if let Some(cmd) = &e.command {
                e_size = e_size.saturating_add(cmd.len() as u64);
            }
            if idx > next_idx
                && budgeted.saturating_add(e_size) > self.config.max_append_bytes as u64
            {
                break;
            }
            budgeted = budgeted.saturating_add(e_size);
            entries.push(e.clone());
            idx = idx.checked_add(1).ok_or(Error::Overflow)?;
        }
        self.send(
            peer,
            Message::Append(AppendMessage {
                base_index: base_idx,
                base_term,
                entries,
            }),
        );
        self.metrics.appends_sent += 1;
        // Optimistic bump to what was ACTUALLY sent; regresses on reject.
        if let RoleState::Leader(l) = &mut self.role {
            if let Some(p) = l.progress.get_mut(&peer) {
                p.next_index = idx;
            }
        }
        Ok(())
    }

    /// Advance commit to the majority median (current-term only).
    fn advance_commit(&mut self) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::Corruption);
        }
        let mut matches: Vec<Index> = Vec::new();
        matches.push(self.log.last_index());
        if let RoleState::Leader(l) = &self.role {
            matches.reserve(l.progress.len());
            for p in l.progress.values() {
                matches.push(p.match_index);
            }
        }
        matches.sort_unstable();
        // Lower median: present on a majority (upper median over-commits on
        // even cluster sizes).
        let median_pos = matches.len().saturating_sub(1) / 2;
        let median = matches.get(median_pos).copied().unwrap_or(0);
        if median > self.log.commit_index {
            let Some(e) = self.log.get(median) else {
                return Ok(());
            };
            if e.term != self.term {
                return Ok(()); // §5.4.2: only current-term entries
            }
            self.log.commit(median)?;
            save_commit(self.store.as_ref(), median, self.term)?;
        }
        self.apply_committed()
    }

    /// Apply newly committed entries in order, completing client writes.
    fn apply_committed(&mut self) -> Result<()> {
        while self.applied_index < self.log.commit_index {
            let next = self.applied_index.checked_add(1).ok_or(Error::Overflow)?;
            let Some(e) = self.log.get(next).cloned() else {
                break; // compacted away; snapshot covers it
            };
            if let Some(conf) = e.conf.clone() {
                e.validate()?;
                // Fetch pending write BEFORE applying: a leader that removes
                // itself steps down inside apply_conf_change.
                let own = if let RoleState::Leader(l) = &mut self.role {
                    l.pending_writes.remove(&next)
                } else {
                    None
                };
                self.apply_conf_change(next, &conf)?;
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if let Some(pw) = own {
                    let out = next.to_le_bytes().to_vec();
                    self.complete_client(pw.reply_to, pw.id, Response::write(out));
                }
                continue;
            }
            match self.sm.apply(&e) {
                Err(err) => {
                    // Deterministic machines must not fail; a failure still
                    // counts as applied (toydb) and aborts the client.
                    eprintln!("raft: state machine apply failed at index {next}: {err}");
                    self.applied_index = next;
                    self.metrics.entries_applied += 1;
                    let pw = if let RoleState::Leader(l) = &mut self.role {
                        l.pending_writes.remove(&next)
                    } else {
                        None
                    };
                    if let Some(pw) = pw {
                        self.complete_client(
                            pw.reply_to,
                            pw.id,
                            Response::from_error(ClientError::Abort),
                        );
                    }
                    continue;
                }
                Ok(res) => {
                    self.applied_index = next;
                    self.metrics.entries_applied += 1;
                    let pw = if let RoleState::Leader(l) = &mut self.role {
                        l.pending_writes.remove(&next)
                    } else {
                        None
                    };
                    if let Some(pw) = pw {
                        self.complete_client(pw.reply_to, pw.id, Response::write(res));
                    }
                }
            }
        }
        self.maybe_snapshot()
    }

    /// Confirm queued reads whose sequence reached a quorum (ReadIndex).
    fn advance_reads(&mut self) {
        if !self.is_leader() {
            return;
        }
        let quorum = {
            let mut acks: Vec<ReadSequence> = Vec::new();
            if let RoleState::Leader(l) = &self.role {
                acks.reserve(l.progress.len() + 1);
                acks.push(l.read_seq); // leader counts itself
                for p in l.progress.values() {
                    acks.push(p.read_ack);
                }
            } else {
                return;
            }
            acks.sort_unstable();
            let pos = acks.len().saturating_sub(1) / 2;
            acks.get(pos).copied().unwrap_or(0)
        };
        let pending = if let RoleState::Leader(l) = &mut self.role {
            std::mem::take(&mut l.pending_reads)
        } else {
            return;
        };
        let mut kept = Vec::new();
        for r in pending {
            if r.seq > quorum {
                kept.push(r);
                continue;
            }
            // Only serve when the commit belongs to this term and is applied.
            let commit_term = if self.log.commit_index == 0 {
                self.term
            } else if let Some(e) = self.log.get(self.log.commit_index) {
                e.term
            } else {
                self.term
            };
            if commit_term != self.term || self.applied_index < self.log.commit_index {
                kept.push(r);
                continue;
            }
            match self.sm.read(&r.command) {
                Err(err) => {
                    eprintln!("raft: state machine read failed: {err}");
                    self.complete_client(
                        r.reply_to,
                        r.id,
                        Response::from_error(ClientError::Abort),
                    );
                }
                Ok(out) => {
                    self.complete_client(r.reply_to, r.id, Response::read(out));
                    self.metrics.reads_served += 1;
                }
            }
        }
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_reads = kept;
        }
    }

    /// Snapshot the applied prefix once it outgrows the threshold.
    fn maybe_snapshot(&mut self) -> Result<()> {
        let threshold = self.config.snapshot_threshold;
        if threshold == 0 {
            return Ok(());
        }
        let span = self.log.last_index().saturating_sub(self.log.base_index);
        let threshold = u64::try_from(threshold).map_err(|_| Error::Overflow)?;
        if span < threshold {
            return Ok(());
        }
        if self.applied_index <= self.log.base_index {
            return Ok(());
        }
        let data = self.sm.take_snapshot()?;
        let term_at = if self.applied_index == self.log.base_index {
            self.log.base_term
        } else if let Some(e) = self.log.get(self.applied_index) {
            e.term
        } else {
            return Ok(()); // compacted concurrently; retry later
        };
        let snap = Snapshot {
            last_index: self.applied_index,
            last_term: term_at,
            data,
            voters: self.voters(),
            voters_index: self.voters_index,
        };
        save_snapshot(self.store.as_ref(), &snap)?;
        let old_base = self.log.base_index;
        self.log.compact(self.applied_index, term_at)?;
        let from = old_base.checked_add(1).ok_or(Error::Overflow)?;
        delete_log_range(self.store.as_ref(), from, self.applied_index)?;
        Ok(())
    }

    // -- role dispatch -------------------------------------------------------

    fn on_follower_message(&mut self, env: &Envelope) -> Result<()> {
        let msg = &env.message;
        match msg {
            Message::Campaign(c) => {
                let vote_ok = self.voted_for.is_none() || self.voted_for == Some(env.from);
                let last_term = self.log.last_term();
                let last_index = self.log.last_index();
                let up_to_date = c.last_term > last_term
                    || (c.last_term == last_term && c.last_index >= last_index);
                // Removed nodes never grant votes, and configured voters only
                // grant to candidates in their own voter set. Deny fast
                // without touching hard state (denials persist nothing).
                let candidate_is_voter = self.voter_addrs.contains_key(&env.from);
                let grant = self.is_voter() && candidate_is_voter && vote_ok && up_to_date;
                if grant {
                    self.voted_for = Some(env.from);
                    save_hard_state(self.store.as_ref(), self.term, self.voted_for)?;
                    self.reset_election_timer();
                    self.send(
                        env.from,
                        Message::CampaignResponse(CampaignResponseMessage { vote: true }),
                    );
                } else {
                    self.send(
                        env.from,
                        Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                    );
                }
                Ok(())
            }
            Message::Heartbeat(h) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                if !self.log.has(h.last_index, self.term) {
                    // Divergent or lagging: report no match.
                    self.send(
                        env.from,
                        Message::HeartbeatResponse(HeartbeatResponseMessage {
                            match_index: 0,
                            read_seq: h.read_seq,
                        }),
                    );
                    return Ok(());
                }
                let commit_to = h.commit_index.min(h.last_index);
                if commit_to > self.log.commit_index {
                    self.log.commit(commit_to)?;
                    save_commit(self.store.as_ref(), commit_to, self.term)?;
                }
                self.apply_committed()?;
                self.send(
                    env.from,
                    Message::HeartbeatResponse(HeartbeatResponseMessage {
                        match_index: h.last_index,
                        read_seq: h.read_seq,
                    }),
                );
                Ok(())
            }
            Message::Append(a) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                // BaseIndex 0 is only valid against an uncompacted log. A
                // snapshot-compacted follower must reject it rather than feed
                // Splice an index below its base.
                if a.base_index < self.log.base_index
                    || (a.base_index != 0 && !self.log.has(a.base_index, a.base_term))
                {
                    let mut reject = a.base_index.min(self.log.last_index().saturating_add(1));
                    if a.base_index < self.log.base_index {
                        reject = self.log.base_index.saturating_add(1);
                    }
                    self.send(
                        env.from,
                        Message::AppendResponse(AppendResponseMessage {
                            match_index: 0,
                            reject_index: reject,
                        }),
                    );
                    return Ok(());
                }
                // Terms never exceed the current term.
                for e in &a.entries {
                    if e.term > self.term {
                        return Err(Error::Corruption);
                    }
                }
                let first_index = a.base_index.saturating_add(1);
                let change = self.log.splice(first_index, &a.entries)?;
                if change.changed {
                    // Persist every rewritten entry, not just newly appended
                    // ones: a conflicting suffix inside the old tail must hit
                    // disk too.
                    let base = self.log.base_index;
                    let offset = change
                        .cut_at
                        .checked_sub(base)
                        .and_then(|v| v.checked_sub(1))
                        .ok_or(Error::Corruption)?;
                    let start = usize::try_from(offset).map_err(|_| Error::Corruption)?;
                    let suffix = self.log.entries.get(start..).ok_or(Error::Corruption)?;
                    write_log_entries(self.store.as_ref(), suffix)?;
                    if change.new_last < change.old_last {
                        let from = change.new_last.checked_add(1).ok_or(Error::Overflow)?;
                        delete_log_range(self.store.as_ref(), from, change.old_last)?;
                    }
                }
                self.send(
                    env.from,
                    Message::AppendResponse(AppendResponseMessage {
                        match_index: self.log.last_index(),
                        reject_index: 0,
                    }),
                );
                Ok(())
            }
            Message::Read(r) => {
                // Only the followed leader gets a confirmation.
                let confirm = match &self.role {
                    RoleState::Follower(f) => f.leader != 0 && f.leader == env.from,
                    _ => false,
                };
                if confirm {
                    self.send(
                        env.from,
                        Message::ReadResponse(ReadResponseMessage { seq: r.seq }),
                    );
                }
                Ok(())
            }
            Message::Snapshot(s) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                if s.last_index <= self.log.commit_index {
                    self.send(
                        env.from,
                        Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
                    );
                    return Ok(());
                }
                if s.last_term == 0 || s.last_term > self.term {
                    return Err(Error::Corruption);
                }
                // Validate membership to adopt completely before touching
                // persistence or the state machine.
                let adopt_voters = !s.voters.is_empty() && s.voters_index >= self.voters_index;
                let mut new_voters: HashMap<NodeId, Vec<u8>> = HashMap::new();
                if adopt_voters {
                    for v in &s.voters {
                        if v.id == 0 || v.addr.len() > MAX_CONF_ADDR {
                            return Err(Error::Corruption);
                        }
                        new_voters.entry(v.id).or_insert_with(|| v.addr.clone());
                    }
                }
                let snap = Snapshot {
                    last_index: s.last_index,
                    last_term: s.last_term,
                    data: s.data.clone(),
                    voters: Vec::new(),
                    voters_index: 0,
                };
                save_snapshot(self.store.as_ref(), &snap)?;
                let old_base = self.log.base_index;
                let old_last = self.log.last_index();
                // Reset the in-memory log around the snapshot base. The
                // snapshot discards every old suffix entry, so persisted log
                // rows above the snapshot base must go too: deleting only
                // old_base+1..s.last_index would leave stale rows beyond
                // s.last_index on disk, and a later restart would load them
                // as phantom entries (or fail recovery with Corruption when
                // their terms regress below the snapshot term).
                self.log.entries.clear();
                self.log.base_index = s.last_index;
                self.log.base_term = s.last_term;
                if self.log.commit_index < s.last_index {
                    self.log.commit_index = s.last_index;
                    save_commit(self.store.as_ref(), s.last_index, s.last_term)?;
                }
                let from = old_base.checked_add(1).ok_or(Error::Overflow)?;
                let clear_to = old_last.max(s.last_index);
                delete_log_range(self.store.as_ref(), from, clear_to)?;
                self.sm.install_snapshot(&s.data)?;
                self.applied_index = s.last_index;
                // Adopt the snapshot's membership iff it is live and at least
                // as new as ours.
                if adopt_voters {
                    self.voter_addrs = new_voters;
                    self.rebuild_peers();
                    self.voters_index = s.voters_index;
                    let voters = self.voters();
                    save_voters(self.store.as_ref(), self.voters_index, &voters)?;
                }
                self.metrics.snapshots_installed += 1;
                self.send(
                    env.from,
                    Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
                );
                Ok(())
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            Message::ClientResponse(c) => {
                // Complete only requests we actually forwarded.
                let had = if let RoleState::Follower(f) = &mut self.role {
                    f.forwarded.remove(&c.id).is_some()
                } else {
                    false
                };
                if had {
                    self.complete_client(LOCAL_CLIENT, c.id, c.response.clone());
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Record/verify the current leader from a follower's perspective.
    /// Returns `false` when a different leader in the same term is already
    /// known (competing claim: ignore).
    fn note_follower_leader(&mut self, from: NodeId) -> bool {
        let RoleState::Follower(f) = &mut self.role else {
            return false;
        };
        if f.leader != 0 {
            f.leader == from
        } else {
            f.leader = from;
            true
        }
    }

    fn on_candidate_message(&mut self, env: &Envelope) -> Result<()> {
        match &env.message {
            Message::CampaignResponse(r) => {
                if !r.vote {
                    return Ok(());
                }
                let inserted = if let RoleState::Candidate(c) = &mut self.role {
                    c.votes.insert(env.from);
                    true
                } else {
                    false
                };
                if !inserted {
                    return Ok(());
                }
                self.check_election_won()
            }
            Message::Campaign(_) => {
                // A same-term campaign changes nothing: deny fast.
                self.send(
                    env.from,
                    Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                );
                Ok(())
            }
            Message::Heartbeat(_) | Message::Append(_) | Message::Snapshot(_) => {
                // Any same-term leader claim ends the candidacy.
                self.step_down_same_term();
                self.on_follower_message(env)
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            _ => Ok(()),
        }
    }

    fn on_leader_message(&mut self, env: &Envelope) -> Result<()> {
        match &env.message {
            Message::Campaign(_) => {
                // A same-term campaign is not a leadership claim: deny fast.
                self.send(
                    env.from,
                    Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                );
                Ok(())
            }
            Message::Heartbeat(_) | Message::Append(_) | Message::Snapshot(_) => {
                // A competing same-term leader claim: step down, then follow.
                self.step_down_same_term();
                self.on_follower_message(env)
            }
            Message::HeartbeatResponse(h) => {
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        if h.read_seq > prog.read_ack {
                            prog.read_ack = h.read_seq;
                        }
                        if h.match_index > prog.match_index {
                            prog.match_index = h.match_index;
                            if let Some(next) = h.match_index.checked_add(1) {
                                if prog.next_index < next {
                                    prog.next_index = next;
                                }
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_commit()?;
                if !self.is_leader() {
                    return Ok(()); // applied our own removal
                }
                self.advance_reads();
                self.replicate_to(env.from)
            }
            Message::AppendResponse(r) => {
                let last_plus_one = self.log.last_index().checked_add(1).unwrap_or(Index::MAX);
                let mut progressed = false;
                let mut did_reject = false;
                if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        progressed = true;
                        if r.match_index > 0 {
                            if r.match_index > prog.match_index {
                                prog.match_index = r.match_index;
                            }
                            if let Some(next) = r.match_index.checked_add(1) {
                                if prog.next_index < next {
                                    prog.next_index = next;
                                }
                            }
                        } else if r.reject_index > 0 && r.reject_index > prog.match_index {
                            prog.next_index = r.reject_index.min(last_plus_one);
                            did_reject = true;
                        }
                    }
                }
                if !progressed {
                    return Ok(());
                }
                if r.match_index > 0 {
                    self.advance_commit()?;
                    if !self.is_leader() {
                        return Ok(()); // applied our own removal
                    }
                    self.advance_reads();
                    self.replicate_to(env.from)
                } else if did_reject {
                    self.replicate_to(env.from)
                } else {
                    Ok(())
                }
            }
            Message::ReadResponse(r) => {
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        if r.seq > prog.read_ack {
                            prog.read_ack = r.seq;
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_reads();
                Ok(())
            }
            Message::SnapshotResponse(r) => {
                if !r.ok {
                    return Ok(()); // follower retries via heartbeat probes
                }
                let inflight = if let RoleState::Leader(l) = &mut self.role {
                    l.snapshot_inflight.remove(&env.from)
                } else {
                    None
                };
                let Some(inflight) = inflight else {
                    return Ok(());
                };
                let next_index = inflight.last_index.checked_add(1).ok_or(Error::Overflow)?;
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        prog.match_index = inflight.last_index;
                        prog.next_index = next_index;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_commit()?;
                if !self.is_leader() {
                    return Ok(()); // applied our own removal
                }
                self.advance_reads();
                self.replicate_to(env.from)
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            _ => Ok(()),
        }
    }

    /// Route one client request by role: the leader serves it, a follower
    /// with a known leader forwards it (deduped with a forward window),
    /// everyone else aborts.
    fn on_client_request(
        &mut self,
        reply_to: NodeId,
        id: RequestId,
        request: &Request,
    ) -> Result<()> {
        match self.role_tag() {
            RoleTag::Leader => self.serve_client_request(reply_to, id, request),
            RoleTag::Candidate => {
                self.complete_client(reply_to, id, Response::from_error(ClientError::Abort));
                Ok(())
            }
            RoleTag::Follower => {
                let leader = match &self.role {
                    RoleState::Follower(f) => f.leader,
                    _ => 0,
                };
                if leader == 0 {
                    self.complete_client(reply_to, id, Response::from_error(ClientError::Abort));
                    return Ok(());
                }
                // Relay, not a cache: a retry inside the forward window is
                // presumed in flight and dropped; after the window it is
                // forwarded again.
                let window = i64::from(self.config.client_timeout_ms);
                let within_window = match &self.role {
                    RoleState::Follower(f) => f
                        .forwarded
                        .get(&id)
                        .map(|&sent_ms| self.now_ms.saturating_sub(sent_ms) < window)
                        .unwrap_or(false),
                    _ => false,
                };
                if within_window {
                    self.metrics.requests_deduped += 1;
                    return Ok(());
                }
                let duped = request.clone();
                self.send(
                    leader,
                    Message::ClientRequest(ClientRequestMessage {
                        reply_to: self.id,
                        id,
                        request: duped,
                    }),
                );
                if let RoleState::Follower(f) = &mut self.role {
                    f.forwarded.insert(id, self.now_ms);
                }
                Ok(())
            }
        }
    }

    /// Local (in-process/TCP client port) entrypoint: behaves exactly like a
    /// request received over the network from `LOCAL_CLIENT`.
    pub fn local_client_request(&mut self, id: RequestId, request: &Request) -> Result<()> {
        self.on_client_request(LOCAL_CLIENT, id, request)
    }

    /// Fail a locally-injected request client-visibly (pump-side delivery
    /// failure).
    pub fn abort_client(&mut self, id: RequestId) {
        self.complete_client(LOCAL_CLIENT, id, Response::from_error(ClientError::Abort));
    }

    fn serve_client_request(
        &mut self,
        reply_to: NodeId,
        id: RequestId,
        request: &Request,
    ) -> Result<()> {
        match request.kind {
            RequestKind::Write => match self.propose(&request.command, reply_to, id) {
                Ok(_) => Ok(()),
                Err(Error::RequestInFlight) => {
                    self.respond(reply_to, id, Response::from_error(ClientError::Abort));
                    Ok(())
                }
                Err(e) => Err(e),
            },
            RequestKind::Read => match self.client_read(&request.command, reply_to, id) {
                Ok(()) => Ok(()),
                Err(Error::RequestInFlight) => {
                    self.respond(reply_to, id, Response::from_error(ClientError::Abort));
                    Ok(())
                }
                Err(e) => Err(e),
            },
            RequestKind::Status => {
                let status = Status {
                    leader: self.id,
                    term: self.term,
                    commit_index: self.log.commit_index,
                    applied_index: self.applied_index,
                };
                self.respond(reply_to, id, Response::status(status));
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::{
        load_commit, load_hard_state, load_log_entries, load_snapshot, load_voters, save_commit,
        save_hard_state, save_snapshot, save_voters, write_log_entries,
        Snapshot as PersistSnapshot,
    };
    use crate::store::{encode_get, encode_set, FurnaceStateMachine};
    use crate::types::{Entry, Voter};
    use furnacedb_kv::{MemStore, Write};

    fn mem() -> Arc<MemStore> {
        Arc::new(MemStore::new())
    }

    fn open_test_node(
        id: NodeId,
        peers: &[NodeId],
        cfg: Config,
        store: Arc<MemStore>,
        seed: u64,
        now_ms: i64,
    ) -> Result<(Node, Arc<FurnaceStateMachine>)> {
        let store_dyn: Arc<dyn KvStore> = store;
        let fsm = Arc::new(FurnaceStateMachine::new(store_dyn.clone())?);
        let node = Node::open(id, peers, cfg, fsm.clone(), store_dyn, seed, now_ms)?;
        Ok((node, fsm))
    }

    fn run_until_leader(node: &mut Node, cfg: &Config, now: &mut i64) {
        for _ in 0..200 {
            if node.is_leader() {
                return;
            }
            *now += i64::from(cfg.tick_ms);
            node.tick(*now).unwrap();
        }
        panic!("node {} did not become leader", node.id);
    }

    fn force_leader_with(node: &mut Node, peers: &[NodeId], term: Term) {
        node.term = term;
        let next = node.log.last_index().saturating_add(1);
        let mut progress = HashMap::new();
        for &p in peers {
            progress.insert(
                p,
                PeerProgress {
                    match_index: 0,
                    next_index: next,
                    read_ack: 0,
                },
            );
        }
        node.role = RoleState::Leader(LeaderState {
            progress,
            pending_writes: HashMap::new(),
            pending_reads: Vec::new(),
            snapshot_inflight: HashMap::new(),
            read_seq: 0,
            last_heartbeat_ms: node.now_ms,
        });
    }

    fn push_uvarint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v & 0x7f) as u8 | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    fn snapshot_image(applied: u64, kvs: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&applied.to_le_bytes());
        out.extend_from_slice(&(kvs.len() as u32).to_le_bytes());
        for (k, v) in kvs {
            push_uvarint(&mut out, k.len() as u64);
            out.extend_from_slice(k);
            push_uvarint(&mut out, v.len() as u64);
            out.extend_from_slice(v);
        }
        out
    }

    #[test]
    fn node_open_config_validation() {
        // Default config opens fine.
        let store = mem();
        let (mut node, _fsm) = open_test_node(1, &[], Config::default(), store, 1, 28_777).unwrap();
        node.close();

        type ConfigCase = (&'static str, Box<dyn Fn(&mut Config)>);
        let cases: Vec<ConfigCase> = vec![
            (
                "max<=min",
                Box::new(|c| c.election_timeout_max_ms = c.election_timeout_min_ms),
            ),
            (
                "min<3*heartbeat",
                Box::new(|c| c.election_timeout_min_ms = c.heartbeat_interval_ms * 2),
            ),
            (
                "append budget < command cap",
                Box::new(|c| c.max_append_bytes = c.max_command_bytes - 1),
            ),
            ("snapshot retry zero", Box::new(|c| c.snapshot_retry_ms = 0)),
            ("dedup capacity zero", Box::new(|c| c.dedup_capacity = 0)),
            ("client timeout zero", Box::new(|c| c.client_timeout_ms = 0)),
        ];
        for (name, mutate) in cases {
            let mut cfg = Config::default();
            mutate(&mut cfg);
            let res = open_test_node(1, &[], cfg, mem(), 1, 0);
            assert!(
                matches!(res, Err(Error::InvalidConfig)),
                "{name}: expected InvalidConfig"
            );
        }

        // Peers must exclude self: fail closed, never panic.
        assert_eq!(
            open_test_node(1, &[1], Config::default(), mem(), 1, 0).err(),
            Some(Error::InvalidNode)
        );
    }

    #[test]
    fn node_single_node_write_read_dedup_and_admission() {
        let store = mem();
        let fsm_placeholder =
            Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let cfg = {
            let mut c = Config::for_tests();
            c.max_command_bytes = 1024;
            c
        };
        let fsm = fsm_placeholder;
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node = Node::open(1, &[], cfg.clone(), fsm.clone(), store_dyn, 11, 0).unwrap();
        let mut now = 0i64;
        run_until_leader(&mut node, &cfg, &mut now);
        assert_eq!(node.leader_id(), 1);
        assert!(node.term > 0);

        // Write commits and applies synchronously on a single node.
        let idx = node
            .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
            .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Write);
        let got_idx = Index::from_le_bytes(resps[0].response.data[..8].try_into().unwrap());
        assert_eq!(got_idx, idx);

        // Retry with the same id replays the cached result, appends nothing.
        let last_before = node.log.last_index();
        let idx2 = node
            .propose(&encode_set(b"k2", b"nope"), LOCAL_CLIENT, 1)
            .unwrap();
        assert_eq!(idx2, idx);
        assert_eq!(node.log.last_index(), last_before);
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Write);
        assert!(node.metrics.requests_deduped >= 1);
        assert_eq!(fsm.read(&encode_get(b"k2")).unwrap(), vec![0]);

        // ReadIndex read on a single node is served synchronously.
        node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 2)
            .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 2);
        assert_eq!(resps[0].response.kind, ResponseKind::Read);
        assert_eq!(resps[0].response.data, vec![1, 1, b'v']);
        assert!(node.metrics.reads_served >= 1);

        // Retrying a completed read id replays the cached read result.
        node.client_read(&encode_get(b"other"), LOCAL_CLIENT, 2)
            .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 2);
        assert_eq!(resps[0].response.kind, ResponseKind::Read);
        assert_eq!(resps[0].response.data, vec![1, 1, b'v']);

        // Status request is served immediately with live counters.
        node.local_client_request(
            3,
            &Request {
                kind: RequestKind::Status,
                command: Vec::new(),
            },
        )
        .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Status);
        assert_eq!(resps[0].response.status.leader, 1);
        assert_eq!(resps[0].response.status.term, node.term);
        assert_eq!(resps[0].response.status.applied_index, node.applied_index);

        // Admission: oversized and reserved-prefix commands are rejected
        // loudly with nothing appended.
        let before = node.log.last_index();
        let big = vec![0u8; cfg.max_command_bytes + 1];
        assert_eq!(
            node.propose(&big, LOCAL_CLIENT, 4),
            Err(Error::CommandTooLarge)
        );
        let forged = [RESERVED_CMD_BYTE, 1, 2, 3];
        assert_eq!(
            node.propose(&forged, LOCAL_CLIENT, 5),
            Err(Error::ReservedCommand)
        );
        assert_eq!(node.log.last_index(), before);
    }

    #[test]
    fn node_snapshot_and_restart_recovery() {
        let store = mem();
        let cfg = {
            let mut c = Config::for_tests();
            c.snapshot_threshold = 2;
            c
        };
        let sm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let mut node = Node::open(1, &[], cfg.clone(), sm, store.clone(), 5, 0).unwrap();
        let mut now = 0i64;
        run_until_leader(&mut node, &cfg, &mut now);
        for i in 0..3u8 {
            let key = vec![b'k', b'0' + i];
            let val = vec![b'v', b'0' + i];
            node.propose(&encode_set(&key, &val), LOCAL_CLIENT, 10 + u64::from(i))
                .unwrap();
            let _ = node.take_responses();
        }
        assert!(node.log.base_index > 0, "expected snapshot to advance base");
        let base = node.log.base_index;
        node.close();

        // Reopen against the same store: snapshot base, applied state, and
        // applied index are recovered.
        let fsm2 = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node2 = Node::open(1, &[], cfg, fsm2.clone(), store_dyn, 5, now).unwrap();
        assert_eq!(node2.log.base_index, base);
        assert!(node2.applied_index >= base);
        let got = fsm2.read(&encode_get(b"k2")).unwrap();
        assert_eq!(got, vec![1, 2, b'v', b'2']);
        node2.close();
    }

    #[test]
    fn follower_append_persists_overwritten_suffix() {
        let store = mem();
        let cfg = Config::default();
        let (mut node, _fsm) =
            open_test_node(2, &[1, 3], cfg.clone(), store.clone(), 7, 0).unwrap();
        node.receive(Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![
                    Entry {
                        index: 1,
                        term: 1,
                        command: Some(b"a".to_vec()),
                        conf: None,
                    },
                    Entry {
                        index: 2,
                        term: 1,
                        command: Some(b"b".to_vec()),
                        conf: None,
                    },
                ],
            }),
        });
        node.tick(1).unwrap();
        // New leader 3 in term 2 replaces entry 2 and appends entry 3.
        node.receive(Envelope {
            from: 3,
            to: 2,
            term: 2,
            message: Message::Append(AppendMessage {
                base_index: 1,
                base_term: 1,
                entries: vec![
                    Entry {
                        index: 2,
                        term: 2,
                        command: Some(b"c".to_vec()),
                        conf: None,
                    },
                    Entry {
                        index: 3,
                        term: 2,
                        command: Some(b"d".to_vec()),
                        conf: None,
                    },
                ],
            }),
        });
        node.tick(2).unwrap();
        node.close();

        // Reopen: rewritten entry 2 must be term2:c on disk too.
        let fsm2 = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node2 = Node::open(2, &[1, 3], cfg, fsm2, store_dyn, 7, 2).unwrap();
        let e = node2.log.get(2).unwrap();
        assert_eq!((e.term, e.command.as_deref()), (2, Some(&b"c"[..])));
        let e = node2.log.get(3).unwrap();
        assert_eq!((e.term, e.command.as_deref()), (2, Some(&b"d"[..])));
        let e = node2.log.get(1).unwrap();
        assert_eq!((e.term, e.command.as_deref()), (1, Some(&b"a"[..])));
        node2.close();
    }

    #[test]
    fn follower_append_truncation_persists_tail_deletion() {
        let store = mem();
        let cfg = Config::default();
        let (mut node, _fsm) =
            open_test_node(2, &[1, 3], cfg.clone(), store.clone(), 7, 0).unwrap();
        // Leader 1 term 1 appends [1:a, 2:b, 3:c].
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![
                    Entry {
                        index: 1,
                        term: 1,
                        command: Some(b"a".to_vec()),
                        conf: None,
                    },
                    Entry {
                        index: 2,
                        term: 1,
                        command: Some(b"b".to_vec()),
                        conf: None,
                    },
                    Entry {
                        index: 3,
                        term: 1,
                        command: Some(b"c".to_vec()),
                        conf: None,
                    },
                ],
            }),
        })
        .unwrap();
        // New leader 3 term 2 keeps entry 1, replaces 2, drops 3.
        node.on_message(&Envelope {
            from: 3,
            to: 2,
            term: 2,
            message: Message::Append(AppendMessage {
                base_index: 1,
                base_term: 1,
                entries: vec![Entry {
                    index: 2,
                    term: 2,
                    command: Some(b"B".to_vec()),
                    conf: None,
                }],
            }),
        })
        .unwrap();
        assert_eq!(node.log.last_index(), 2);
        assert!(node.log.get(3).is_none());
        let loaded = load_log_entries(store.as_ref(), 0).unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].term, 2);
        assert_eq!(loaded[1].command.as_deref(), Some(&b"B"[..]));
        node.close();
    }

    #[test]
    fn open_node_restores_commit_and_replays_applied() {
        let store = mem();
        write_log_entries(
            store.as_ref(),
            &[
                Entry {
                    index: 1,
                    term: 1,
                    command: Some(encode_set(b"k", b"v")),
                    conf: None,
                },
                Entry {
                    index: 2,
                    term: 1,
                    command: None,
                    conf: None,
                },
            ],
        )
        .unwrap();
        save_commit(store.as_ref(), 2, 1).unwrap();
        save_hard_state(store.as_ref(), 1, None).unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node = Node::open(1, &[], Config::default(), fsm.clone(), store_dyn, 3, 0).unwrap();
        assert_eq!(node.log.commit_index, 2);
        assert_eq!(node.commit_index, 2);
        assert_eq!(node.applied_index, 2);
        let got = fsm.read(&encode_get(b"k")).unwrap();
        assert_eq!(got, vec![1, 1, b'v']);
        node.close();
    }

    #[test]
    fn append_base_index_zero_rejected_on_compacted_follower() {
        let store = mem();
        let (mut node, _fsm) =
            open_test_node(2, &[], Config::default(), store.clone(), 9, 0).unwrap();
        // Simulate a snapshot-compacted follower (base 10, term 1) receiving
        // a hostile/legacy leader Append with BaseIndex=0 and entry 11.
        node.term = 1;
        node.log.base_index = 10;
        node.log.base_term = 1;
        node.log.commit_index = 10;
        node.applied_index = 10;
        let env = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 11,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }],
            }),
        };
        node.on_message(&env)
            .expect("hostile append returned error instead of rejecting");
        assert!(node.log.entries.is_empty());
        assert_eq!(node.log.last_index(), 10);
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        let Message::AppendResponse(resp) = &out[0].message else {
            panic!("want append rejection, got {:?}", out[0]);
        };
        assert_eq!(resp.match_index, 0);
        assert_eq!(resp.reject_index, 11);

        // A valid append at the compacted base is still accepted.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 10,
                base_term: 1,
                entries: vec![Entry {
                    index: 11,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }],
            }),
        })
        .unwrap();
        let e = node.log.get(11).unwrap();
        assert_eq!(e.command.as_deref(), Some(&b"x"[..]));
        let loaded = load_log_entries(store.as_ref(), 11).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].index, 11);
        node.close();
    }

    #[test]
    fn hostile_append_entries_are_rejected_without_mutation() {
        let store = mem();
        let (mut node, _fsm) = open_test_node(2, &[1, 3], Config::default(), store, 7, 0).unwrap();
        // Mismatched entry index.
        let bad = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 5,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }],
            }),
        };
        assert_eq!(node.on_message(&bad), Err(Error::Corruption));
        assert!(node.log.entries.is_empty());
        assert_eq!(node.log.last_index(), 0);
        // Dual payload arm.
        let both = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: Some(ConfChange {
                        op: ConfOp::Add,
                        node: 4,
                        addr: b"addr".to_vec(),
                    }),
                }],
            }),
        };
        assert_eq!(node.on_message(&both), Err(Error::Corruption));
        assert!(node.log.entries.is_empty());
        // Entry term beyond the current/envelope term.
        let future = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 2,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }],
            }),
        };
        assert_eq!(node.on_message(&future), Err(Error::Corruption));
        assert!(node.log.entries.is_empty());
        // Valid append of entry 1, then term regression in a later batch.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }],
            }),
        })
        .unwrap();
        let regress = Envelope {
            from: 2,
            to: 2,
            term: 2,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![
                    Entry {
                        index: 1,
                        term: 2,
                        command: Some(b"x".to_vec()),
                        conf: None,
                    },
                    Entry {
                        index: 2,
                        term: 1,
                        command: Some(b"y".to_vec()),
                        conf: None,
                    },
                ],
            }),
        };
        assert_eq!(node.on_message(&regress), Err(Error::Corruption));
        assert_eq!(node.log.last_index(), 1);
        assert!(node.log.get(2).is_none());
        node.close();
    }

    #[test]
    fn open_node_rejects_hostile_store_state() {
        // Persisted commit beyond the log end.
        let store = mem();
        write_log_entries(
            store.as_ref(),
            &[Entry {
                index: 1,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        )
        .unwrap();
        save_commit(store.as_ref(), 5, 1).unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        assert_eq!(
            Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
            Some(Error::Corruption)
        );
        // Gap in persisted log.
        let store = mem();
        write_log_entries(
            store.as_ref(),
            &[Entry {
                index: 2,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        )
        .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        assert_eq!(
            Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
            Some(Error::Corruption)
        );
        // Zero-term log row.
        let store = mem();
        store
            .apply(&[Write {
                key: crate::persist::log_key(1),
                value: Some([0u8; 8].to_vec()),
            }])
            .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        assert_eq!(
            Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
            Some(Error::Corruption)
        );
        // Snapshot with nonzero index and zero term.
        let store = mem();
        save_snapshot(
            store.as_ref(),
            &PersistSnapshot {
                last_index: 4,
                last_term: 0,
                data: Vec::new(),
                voters: Vec::new(),
                voters_index: 0,
            },
        )
        .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        assert_eq!(
            Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
            Some(Error::Corruption)
        );
    }

    #[test]
    fn node_election_campaign_vote_and_stepdown_rules() {
        let store = mem();
        let (mut node, _fsm) =
            open_test_node(2, &[1, 3], Config::default(), store.clone(), 7, 0).unwrap();
        node.receive(Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(0).unwrap();
        assert_eq!(node.term, 1);
        assert_eq!(node.voted_for, Some(1));
        assert_eq!(node.role_tag(), RoleTag::Follower);
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].from, 2);
        assert_eq!(out[0].to, 1);
        assert_eq!(out[0].term, 1);
        match &out[0].message {
            Message::CampaignResponse(r) => assert!(r.vote),
            m => panic!("unexpected {:?}", m),
        }
        let hs = load_hard_state(store.as_ref()).unwrap();
        assert_eq!(hs.term, 1);
        assert_eq!(hs.voted_for, Some(1));

        // Same-term competing campaign: deny without changing the vote.
        node.receive(Envelope {
            from: 3,
            to: 2,
            term: 1,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(1).unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::CampaignResponse(r) => assert!(!r.vote),
            m => panic!("unexpected {:?}", m),
        }
        assert_eq!(node.voted_for, Some(1));
        let hs = load_hard_state(store.as_ref()).unwrap();
        assert_eq!(hs.term, 1);
        assert_eq!(hs.voted_for, Some(1));

        // Higher-term campaign resets the vote and grants to the new term.
        node.receive(Envelope {
            from: 1,
            to: 2,
            term: 2,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(2).unwrap();
        assert_eq!(node.term, 2);
        assert_eq!(node.voted_for, Some(1));
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].term, 2);
        match &out[0].message {
            Message::CampaignResponse(r) => assert!(r.vote),
            m => panic!("unexpected {:?}", m),
        }
    }

    #[test]
    fn removed_node_never_votes_or_campaigns() {
        let store = mem();
        save_voters(
            store.as_ref(),
            0,
            &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
        )
        .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node = Node::open(2, &[1, 3], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
        assert!(!node.is_voter());
        assert_eq!(node.cluster_size(), 2);
        assert_eq!(node.majority(), 2);
        node.receive(Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(0).unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::CampaignResponse(r) => assert!(!r.vote),
            m => panic!("unexpected {:?}", m),
        }
        let hs = load_hard_state(store.as_ref()).unwrap();
        assert_eq!(hs.term, 1);
        assert_eq!(hs.voted_for, None);
        node.tick(1000).unwrap();
        assert_eq!(node.role_tag(), RoleTag::Follower);
        assert_eq!(node.metrics.elections_started, 0);
        assert!(node.take_outbox().is_empty());
    }

    #[test]
    fn voter_ignores_campaign_from_removed_node() {
        let store = mem();
        save_voters(
            store.as_ref(),
            0,
            &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
        )
        .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node = Node::open(1, &[3], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
        // Node 2 was removed from the config; its stale higher-term campaign
        // must be ignored (no term bump, no vote, no hard-state write).
        node.receive(Envelope {
            from: 2,
            to: 1,
            term: 9,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(0).unwrap();
        assert_eq!(node.term, 0);
        assert_eq!(node.voted_for, None);
        assert!(node.take_outbox().is_empty());
        let hs = load_hard_state(store.as_ref()).unwrap();
        assert_eq!((hs.term, hs.voted_for), (0, None));
        // A configured voter campaigning in a legitimate new term still wins
        // our vote.
        node.receive(Envelope {
            from: 3,
            to: 1,
            term: 1,
            message: Message::Campaign(CampaignMessage {
                last_index: 0,
                last_term: 0,
            }),
        });
        node.tick(0).unwrap();
        assert_eq!(node.term, 1);
        assert_eq!(node.voted_for, Some(3));
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::CampaignResponse(r) => assert!(r.vote),
            m => panic!("unexpected {:?}", m),
        }
    }

    #[test]
    fn follower_applies_conf_changes_and_persists_voters() {
        let store = mem();
        let (mut node, fsm) =
            open_test_node(2, &[1, 3], Config::default(), store.clone(), 7, 0).unwrap();
        // Append term1 entry 1 = add node 4.
        let add = ConfChange {
            op: ConfOp::Add,
            node: 4,
            addr: b"127.0.0.1:9004".to_vec(),
        };
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: None,
                    conf: Some(add.clone()),
                }],
            }),
        })
        .unwrap();
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 1,
                commit_index: 1,
                read_seq: 0,
            }),
        })
        .unwrap();
        let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![1, 2, 3, 4]);
        assert_eq!(node.peers, vec![1, 3, 4]);
        assert_eq!(node.voters_index, 1);
        assert_eq!(node.log.commit_index, 1);
        assert_eq!(node.applied_index, 1);
        assert_eq!(fsm.get_applied_index(), 0, "conf entries never reach SM");
        let saved = load_voters(store.as_ref()).unwrap().unwrap();
        assert_eq!(saved.voters_index, 1);
        let saved_ids: Vec<NodeId> = saved.voters.iter().map(|v| v.id).collect();
        assert_eq!(saved_ids, vec![1, 2, 3, 4]);
        let commit = load_commit(store.as_ref()).unwrap();
        assert_eq!((commit.index, commit.term), (1, 1));

        // Entry 2 removes node 4.
        let rem = ConfChange {
            op: ConfOp::Remove,
            node: 4,
            addr: Vec::new(),
        };
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 1,
                base_term: 1,
                entries: vec![Entry {
                    index: 2,
                    term: 1,
                    command: None,
                    conf: Some(rem),
                }],
            }),
        })
        .unwrap();
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 2,
                commit_index: 2,
                read_seq: 0,
            }),
        })
        .unwrap();
        let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        assert_eq!(node.peers, vec![1, 3]);
        assert_eq!(node.voters_index, 2);
        assert_eq!(node.applied_index, 2);
        let saved = load_voters(store.as_ref()).unwrap().unwrap();
        assert_eq!(saved.voters_index, 2);
        assert_eq!(saved.voters.len(), 3);

        // Monotonicity guard rejects stale conf entries without mutation.
        node.apply_conf_change(1, &add).unwrap();
        assert_eq!(node.voters_index, 2);
        assert_eq!(node.voters().len(), 3);
        node.close();
    }

    #[test]
    fn node_conf_propose_validation_and_single_step() {
        let store = mem();
        let cfg = Config::for_tests();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node = Node::open(1, &[], cfg.clone(), fsm, store_dyn, 1, 0).unwrap();
        let mut now = 0i64;
        run_until_leader(&mut node, &cfg, &mut now);

        assert_eq!(
            node.propose_conf_change(ConfOp::Add, 0, b"a", LOCAL_CLIENT, 1),
            Err(Error::InvalidNode)
        );
        assert_eq!(
            node.propose_conf_change(ConfOp::Add, 2, &[], LOCAL_CLIENT, 1),
            Err(Error::InvalidNode)
        );
        assert_eq!(
            node.propose_conf_change(
                ConfOp::Add,
                2,
                &vec![b'a'; MAX_CONF_ADDR + 1],
                LOCAL_CLIENT,
                1
            ),
            Err(Error::InvalidNode)
        );
        assert_eq!(
            node.propose_conf_change(ConfOp::Remove, 1, &[], LOCAL_CLIENT, 1),
            Err(Error::LastVoter)
        );
        assert_eq!(
            node.propose_conf_change(ConfOp::Remove, 9, &[], LOCAL_CLIENT, 1),
            Err(Error::NotVoter)
        );

        // Adding a voter commits synchronously on a one-voter cluster.
        let idx = node
            .propose_conf_change(ConfOp::Add, 2, b"127.0.0.1:9002", LOCAL_CLIENT, 2)
            .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Write);
        let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(node.voters_index, idx);
        assert_eq!(
            node.propose_conf_change(ConfOp::Add, 2, b"x", LOCAL_CLIENT, 3),
            Err(Error::AlreadyVoter)
        );
        assert_eq!(
            node.propose_conf_change(ConfOp::Remove, 2, b"x", LOCAL_CLIENT, 3),
            Err(Error::InvalidNode)
        );
        // Adding node 3 stays uncommitted (needs the new majority), and a
        // second in-flight conf change is refused.
        let idx2 = node
            .propose_conf_change(ConfOp::Add, 3, b"127.0.0.1:9003", LOCAL_CLIENT, 4)
            .unwrap();
        assert_eq!(idx2, idx + 1);
        assert_eq!(
            node.propose_conf_change(ConfOp::Add, 4, b"127.0.0.1:9004", LOCAL_CLIENT, 5),
            Err(Error::ConfChangeInFlight)
        );
        assert_eq!(node.voters_index, idx);
        node.close();
    }

    #[test]
    fn node_dedup_inflight_capacity_and_abort_not_cached() {
        let store = mem();
        let cfg = {
            let mut c = Config::for_tests();
            c.dedup_capacity = 1;
            c
        };
        let (mut node, _fsm) = open_test_node(1, &[2, 3], cfg, store.clone(), 1, 0).unwrap();
        force_leader_with(&mut node, &[2, 3], 1);
        let idx = node
            .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
            .unwrap();
        assert_eq!(idx, 1);
        assert!(node.dedup.map.contains_key(&1));
        assert_eq!(
            node.propose(&encode_set(b"k2", b"v2"), LOCAL_CLIENT, 1),
            Err(Error::RequestInFlight)
        );
        assert_eq!(
            node.propose(&encode_set(b"k3", b"v3"), LOCAL_CLIENT, 2),
            Err(Error::TooManyPendingRequests)
        );
        assert_eq!(node.metrics.requests_deduped, 1);

        // Step down in a higher term: pending write aborts client-visibly,
        // and the error is not cached.
        node.on_message(&Envelope {
            from: 2,
            to: 1,
            term: 2,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0,
            }),
        })
        .unwrap();
        assert_eq!(node.role_tag(), RoleTag::Follower);
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Err);
        assert_eq!(resps[0].response.err, ClientError::Abort);
        assert_eq!(node.metrics.client_aborts, 1);
        assert!(!node.dedup.map.contains_key(&1));

        // Retrying the aborted id on a new leader executes fresh again.
        force_leader_with(&mut node, &[2, 3], 3);
        let idx2 = node
            .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
            .unwrap();
        assert_eq!(idx2, 2);
        assert!(node.dedup.map.contains_key(&1));
        node.close();
    }

    #[test]
    fn node_read_index_waits_for_quorum_and_serves_read() {
        let store = mem();
        let cfg = Config::for_tests();
        let (mut node, fsm) = open_test_node(1, &[2, 3], cfg, store.clone(), 1, 0).unwrap();
        force_leader_with(&mut node, &[2, 3], 1);
        node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 9)
            .unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 2);
        for env in &out {
            assert!(matches!(env.message, Message::Read(ReadMessage { seq: 1 })));
        }
        assert!(node.take_responses().is_empty());
        // One follower ack gives a quorum (leader + 1 of 3).
        node.on_message(&Envelope {
            from: 2,
            to: 1,
            term: 1,
            message: Message::ReadResponse(ReadResponseMessage { seq: 1 }),
        })
        .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 9);
        assert_eq!(resps[0].response.kind, ResponseKind::Read);
        assert_eq!(resps[0].response.data, vec![0]);
        assert_eq!(node.metrics.reads_served, 1);
        // The read result came from the FSM, not replicated writes.
        assert_eq!(fsm.get_applied_index(), 0);
        node.close();
    }

    #[test]
    fn node_follower_forwards_client_requests_with_window_and_response() {
        let store = mem();
        let cfg = {
            let mut c = Config::for_tests();
            c.client_timeout_ms = 5;
            c
        };
        let (mut node, _fsm) = open_test_node(2, &[1, 3], cfg, store, 7, 0).unwrap();
        // Establish leader 1 in term 1.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0,
            }),
        })
        .unwrap();
        let _ = node.take_outbox();
        let req = Request {
            kind: RequestKind::Write,
            command: encode_set(b"k", b"v"),
        };
        node.local_client_request(7, &req).unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].from, 2);
        assert_eq!(out[0].to, 1);
        match &out[0].message {
            Message::ClientRequest(c) => {
                assert_eq!(c.reply_to, 2);
                assert_eq!(c.id, 7);
                assert_eq!(c.request.kind, RequestKind::Write);
                assert_eq!(c.request.command, encode_set(b"k", b"v"));
            }
            m => panic!("unexpected {:?}", m),
        }
        // Duplicate inside the forward window is dropped and counted.
        node.local_client_request(7, &req).unwrap();
        assert!(node.take_outbox().is_empty());
        assert_eq!(node.metrics.requests_deduped, 1);
        // Past the window it is forwarded again.
        node.now_ms = 10;
        node.local_client_request(7, &req).unwrap();
        assert_eq!(node.take_outbox().len(), 1);
        // Response routed back from leader completes the local request.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 2,
                id: 7,
                response: Response::read(vec![1, 1, b'v']),
            }),
        })
        .unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 7);
        assert_eq!(resps[0].response.kind, ResponseKind::Read);
        assert_eq!(resps[0].response.data, vec![1, 1, b'v']);
        // Response for an unforwarded id is dropped.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 2,
                id: 999,
                response: Response::read(vec![0]),
            }),
        })
        .unwrap();
        assert!(node.take_responses().is_empty());
        node.close();
    }

    #[test]
    fn open_node_prefers_persisted_voters_over_args() {
        let store = mem();
        save_voters(
            store.as_ref(),
            3,
            &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
        )
        .unwrap();
        let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
        let store_dyn: Arc<dyn KvStore> = store.clone();
        let mut node =
            Node::open(2, &[1, 3, 4], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
        let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![1, 3]);
        assert_eq!(node.voters_index, 3);
        assert!(!node.is_voter());
        assert_eq!(node.peers, vec![1, 3]);
        node.close();
    }

    #[test]
    fn leader_sends_snapshot_with_retry_backoff_and_advances_progress() {
        let store = mem();
        let img = snapshot_image(10, &[(b"k", b"v")]);
        save_snapshot(
            store.as_ref(),
            &PersistSnapshot {
                last_index: 10,
                last_term: 2,
                data: img.clone(),
                voters: vec![Voter::new(1, b"1".to_vec()), Voter::new(2, b"2".to_vec())],
                voters_index: 7,
            },
        )
        .unwrap();
        let cfg = Config::for_tests();
        let (mut node, _fsm) = open_test_node(1, &[2], cfg.clone(), store.clone(), 1, 0).unwrap();
        assert_eq!(node.log.base_index, 10);
        assert_eq!(node.log.base_term, 2);
        force_leader_with(&mut node, &[2], 2);
        // Simulate a follower far behind the compacted prefix.
        if let RoleState::Leader(l) = &mut node.role {
            l.progress.get_mut(&2).unwrap().next_index = 5;
        }
        node.replicate_to(2).unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::Snapshot(s) => {
                assert_eq!(s.last_index, 10);
                assert_eq!(s.last_term, 2);
                assert_eq!(s.data, img);
                assert_eq!(s.voters.len(), 2);
                assert_eq!(s.voters_index, 7);
            }
            m => panic!("unexpected {:?}", m),
        }
        assert_eq!(node.metrics.snapshots_sent, 1);
        // Inflight within retry window is not resent.
        node.replicate_to(2).unwrap();
        assert!(node.take_outbox().is_empty());
        // Past retry window it is resent.
        node.now_ms = i64::from(cfg.snapshot_retry_ms);
        node.replicate_to(2).unwrap();
        assert_eq!(node.take_outbox().len(), 1);
        assert_eq!(node.metrics.snapshots_sent, 2);
        // SnapshotResponse advances match/next and clears inflight.
        node.on_message(&Envelope {
            from: 2,
            to: 1,
            term: 2,
            message: Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
        })
        .unwrap();
        let progress = match &node.role {
            RoleState::Leader(l) => *l.progress.get(&2).unwrap(),
            _ => panic!("not leader"),
        };
        assert_eq!(progress.match_index, 10);
        assert_eq!(progress.next_index, 11);
        assert!(node.log.commit_index >= 10);
        node.replicate_to(2).unwrap();
        assert!(node.take_outbox().is_empty());
        node.close();
    }

    #[test]
    fn node_without_leader_aborts_client_requests() {
        let store = mem();
        let (mut node, _fsm) =
            open_test_node(2, &[1, 3], Config::for_tests(), store, 7, 0).unwrap();
        let req = Request {
            kind: RequestKind::Read,
            command: encode_get(b"k"),
        };
        node.local_client_request(3, &req).unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].response.kind, ResponseKind::Err);
        assert_eq!(resps[0].response.err, ClientError::Abort);
        node.abort_client(4);
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 4);
        assert_eq!(resps[0].response.err, ClientError::Abort);
    }

    #[test]
    fn snapshot_install_discards_stale_persisted_suffix() {
        let store = mem();
        let (mut node, _fsm) =
            open_test_node(2, &[1, 3], Config::for_tests(), store.clone(), 7, 0).unwrap();
        // Establish term 1 leadership contact so the snapshot is accepted.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0,
            }),
        })
        .unwrap();
        let _ = node.take_outbox();
        // Follower has an uncommitted suffix persisted beyond the incoming
        // snapshot's last index.
        let entries: Vec<Entry> = (1..=9)
            .map(|i| Entry {
                index: i,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            })
            .collect();
        node.log.splice(1, &entries).unwrap();
        write_log_entries(store.as_ref(), &node.log.entries).unwrap();
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 5,
                last_term: 1,
                data: snapshot_image(5, &[]),
                voters: Vec::new(),
                voters_index: 0,
            }),
        })
        .unwrap();
        assert_eq!(node.log.base_index, 5);
        assert!(node.log.entries.is_empty());
        assert!(
            load_log_entries(store.as_ref(), 1).unwrap().is_empty(),
            "stale suffix rows must be deleted from the store"
        );
        // Reopening must not resurrect rows 6..=9 as phantom log entries.
        drop(node);
        let (reopened, _fsm) =
            open_test_node(2, &[1, 3], Config::for_tests(), store, 7, 0).unwrap();
        assert_eq!(reopened.log.base_index, 5);
        assert_eq!(reopened.log.last_index(), 5);
        assert!(reopened.log.entries.is_empty());
        assert_eq!(reopened.applied_index, 5);
    }

    #[test]
    fn node_installs_follower_snapshot_and_adopts_voters() {
        let store = mem();
        let (mut node, fsm) =
            open_test_node(2, &[1, 3], Config::for_tests(), store.clone(), 7, 0).unwrap();
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0,
            }),
        })
        .unwrap();
        let _ = node.take_outbox();
        let img = snapshot_image(5, &[(b"a", b"1")]);
        let voters = vec![
            Voter::new(1, b"1".to_vec()),
            Voter::new(2, b"2".to_vec()),
            Voter::new(4, b"4".to_vec()),
        ];
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 5,
                last_term: 1,
                data: img.clone(),
                voters,
                voters_index: 5,
            }),
        })
        .unwrap();
        assert_eq!(node.log.base_index, 5);
        assert_eq!(node.log.base_term, 1);
        assert!(node.log.entries.is_empty());
        assert_eq!(node.log.commit_index, 5);
        assert_eq!(node.applied_index, 5);
        assert_eq!(node.voters_index, 5);
        let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![1, 2, 4]);
        assert_eq!(node.peers, vec![1, 4]);
        assert_eq!(fsm.get_applied_index(), 5);
        assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::SnapshotResponse(r) => assert!(r.ok),
            m => panic!("unexpected {:?}", m),
        }
        let commit = load_commit(store.as_ref()).unwrap();
        assert_eq!((commit.index, commit.term), (5, 1));
        let saved_snap = load_snapshot(store.as_ref()).unwrap().unwrap();
        assert_eq!(saved_snap.last_index, 5);
        assert_eq!(saved_snap.data, img);
        assert!(saved_snap.voters.is_empty());
        let saved_voters = load_voters(store.as_ref()).unwrap().unwrap();
        assert_eq!(saved_voters.voters_index, 5);
        let saved_ids: Vec<NodeId> = saved_voters.voters.iter().map(|v| v.id).collect();
        assert_eq!(saved_ids, vec![1, 2, 4]);

        // Duplicate/older snapshot acknowledges OK without reinstalling.
        let installed = node.metrics.snapshots_installed;
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 5,
                last_term: 1,
                data: snapshot_image(5, &[(b"a", b"999")]),
                voters: Vec::new(),
                voters_index: 0,
            }),
        })
        .unwrap();
        assert_eq!(node.metrics.snapshots_installed, installed);
        assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::SnapshotResponse(r) => assert!(r.ok),
            m => panic!("unexpected {:?}", m),
        }
        node.close();
    }

    #[test]
    fn node_heartbeat_commit_applies_entries() {
        let store = mem();
        let cfg = Config::for_tests();
        let (mut node, fsm) = open_test_node(2, &[1, 3], cfg, store, 7, 0).unwrap();
        // Heartbeat from leader 1 first (empty log, commit 0).
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0,
            }),
        })
        .unwrap();
        assert_eq!(node.leader_id(), 1);
        let _ = node.take_outbox();
        // Append entry 1, then heartbeat advancing commit to 1.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: Some(encode_set(b"k", b"v")),
                    conf: None,
                }],
            }),
        })
        .unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::AppendResponse(r) => {
                assert_eq!(r.match_index, 1);
                assert_eq!(r.reject_index, 0);
            }
            m => panic!("unexpected {:?}", m),
        }
        assert_eq!(node.applied_index, 0);
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 1,
                commit_index: 1,
                read_seq: 0,
            }),
        })
        .unwrap();
        assert_eq!(node.log.commit_index, 1);
        assert_eq!(node.applied_index, 1);
        assert_eq!(fsm.get_applied_index(), 1);
        assert_eq!(fsm.read(&encode_get(b"k")).unwrap(), vec![1, 1, b'v']);
        let out = node.take_outbox();
        match &out[0].message {
            Message::HeartbeatResponse(r) => {
                assert_eq!(r.match_index, 1);
                assert_eq!(r.read_seq, 0);
            }
            m => panic!("unexpected {:?}", m),
        }
        // Follower confirms read requests only from its known leader.
        node.on_message(&Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Read(ReadMessage { seq: 7 }),
        })
        .unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 1);
        match &out[0].message {
            Message::ReadResponse(r) => assert_eq!(r.seq, 7),
            m => panic!("unexpected {:?}", m),
        }
        node.on_message(&Envelope {
            from: 3,
            to: 2,
            term: 1,
            message: Message::Read(ReadMessage { seq: 8 }),
        })
        .unwrap();
        assert!(node.take_outbox().is_empty());
        node.close();
    }

    #[test]
    fn leader_heartbeat_tick_broadcasts() {
        let store = mem();
        let cfg = {
            let mut c = Config::for_tests();
            c.heartbeat_interval_ms = 10;
            c
        };
        let (mut node, _fsm) = open_test_node(1, &[2, 3], cfg.clone(), store, 1, 0).unwrap();
        force_leader_with(&mut node, &[2, 3], 1);
        node.tick(9).unwrap();
        assert!(node.take_outbox().is_empty());
        node.tick(10).unwrap();
        let out = node.take_outbox();
        assert_eq!(out.len(), 2);
        for env in out {
            assert!(matches!(
                env.message,
                Message::Heartbeat(HeartbeatMessage {
                    last_index: 0,
                    commit_index: 0,
                    read_seq: 0
                })
            ));
        }
        assert_eq!(node.metrics.heartbeats_sent, 2);
        node.close();
    }
}
