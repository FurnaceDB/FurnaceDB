//! Raft node state machine (toydb `raft/node.rs` + `mod.rs` driver analogue).
//!
//! Roles, elections, replication, commit/apply, ReadIndex reads, snapshots.
//! Transport-agnostic: messages flow through `inbox`/`outbox` lists drained
//! by the harness (`raft_cluster.zig`); timing is tick-based, mirroring
//! toydb (`heartbeat` every 4 ticks, elections every 10..20 ticks).
//!
//! Deltas vs toydb, all documented at use sites:
//! * Same-term leader *claims* (heartbeat/append/snapshot) step us down
//!   instead of panicking; same-term campaigns are fast-denied (leaders and
//!   candidates already voted for themselves and cannot grant another).
//! * Client requests carry `reply_to` for direct response routing.
//! * Snapshots exist (toydb has none): install/serve/compact the log.
//! * State-machine apply errors advance `applied` and reply `abort`
//!   (deterministic machines must be infallible; ours is).
//!
//! Ownership: envelopes in flight belong to whoever holds them; handlers
//! borrow and must dupe anything retained. Responses accumulate in
//! `responses` until the harness drains them.
//!
//! # 为什么把 Raft 核心抽成与传输无关的 Node
//!
//! Raft 的安全性完全依赖"单个节点按规章推进 term/vote/log/commit"。
//! 如果把网络、时钟、持久化揉进 Node，同一份逻辑就要写两遍：一遍
//! 给确定性模拟器、一遍给真实 socket，两轨 inevitably 漂移，"测试绿
//! 了生产挂"。Node 只通过 `inbox`/`outbox` 交换 `Envelope`，时钟只
//! 读外部传入的 `now_ms`，持久化只经 `store` 句柄，因此同一份代码
//! 同时跑在 `raft_cluster`（确定性）与 `raft_net`（真实 TCP）上，崩溃
//! 恢复、成员变更、快照都能在内存里单步调试。传输只是"搬运字节"，
//! 永远不能替 Node 做决定。
//!
//! # 比喻
//!
//! 像一个自治的"选民登记处 + 抄书员"：Node 是单个公务员，不直接
//! 打电话，所有公文进 inbox/outbox；时钟由外部发号施令；它只按规章
//! 更新登记簿（term/vote/log）与档案（store）。网络、磁盘、线程都是
//! 它的"外部办事员"，不参与决策。
//!
//! # 明确不做
//!
//! - 不拥有网络/线程/时钟：不 listen、不 dial、不 sleep；pump/tick
//!   由外层驱动，Node 只响应。
//! - 不直接理解 SQL/KV 语义：状态机通过 `StateMachine` vtable 注入，
//!   Node 只推进 `commit_index`/`applied_index`。
//! - 不做多 Raft group / 动态分片：一个 Node = 一个复制组。
//! - 不保证客户端 exactly-once 跨领导切换：dedup 缓存是 leader-local
//!   内存，failover 后重试可能重复 apply（已文档化，非隐藏）。
//! - 不在 Node 内做认证/TLS/加密。
//!
//! # 不变量
//!
//! - `term` 单调不减；`voted_for` 仅对当前 term 有效；同一 term 至多
//!   投一票。
//! - log entries 从 `base_index + 1` 起连续；committed 前缀永不截断/
//!   覆盖；term 非递减。
//! - `commit_index <= lastIndex()`；`applied_index <= commit_index`
//!   （snapshot 安装瞬间除外，随后立刻对齐）。
//! - 任一时刻 `role` 只能是 follower/candidate/leader 之一；leader 只
//!   在当前 voter 集合内。
//! - majority 基于 `voter_addrs`，removed 节点不计入；removed 节点
//!   永不 campaign、永不投票。
//! - `now_ms` 单调由调用方保证；所有 deadline 比较仅用 `now_ms`。
//! - `inbox`/`outbox`/`responses` 的所有权：Envelope 在飞行中属于持有
//!   者；handler 借用，保留必须 dupe。
//!
//! # 布局 (ASCII)
//!
//!    Node (内存态)
//!    +------------------+----------------------------------+
//!    | 身份/配置        | id, peers[], voter_addrs,        |
//!    |                  | voters_index, config              |
//!    | 角色 (tagged)    | follower | candidate | leader     |
//!    | term / vote      | term, voted_for                  |
//!    | 日志             | base_index, base_term,           |
//!    |                  | entries[], commit_index          |
//!    | applied_index    |                                  |
//!    | 时钟             | now_ms, rng                      |
//!    | 传输胶水         | inbox[], outbox[], responses[]   |
//!    | 状态机/持久化    | sm (vtable), store (borrowed)    |
//!    | metrics          | RaftMetrics                      |
//!    +------------------+----------------------------------+
//!
//!    Durable (经 store): term, voted_for, log entries, commit_index,
//!    snapshot (last_index/last_term/data/voters), voters table.
//!
//!    Role = union(enum) { follower, candidate, leader } —— 类型层就
//!    排除"同时是 candidate 和 leader"的非法组合。

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const rlog = @import("raft_log.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const util = @import("../kv/util.zig");

pub const NodeID = types.NodeID;
pub const Term = types.Term;
pub const Index = types.Index;
pub const ReadSequence = types.ReadSequence;
pub const RequestID = types.RequestID;
pub const Entry = types.Entry;
pub const Envelope = message.Envelope;
pub const Message = message.Message;
pub const Request = message.Request;
pub const Response = message.Response;
pub const ClientResponse = message.ClientResponse;
pub const RaftLog = rlog.RaftLog;

pub const Config = struct {
    /// All timeouts are WALL-CLOCK MILLISECONDS (not ticks): the node
    /// compares them against the `now_ms` passed to every `tick()` call.
    /// The simulator passes a logical clock (deterministic); the TCP driver
    /// passes wall time. Production must pump at least every `tick_ms`
    /// (see below) or timeouts effectively stretch by the pump gap.
    election_timeout_min_ms: u32 = 150,
    election_timeout_max_ms: u32 = 300, // exclusive upper bound
    heartbeat_interval_ms: u32 = 30,
    /// Logical step per simulator tick AND the maximum production pump
    /// interval: pump slower than this and every deadline slips by the
    /// difference (liveness degrades, safety never does — Raft timeouts
    /// are liveness-only).
    tick_ms: u32 = 10,
    max_append_entries: usize = 100,
    /// Auto-snapshot once entries beyond the snapshot reach this; 0 disables.
    snapshot_threshold: usize = 1024,
    /// Re-send cadence for a snapshot whose response never arrived (a
    /// dropped image would otherwise wedge the lagging peer forever: the
    /// inflight marker only clears on a response). Receivers treat a
    /// duplicate install as idempotent (already-covered snapshots ack
    /// immediately). Must be positive.
    snapshot_retry_ms: u32 = 30000,
    /// Client-request dedup cache size (FIFO): retries carrying a known
    /// RequestID are answered from the cache instead of being applied
    /// twice. Bounds memory; eviction skips in-flight entries. Must be
    /// positive and comfortably larger than concurrent in-flight requests.
    dedup_capacity: usize = 4096,
    /// TCP client-port: how long a connection handler waits for the pump to
    /// produce an answer before replying abort (the client retries with the
    /// same id; dedup makes that safe). Transport knob, lives here like the
    /// send-queue caps. Must be positive.
    client_timeout_ms: u32 = 10000,
    /// Largest single client command admitted (loud `error.CommandTooLarge`
    /// at propose time). Must fit comfortably inside one transport frame
    /// with envelope overhead; batches of commands are separately bounded
    /// below, so this only caps the atomic unit.
    max_command_bytes: usize = 8 << 20,
    /// Byte budget per AppendEntries message (on top of the count cap).
    /// Without it, 100 large-but-legal commands encode past the 64MB frame
    /// cap, fail transport encode, and get retried forever — the follower
    /// stalls and the commit never advances. Splitting is by whole entries
    /// (never torn), always sending at least one to guarantee progress.
    /// Must be >= max_command_bytes (validated at open).
    max_append_bytes: usize = 32 << 20,
    /// Per-peer send-queue depth (envelopes). The pump never blocks on a
    /// socket: it encodes and enqueues, a per-peer sender thread drains.
    /// Full queues drop OLDEST first (Raft-tolerant: newer appends
    /// supersede, heartbeats are periodic) and count `Peer.dropped`.
    send_queue_items: usize = 1024,
    /// Per-peer send-queue byte cap (same drop-oldest policy). Always keeps
    /// at least one envelope (a single snapshot image may exceed the cap;
    /// it still ships — transiently).
    send_queue_bytes: usize = 64 << 20,
};

/// State machine boundary (vtable style, like `Comparer`).
/// `anyerror` is honest here: failure modes are implementor-defined.
/// Apply must be deterministic; on error the entry still counts as applied
/// (toydb semantics) and the client gets an `abort` reply.
pub const StateMachine = struct {
    ctx: ?*anyopaque,
    getAppliedIndex: *const fn (?*anyopaque) Index,
    apply: *const fn (?*anyopaque, *const Entry) anyerror![]u8,
    read: *const fn (?*anyopaque, []const u8) anyerror![]u8,
    takeSnapshot: *const fn (?*anyopaque, std.mem.Allocator) anyerror![]u8,
    installSnapshot: *const fn (?*anyopaque, []const u8) anyerror!void,
};

const Follower = struct {
    leader: ?NodeID,
    /// Wall-clock deadline for the next election start (redrawn on every
    /// heartbeat/vote/role change). Compared against `Node.now_ms`.
    election_deadline_ms: i64,
    /// Locally-injected requests forwarded to the leader: id -> the ms of
    /// the last forward. Doubles as the abort set and as the re-forward
    /// window (a retry inside `client_timeout_ms` is presumed in flight;
    /// after that the forward may have been lost, so it is sent again —
    /// the leader's dedup is the only authority on applied-or-not).
    forwarded: std.AutoHashMapUnmanaged(RequestID, i64),
};

const Candidate = struct {
    votes: std.AutoHashMapUnmanaged(NodeID, void),
    /// Wall-clock deadline for the next election retry.
    election_deadline_ms: i64,
};

const Progress = struct {
    match_index: Index,
    next_index: Index,
    read_ack: ReadSequence,
};

const PendingWrite = struct {
    reply_to: NodeID,
    id: RequestID,
};

const PendingRead = struct {
    seq: ReadSequence,
    reply_to: NodeID,
    id: RequestID,
    command: []u8, // owned
};

/// One dedup cache slot: a request still executing, or its final outcome
/// (owned response, replayed to retries).
const DedupEntry = union(enum) {
    in_flight,
    done: Response,
};

/// Bounded FIFO cache of client-request outcomes. In-flight duplicate
/// retries are DROPPED (the original completion answers the requester);
/// completed ones are replayed byte-identically to retries. Eviction skips
/// in-flight entries — evicting one would let a late retry re-apply.
/// Leader-local, in-memory: a leadership change loses the cache, so a
/// retry that spans a failover may still apply twice. Replicated client
/// sessions (the full fix) are a follow-up; see the design note.
const Dedup = struct {
    map: std.AutoHashMapUnmanaged(RequestID, DedupEntry) = .empty,
    order: std.ArrayListUnmanaged(RequestID) = .empty, // insertion order
    capacity: usize = 0,

    fn deinit(self: *Dedup, gpa: std.mem.Allocator) void {
        var it = self.map.valueIterator();
        while (it.next()) |e| switch (e.*) {
            .in_flight => {},
            .done => |*r| r.deinit(gpa),
        };
        self.map.deinit(gpa);
        self.order.deinit(gpa);
        self.* = undefined;
    }
};

/// Classification of an incoming client request id (see Node.dedupBegin).
const DedupOutcome = union(enum) {
    fresh,
    in_flight,
    done: Response, // owned by the caller
};

/// In-flight snapshot bookkeeping for one peer: the image's last index
/// (what match advances to on ack) and when it was sent (retry cadence).
const SnapshotInflight = struct {
    last_index: Index,
    sent_ms: i64,
};

const Leader = struct {
    progress: std.AutoHashMapUnmanaged(NodeID, Progress),
    pending_writes: std.AutoHashMapUnmanaged(Index, PendingWrite),
    pending_reads: std.ArrayList(PendingRead),
    snapshot_inflight: std.AutoHashMapUnmanaged(NodeID, SnapshotInflight),
    read_seq: ReadSequence,
    /// Wall-clock ms of the last heartbeat broadcast.
    last_heartbeat_ms: i64,
};

/// Cumulative per-node Raft counters (best-effort observability, like
/// Pebble's `Metrics` next to the engine). Survives role changes; resets on
/// restart (only durable state is term/vote/log/commit/snapshot).
pub const RaftMetrics = struct {
    elections_started: u64 = 0,
    elections_won: u64 = 0,
    heartbeats_sent: u64 = 0,
    appends_sent: u64 = 0,
    snapshots_sent: u64 = 0,
    snapshots_installed: u64 = 0,
    entries_applied: u64 = 0,
    reads_served: u64 = 0,
    client_aborts: u64 = 0,
    requests_deduped: u64 = 0,

    /// Accumulate this node's counters into `acc` (sum, not replace).
    /// Why: cluster-level observability needs summed counters across nodes;
    /// addInto keeps the aggregation site explicit and avoids double-counting
    /// by making the accumulator mutation visible.
    /// Contract: `acc` is mutated in place; `self` unchanged. Never fails.
    /// Interaction: called by `Cluster.raftMetrics` / NetCluster equivalents
    /// over live nodes; killed nodes' counters are dropped (not summed).
    pub fn addInto(self: *const RaftMetrics, acc: *RaftMetrics) void {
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
};

pub const RoleTag = enum { follower, candidate, leader };

/// Tagged role: at most one of follower/candidate/leader at any time.
pub const Role = union(enum) {
    follower: Follower,
    candidate: Candidate,
    leader: Leader,
};

/// One Raft node: term/vote/log/role state machine plus borrowed
/// persistence and state-machine handles. Transport-agnostic.
pub const Node = struct {
    allocator: std.mem.Allocator,
    id: NodeID,
    peers: []NodeID, // owned, excludes self; rebuilt from voter_addrs on conf apply
    /// Voter id -> dial address (owned values, opaque `ip:port` text for
    /// the driver). Includes self (with an empty address — the node never
    /// dials itself) while a voter; self-removal drops the self entry.
    /// Single source of truth for membership: `peers` and `isVoter`
    /// derive from this table, never the reverse.
    voter_addrs: std.AutoHashMapUnmanaged(NodeID, []u8) = .empty,
    /// Log index that produced the current voter set (0 = initial/static).
    /// Carried on snapshots so reinstalling followers adopt config newer
    /// than their compacted-away conf entries.
    voters_index: Index = 0,
    /// Client-request dedup cache (see Dedup). Lives outside the role:
    /// a follower forwarding requests needs it too, and completions may
    /// arrive after a role change.
    dedup: Dedup = .{},
    config: Config,
    role: Role,
    term: Term,
    voted_for: ?NodeID,
    log: RaftLog,
    commit_index: Index,
    applied_index: Index,
    rng: u64,
    /// Current time in ms, set by every `tick()` before any work. Message
    /// handlers read this instead of taking their own clock: one timestamp
    /// per tick keeps decisions within a tick consistent.
    now_ms: i64,
    inbox: std.ArrayList(Envelope),
    outbox: std.ArrayList(Envelope),
    responses: std.ArrayList(ClientResponse),
    sm: StateMachine,
    store: kv_mod.KvStore, // borrowed persistence handle; owner closes the backend
    metrics: RaftMetrics,

    /// Open a node, recovering durable state (term/vote/log/commit/snapshot).
    /// `peers` must exclude `id`. `now_ms` seeds the initial election
    /// deadline (simulator logical clock, wall clock on TCP). The backend
    /// and state machine stay owned by the caller; `close` frees only
    /// node-internal state. Production passes `kv.fromDb(db)`; tests can
    /// pass a memory store.
    pub fn open(
        allocator: std.mem.Allocator,
        id: NodeID,
        peers: []const NodeID,
        config: Config,
        sm: StateMachine,
        store: kv_mod.KvStore,
        seed: u64,
        now_ms: i64,
    ) !*Node {
        for (peers) |p| std.debug.assert(p != id);
        // Operator-facing validation is loud (not assert): a bad timing or
        // size config must fail at startup, never stall at runtime. Timing
        // rule: several heartbeats must fit inside the shortest election
        // timeout, or followers campaign mid-leadership (see Config).
        if (config.election_timeout_max_ms <= config.election_timeout_min_ms) return error.InvalidConfig;
        if (config.election_timeout_min_ms < 3 * config.heartbeat_interval_ms) return error.InvalidConfig;
        // A byte budget smaller than one max-size command could never make
        // progress (every batch would exceed it); fail the operator loudly
        // instead of stalling replication at runtime.
        if (config.max_append_bytes < config.max_command_bytes) return error.InvalidConfig;
        if (config.snapshot_retry_ms == 0) return error.InvalidConfig;
        if (config.dedup_capacity == 0) return error.InvalidConfig;
        if (config.client_timeout_ms == 0) return error.InvalidConfig;
        const self = try allocator.create(Node);
        errdefer allocator.destroy(self);
        // Membership sources, in precedence order:
        // 1. persisted voters (a restart after conf changes resumes the
        //    CURRENT set — regressing to boot-time args would fork the
        //    cluster, so persisted wins silently-but-loudly (documented));
        // 2. static open args (fresh cluster).
        // Ownership: maddrs/mpeers locals own until the literal moves them
        // into self; their errdefers are the post-move cleanup on error
        // paths (self is destroyed raw there) — exactly-once by construction.
        var maddrs = std.AutoHashMapUnmanaged(NodeID, []u8){};
        errdefer {
            var mit = maddrs.iterator();
            while (mit.next()) |kv| allocator.free(kv.value_ptr.*);
            maddrs.deinit(allocator);
        }
        var mpeers: std.ArrayList(NodeID) = .empty;
        errdefer mpeers.deinit(allocator);
        var init_voters_index: Index = 0;
        if (try persist.loadVoters(store, allocator)) |vs| {
            defer persist.freeVoters(allocator, vs.voters);
            init_voters_index = vs.voters_index;
            for (vs.voters) |*v| {
                // Duplicate ids in hostile data: first wins (rebuilds from
                // map keys self-heal the set everywhere downstream).
                if (!maddrs.contains(v.id)) {
                    try maddrs.put(allocator, v.id, try allocator.dupe(u8, v.addr));
                }
            }
        } else {
            try maddrs.put(allocator, id, try allocator.dupe(u8, ""));
            for (peers) |p| {
                if (!maddrs.contains(p)) try maddrs.put(allocator, p, try allocator.dupe(u8, ""));
            }
        }
        var ait = maddrs.keyIterator();
        while (ait.next()) |pid| {
            if (pid.* == id) continue;
            try mpeers.append(allocator, pid.*);
        }
        std.mem.sort(NodeID, mpeers.items, {}, struct {
            fn lt(_: void, a: NodeID, b: NodeID) bool {
                return a < b;
            }
        }.lt);
        self.* = .{
            .allocator = allocator,
            .id = id,
            .peers = try mpeers.toOwnedSlice(allocator),
            .voter_addrs = maddrs,
            .voters_index = init_voters_index,
            .dedup = .{ .capacity = config.dedup_capacity },
            .config = config,
            .role = undefined,
            .term = 0,
            .voted_for = null,
            .log = RaftLog.init(allocator),
            .commit_index = 0,
            .applied_index = 0,
            // NOTE: never fold the seed (e.g. `| 1`): adjacent seeds must
            // yield distinct streams or elections lockstep forever.
            .rng = if (seed == 0) 0x9E3779B97F4A7C15 else seed,
            .now_ms = now_ms,
            .inbox = .empty,
            .outbox = .empty,
            .responses = .empty,
            .sm = sm,
            .store = store,
            .metrics = .{},
        };
        // Recover durable state.
        const hs = try persist.loadHardState(store, allocator);
        self.term = hs.term;
        self.voted_for = hs.voted_for;
        if (try persist.loadSnapshot(store, allocator)) |snap| {
            defer {
                var s = snap;
                s.deinit(allocator);
            }
            self.log.base_index = snap.last_index;
            self.log.base_term = snap.last_term;
        }
        var loaded = try persist.loadLogEntries(store, allocator, self.log.base_index + 1);
        defer {
            for (loaded.items) |*e| e.deinit(allocator);
            loaded.deinit(allocator);
        }
        errdefer self.log.deinit();
        for (loaded.items) |*e| {
            // Deep clone (conf included): a command-only copy dropped
            // replayed membership entries on restart — leaving the node on
            // a stale config while also leaking the decoded conf.
            var cloned = try e.clone(allocator);
            errdefer cloned.deinit(allocator);
            try self.log.entries.append(allocator, cloned);
        }
        const commit = try persist.loadCommit(store, allocator);
        const last = self.log.lastIndex();
        std.debug.assert(commit.index <= @max(last, self.log.base_index));
        self.commit_index = @min(commit.index, last);
        const sm_applied = sm.getAppliedIndex(sm.ctx);
        self.applied_index = @max(sm_applied, self.log.base_index);
        self.role = .{
            .follower = .{
                .leader = null,
                .election_deadline_ms = 0, // drawn below, relative to now_ms
                .forwarded = .empty,
            },
        };
        self.resetElectionTimer();
        return self;
    }

    /// Release inbox/outbox/responses and owned node state, then poison self.
    /// Why: Node owns queued envelopes and dupe'd voter addresses; close is
    /// the single release path and must free them to avoid leaks on restart/
    /// teardown. Persistence (store) is borrowed and closed by the owner.
    /// Contract: after close `self` is undefined; must not be reused.
    /// Interaction: frees Envelopes via `raft_message.Envelope.deinit`; does
    /// not close the borrowed KvStore or state machine (owner's job).
    pub fn close(self: *Node) void {
        for (self.inbox.items) |*e| e.deinit(self.allocator);
        self.inbox.deinit(self.allocator);
        for (self.outbox.items) |*e| e.deinit(self.allocator);
        self.outbox.deinit(self.allocator);
        for (self.responses.items) |*r| r.deinit(self.allocator);
        self.responses.deinit(self.allocator);
        self.deinitRole();
        self.log.deinit();
        self.allocator.free(self.peers);
        var ait = self.voter_addrs.iterator();
        while (ait.next()) |kv| self.allocator.free(kv.value_ptr.*);
        self.voter_addrs.deinit(self.allocator);
        self.dedup.deinit(self.allocator);
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    /// Current voter set including self (fully owned: every addr duped).
    pub fn voters(self: *const Node, gpa: std.mem.Allocator) ![]types.Voter {
        var out: std.ArrayList(types.Voter) = .empty;
        errdefer {
            for (out.items) |*v| v.deinit(gpa);
            out.deinit(gpa);
        }
        var it = self.voter_addrs.iterator();
        while (it.next()) |kv| {
            try out.append(gpa, .{ .id = kv.key_ptr.*, .addr = try gpa.dupe(u8, kv.value_ptr.*) });
        }
        std.mem.sort(types.Voter, out.items, {}, struct {
            fn lt(_: void, a: types.Voter, b: types.Voter) bool {
                return a.id < b.id;
            }
        }.lt);
        return out.toOwnedSlice(gpa);
    }

    /// Free a voter slice produced by `voters()` (deinits each addr, then
    /// frees the backing array).
    /// Why: `voters()` dupes every address, so the caller must release via
    /// this helper to avoid leaking; centralizing avoids mismatched free.
    /// Contract: `vs` must come from `voters()` (or null slice); after call
    /// the slice is invalid. No errors.
    /// Interaction: counterpart to `Node.voters`; used by cluster wrappers.
    pub fn freeVoters(gpa: std.mem.Allocator, vs: []types.Voter) void {
        for (vs) |*v| v.deinit(gpa);
        gpa.free(vs);
    }

    /// Classify an incoming client request id.
    /// - `.fresh`: no entry existed; an in-flight marker is inserted and the
    ///   caller MUST resolve it (dedupFinish on completion, dedupCancel if
    ///   the request was refused synchronously).
    /// - `.in_flight`: someone is already executing it; the caller drops the
    ///   duplicate (the original completion answers the requester).
    /// - `.done`: the cached outcome (owned by the caller) — replay it.
    fn dedupBegin(self: *Node, id: RequestID) !DedupOutcome {
        if (self.dedup.map.getPtr(id)) |e| {
            self.metrics.requests_deduped += 1;
            return switch (e.*) {
                .in_flight => .in_flight,
                .done => |*r| .{ .done = try r.clone(self.allocator) },
            };
        }
        if (self.dedup.map.count() >= self.dedup.capacity) {
            var i: usize = 0;
            var evicted = false;
            while (i < self.dedup.order.items.len) : (i += 1) {
                const victim = self.dedup.order.items[i];
                const e = self.dedup.map.getPtr(victim) orelse continue;
                switch (e.*) {
                    .in_flight => continue, // never evict a live request
                    .done => |*r| {
                        r.deinit(self.allocator);
                        _ = self.dedup.map.remove(victim);
                        _ = self.dedup.order.orderedRemove(i);
                        evicted = true;
                    },
                }
                break;
            }
            // All slots in flight: more concurrent distinct requests than
            // the operator sized for. Loud, never silently double-apply.
            if (!evicted) return error.TooManyPendingRequests;
        }
        try self.dedup.map.put(self.allocator, id, .in_flight);
        errdefer _ = self.dedup.map.remove(id);
        try self.dedup.order.append(self.allocator, id);
        return .fresh;
    }

    /// Resolve an in-flight id with its final outcome (takes ownership).
    /// The entry must exist (dedupBegin inserted it) and becomes `.done`.
    fn dedupFinish(self: *Node, id: RequestID, response: Response) !void {
        const e = self.dedup.map.getPtr(id).?;
        switch (e.*) {
            .in_flight => {},
            .done => |*old| old.deinit(self.allocator),
        }
        e.* = .{ .done = response };
    }

    /// Drop an in-flight marker after a synchronous refusal: the caller
    /// answered the client with an error, so nothing may be cached and a
    /// retry must be free to try again.
    fn dedupCancel(self: *Node, id: RequestID) void {
        if (self.dedup.map.fetchRemove(id)) |kv| {
            var e = kv.value;
            switch (e) {
                .in_flight => {},
                .done => |*r| r.deinit(self.allocator),
            }
        }
        for (self.dedup.order.items, 0..) |oid, i| {
            if (oid == id) {
                _ = self.dedup.order.orderedRemove(i);
                return;
            }
        }
    }

    /// Complete one client request: cache the outcome for retries, then
    /// answer this caller. Ownership of `response` moves here (same as
    /// `respond`).
    ///
    /// ABORTS ARE NEVER CACHED: an abort means that attempt died (term
    /// change, self-removal) and a retry must be free to execute again —
    /// caching it would poison the id and hand every retry an instant
    /// abort forever (found by the client-port test under seed 6, where
    /// a leadership flap between connect and propose did exactly that).
    fn completeClient(self: *Node, reply_to: NodeID, id: RequestID, response: Response) !void {
        if (self.dedup.map.contains(id)) {
            switch (response) {
                .err => self.dedupCancel(id),
                else => try self.dedupFinish(id, try response.clone(self.allocator)),
            }
        }
        try self.respond(reply_to, id, response);
    }

    /// Deep-dupe a voter list (fully owned result). Used when a message
    /// must own voters sourced from a borrowed snapshot image.
    fn dupeVoters(gpa: std.mem.Allocator, src: []const types.Voter) ![]types.Voter {
        var out: std.ArrayList(types.Voter) = .empty;
        errdefer {
            for (out.items) |*v| v.deinit(gpa);
            out.deinit(gpa);
        }
        for (src) |*v| {
            try out.append(gpa, .{ .id = v.id, .addr = try gpa.dupe(u8, v.addr) });
        }
        return out.toOwnedSlice(gpa);
    }

    /// Am I currently a voter? Derived from the membership table (single
    /// source of truth): false only after this node's own removal was
    /// committed and applied. Non-voters never campaign and never grant
    /// votes — a removed node that kept voting could be elected by stale
    /// peers and resume leading, the exact catastrophe this prevents.
    /// A removed node may never LEARN its removal (commit info only flows
    /// to current voters once the leader drops it), so operators must
    /// decommission it: a live leftover is toothless (the up-to-dateness
    /// rule denies it every vote once any voter applied the removal, since
    /// that voter's log is strictly longer) but bumps terms while it runs.
    pub fn isVoter(self: *const Node) bool {
        return self.voter_addrs.contains(self.id);
    }

    /// Rebuild `peers` (sorted, excludes self) from the membership table.
    /// The ONLY writer of `peers` after open.
    fn rebuildPeers(self: *Node) !void {
        var list: std.ArrayList(NodeID) = .empty;
        errdefer list.deinit(self.allocator);
        var it = self.voter_addrs.keyIterator();
        while (it.next()) |id| {
            if (id.* == self.id) continue;
            try list.append(self.allocator, id.*);
        }
        std.mem.sort(NodeID, list.items, {}, struct {
            fn lt(_: void, a: NodeID, b: NodeID) bool {
                return a < b;
            }
        }.lt);
        const next = try list.toOwnedSlice(self.allocator);
        self.allocator.free(self.peers);
        self.peers = next;
    }

    fn deinitRole(self: *Node) void {
        switch (self.role) {
            .follower => |*f| f.forwarded.deinit(self.allocator),
            .candidate => |*c| c.votes.deinit(self.allocator),
            .leader => |*l| {
                l.progress.deinit(self.allocator);
                l.pending_writes.deinit(self.allocator);
                for (l.pending_reads.items) |*r| self.allocator.free(r.command);
                l.pending_reads.deinit(self.allocator);
                l.snapshot_inflight.deinit(self.allocator);
            },
        }
    }

    /// Tagged role discriminator for logging/debugging (follower/candidate/
    /// leader) without exposing the role payload.
    /// Why: callers (metrics, cluster wrappers) need a cheap, stable tag
    /// for assertions and logs; exposing the full role union would leak
    /// internals and invite misuse.
    /// Contract: read-only; reflects current role. Never fails.
    /// Interaction: derived from `Node.role`; no state mutation.
    pub fn roleTag(self: *const Node) RoleTag {
        return self.role;
    }

    /// Whether this node currently considers itself leader.
    /// Why: cluster wrappers and tests need a single predicate instead of
    /// matching the role union; leadership is the gate for proposing and
    /// linearizable reads.
    /// Contract: read-only; true iff role == .leader. Never fails.
    /// Interaction: used by `Cluster.leader()` to detect split-brain.
    pub fn isLeader(self: *const Node) bool {
        return self.role == .leader;
    }

    /// Known leader id, if any (self when leading).
    pub fn leaderId(self: *const Node) ?NodeID {
        return switch (self.role) {
            .follower => |f| f.leader,
            .candidate => null,
            .leader => self.id,
        };
    }

    /// Voter count of THIS node's current config. Self counts only while
    /// it is actually a voter: a removed/joining node must not inflate the
    /// majority it computes (or the cluster-size reference helpers use).
    pub fn clusterSize(self: *const Node) usize {
        return self.peers.len + @intFromBool(self.voter_addrs.contains(self.id));
    }

    fn majority(self: *const Node) usize {
        return self.clusterSize() / 2 + 1;
    }

    fn randBelow(self: *Node, n: u32) u32 {
        std.debug.assert(n > 0);
        var x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        const v = x *% 2685821657736338717;
        return @intCast(v % n);
    }

    fn drawElectionTimeout(self: *Node) u32 {
        const span = self.config.election_timeout_max_ms - self.config.election_timeout_min_ms;
        return self.config.election_timeout_min_ms + self.randBelow(span);
    }

    fn resetElectionTimer(self: *Node) void {
        switch (self.role) {
            .follower => |*f| {
                f.election_deadline_ms = self.now_ms + @as(i64, self.drawElectionTimeout());
            },
            .candidate => |*c| {
                c.election_deadline_ms = self.now_ms + @as(i64, self.drawElectionTimeout());
            },
            .leader => {},
        }
    }

    fn send(self: *Node, to: NodeID, msg: Message) !void {
        try self.outbox.append(self.allocator, .{ .from = self.id, .to = to, .term = self.term, .message = msg });
    }

    fn broadcast(self: *Node, msg_fn: anytype) !void {
        for (self.peers) |p| try self.send(p, try msg_fn(p));
    }

    /// Move the outbox out for transport; the node starts a fresh one.
    pub fn takeOutbox(self: *Node) std.ArrayList(Envelope) {
        const out = self.outbox;
        self.outbox = .empty;
        return out;
    }

    /// Move completed client responses out for the harness.
    pub fn takeResponses(self: *Node) std.ArrayList(ClientResponse) {
        const out = self.responses;
        self.responses = .empty;
        return out;
    }

    /// Deliver one remote envelope into the inbox (transport moves ownership).
    pub fn receive(self: *Node, env: Envelope) !void {
        try self.inbox.append(self.allocator, env);
    }

    /// Reply to a client: locally completed, or routed toward `reply_to`.
    fn respond(self: *Node, reply_to: NodeID, id: RequestID, response: Response) !void {
        if (reply_to == types.local_client or reply_to == self.id) {
            try self.responses.append(self.allocator, .{ .id = id, .response = response });
        } else {
            try self.send(reply_to, .{ .client_response = .{ .reply_to = reply_to, .id = id, .response = response } });
        }
    }

    /// One deterministic step: drain the inbox, then run role timers.
    /// Advance one step at wall/logical time `now_ms` (monotonic per
    /// caller: simulator logical clock, TCP driver wall clock). All
    /// election/heartbeat decisions compare against this — never against a
    /// tick counter — so production timing depends only on pump cadence
    /// meeting `Config.tick_ms`, never on loop speed.
    pub fn tick(self: *Node, now_ms: i64) !void {
        self.now_ms = now_ms;
        while (self.inbox.items.len > 0) {
            var env = self.inbox.orderedRemove(0);
            defer env.deinit(self.allocator);
            try self.onMessage(&env);
        }
        switch (self.role) {
            .follower => {
                const f = &self.role.follower;
                // Removed nodes never campaign (see isVoter): redraw the
                // deadline instead of starting elections that can only churn.
                if (now_ms >= f.election_deadline_ms) {
                    if (!self.isVoter()) {
                        self.resetElectionTimer();
                    } else {
                        try self.startElection();
                    }
                }
            },
            .candidate => {
                const c = &self.role.candidate;
                if (now_ms >= c.election_deadline_ms) {
                    // Removed mid-candidacy (conf entry applied while
                    // campaigning): campaigns would only bump terms and
                    // disrupt the cluster this node no longer belongs to.
                    if (!self.isVoter()) {
                        try self.stepDownSameTerm();
                    } else {
                        try self.startElection();
                    }
                }
            },
            .leader => {
                const l = &self.role.leader;
                if (now_ms - l.last_heartbeat_ms >= self.config.heartbeat_interval_ms) {
                    l.last_heartbeat_ms = now_ms;
                    try self.broadcastHeartbeat();
                }
            },
        }
    }

    fn onMessage(self: *Node, env: *Envelope) !void {
        // Client traffic is an application-level relay, not a Raft term
        // claim: a forwarder's stale term must never silently drop it (the
        // original bug stranded forwarded requests until the client gave
        // up), and a higher term on a relay must not depose the receiver.
        // Role dispatch below still decides who answers; stale leaders
        // cannot complete quorum work anyway (see advanceCommit/ReadIndex).
        switch (env.message) {
            .client_request, .client_response => {},
            else => {
                if (env.term < self.term) return; // stale: drop
                if (env.term > self.term) try self.stepDown(env.term);
            },
        }
        switch (self.role) {
            .follower => try self.onFollowerMessage(env),
            .candidate => try self.onCandidateMessage(env),
            .leader => try self.onLeaderMessage(env),
        }
    }

    /// Step down to a leaderless follower in a newer term, aborting everything
    /// tied to the old term (pending writes/reads, forwarded requests).
    fn stepDown(self: *Node, term: Term) !void {
        std.debug.assert(term >= self.term);
        self.term = term;
        self.voted_for = null;
        try persist.saveHardState(self.store, self.allocator, term, null);
        try self.abortPending();
        self.deinitRole();
        self.role = .{
            .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
        };
        self.resetElectionTimer();
    }

    /// Step down within the same term on a competing leader/candidate claim.
    /// Term and vote are preserved (we may already have voted this term).
    fn stepDownSameTerm(self: *Node) !void {
        try self.abortPending();
        self.deinitRole();
        self.role = .{
            .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
        };
        self.resetElectionTimer();
    }

    /// Abort everything tied to the current role/term with client-visible aborts.
    fn abortPending(self: *Node) !void {
        switch (self.role) {
            .follower => |*f| {
                var it = f.forwarded.keyIterator();
                while (it.next()) |id| {
                    try self.completeClient(types.local_client, id.*, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                }
                f.forwarded.clearRetainingCapacity();
            },
            .candidate => {},
            .leader => |*l| {
                var wit = l.pending_writes.iterator();
                while (wit.next()) |kv| {
                    try self.completeClient(kv.value_ptr.reply_to, kv.value_ptr.id, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                }
                l.pending_writes.clearRetainingCapacity();
                for (l.pending_reads.items) |*r| {
                    try self.completeClient(r.reply_to, r.id, .{ .err = .abort });
                    self.metrics.client_aborts += 1;
                    self.allocator.free(r.command);
                }
                l.pending_reads.clearRetainingCapacity();
                l.snapshot_inflight.clearRetainingCapacity();
            },
        }
    }

    /// Campaign for leadership: bump term, vote self, solicit peer votes.
    fn startElection(self: *Node) !void {
        try self.abortPending();
        self.metrics.elections_started += 1;
        self.term += 1;
        self.voted_for = self.id;
        try persist.saveHardState(self.store, self.allocator, self.term, self.id);
        self.deinitRole();
        self.role = .{
            .candidate = .{ .votes = .empty, .election_deadline_ms = 0 },
        };
        try self.role.candidate.votes.put(self.allocator, self.id, {});
        self.resetElectionTimer();
        for (self.peers) |p| {
            try self.send(p, .{ .campaign = .{ .last_index = self.log.lastIndex(), .last_term = self.log.lastTerm() } });
        }
        try self.checkElectionWon();
    }

    fn checkElectionWon(self: *Node) !void {
        const votes = switch (self.role) {
            .candidate => |*c| c.votes.count(),
            else => return,
        };
        // A removed candidate must never win on stale votes (peers that
        // have not yet applied the removal may still have voted): the win
        // gate checks current membership, not just the tally. Votes stay
        // cleared and tick() reverts it to follower.
        if (!self.isVoter()) return;
        if (votes >= self.majority()) try self.becomeLeader();
    }

    fn becomeLeader(self: *Node) !void {
        std.debug.assert(self.role == .candidate);
        self.metrics.elections_won += 1;
        var progress = std.AutoHashMapUnmanaged(NodeID, Progress){};
        errdefer progress.deinit(self.allocator);
        for (self.peers) |p| {
            try progress.put(self.allocator, p, .{
                .match_index = 0,
                .next_index = self.log.lastIndex() + 1,
                .read_ack = 0,
            });
        }
        self.deinitRole();
        self.role = .{
            .leader = .{
                .progress = progress,
                .pending_writes = .empty,
                .pending_reads = .empty,
                .snapshot_inflight = .empty,
                .read_seq = 0,
                .last_heartbeat_ms = 0,
            },
        };
        // Commit a noop in the new term (§5.4.2) and announce immediately.
        _ = try self.appendAndReplicate(null);
        try self.advanceCommit();
        try self.broadcastHeartbeat();
        // Just announced: next heartbeat due a full interval from now.
        self.role.leader.last_heartbeat_ms = self.now_ms;
    }

    /// Append one entry at the current term, persist it, and eagerly push it
    /// to every peer. Returns the entry index.
    ///
    /// Admission control (the single choke point for all client writes —
    /// direct propose and forwarded requests converge here): oversized or
    /// reserved-prefix commands are rejected LOUDLY before anything is
    /// appended or persisted. The alternative — appending then failing to
    /// replicate — stalls the commit index forever with no client-visible
    /// error.
    fn appendAndReplicate(self: *Node, command: ?[]const u8) !Index {
        std.debug.assert(self.role == .leader);
        if (command) |c| {
            if (c.len > self.config.max_command_bytes) return error.CommandTooLarge;
            // First byte reserved for internal log records (membership).
            // A forged prefix would be misread after a restart, so reject
            // at the only door user bytes enter through.
            if (c.len > 0 and c[0] == types.reserved_cmd_byte) return error.ReservedCommand;
        }
        const idx = try self.log.append(self.term, command);
        const stored = self.log.get(idx).?;
        try persist.writeLogEntry(self.store, self.allocator, stored);
        for (self.peers) |p| try self.replicateTo(p);
        // Deliberately does NOT advance the commit index: callers must
        // register pending client state FIRST, because a single-node (or
        // already-quorate) commit applies synchronously inside
        // advanceCommit — and applying can step the leader down (its own
        // removal committed). Register-then-advance keeps every client
        // answered on exactly the path that completed it.
        return idx;
    }

    /// Apply a COMMITTED conf entry: mutate membership, persist it, fix up
    /// leader tracking. Runs on every node (leader and followers) at the
    /// same log position, so configs converge deterministically. Never
    /// touches the user state machine (config is Raft-level state).
    fn applyConfChange(self: *Node, index: Index, cf: *const types.ConfChange) !void {
        // Monotonicity guard: a snapshot may already have carried a NEWER
        // config than this entry (adopted at install with a higher
        // voters_index); replaying the older entry afterwards must not
        // regress membership (e.g. re-removing a re-added node). Applies
        // are otherwise strictly forward, so this only fires on that
        // snapshot-mixing path — and makes re-application a safe no-op.
        if (index <= self.voters_index) return;
        switch (cf.op) {
            .add => {
                const gop = try self.voter_addrs.getOrPut(self.allocator, cf.node);
                if (!gop.found_existing) {
                    gop.value_ptr.* = try self.allocator.dupe(u8, cf.addr);
                } else {
                    // Unreachable past the monotonicity guard (the leader
                    // rejects AlreadyVoter, same-index replays skip above) —
                    // refresh idempotently rather than erroring, so a future
                    // caller relaxing either check stays total.
                    self.allocator.free(gop.value_ptr.*);
                    gop.value_ptr.* = try self.allocator.dupe(u8, cf.addr);
                }
            },
            .remove => {
                if (self.voter_addrs.fetchRemove(cf.node)) |kv| {
                    self.allocator.free(kv.value);
                }
                // Idempotent for the same replay reason (a remove this node
                // already applied is a no-op, not corruption).
            },
        }
        try self.rebuildPeers();
        self.voters_index = index;
        // Persist BEFORE fixing leader tracking: a crash between the two
        // recovers the voters (authoritative) and rebuilds the rest.
        {
            const vs = try self.voters(self.allocator);
            defer freeVoters(self.allocator, vs);
            try persist.saveVoters(self.store, self.allocator, index, vs);
        }
        // Candidate votes were cast under the old config: drop them all
        // (a removed node's leftover vote must never elect anyone, and a
        // fresh majority must be re-proven). Leaders don't hold votes.
        if (self.role == .candidate) {
            var c = &self.role.candidate;
            c.votes.clearRetainingCapacity();
        }
        if (self.role == .leader) {
            const l = &self.role.leader;
            // Drop tracking for removed peers (their responses, if any
            // still arrive, are ignored via getPtr-miss — same as unknown).
            var it = l.progress.keyIterator();
            var drop: std.ArrayList(NodeID) = .empty;
            defer drop.deinit(self.allocator);
            while (it.next()) |pid| {
                if (!self.voter_addrs.contains(pid.*)) try drop.append(self.allocator, pid.*);
            }
            for (drop.items) |pid| {
                _ = l.progress.remove(pid);
                _ = l.snapshot_inflight.remove(pid);
            }
            // Seed tracking for fresh voters (never replicated to before):
            // start at the log base so they receive FULL history — via
            // snapshot when the prefix compacted away (replicateTo takes
            // the snapshot branch for next <= base), via entries otherwise
            // (base 0 anchors at index 1; next 0 would trip the snapshot
            // branch with no image and Corruption-fail the replication).
            // Existing peers keep their progress (never reset: that would
            // resend the whole log and stall the commit median).
            const fresh_next: Index = if (self.log.base_index == 0) 1 else self.log.base_index;
            for (self.peers) |p| {
                if (!l.progress.contains(p)) {
                    try l.progress.put(self.allocator, p, .{
                        .match_index = 0,
                        .next_index = fresh_next,
                        .read_ack = 0,
                    });
                }
            }
            // A leader that just removed ITSELF steps down immediately: it
            // is no longer a voter and must not lead (or campaign) again.
            // Remaining client work is aborted client-visibly (the entry
            // that completed this removal was fetched out by applyCommitted
            // BEFORE this call, so its proposer still gets its success).
            if (!self.isVoter()) {
                try self.abortPending();
                self.deinitRole();
                self.role = .{
                    .follower = .{ .leader = null, .election_deadline_ms = 0, .forwarded = .empty },
                };
                self.resetElectionTimer();
            }
        }
    }

    /// Client write entrypoint (local). Non-leaders refuse; the harness
    /// routes. Deduped by RequestID: a retry of a completed request replays
    /// the cached result (same index) without appending; a retry while the
    /// original is in flight is refused loudly (see `dedupBegin`).
    pub fn propose(self: *Node, command: []const u8, reply_to: NodeID, id: RequestID) !Index {
        if (self.role != .leader) return error.NotLeader;
        switch (try self.dedupBegin(id)) {
            .fresh => {},
            .in_flight => return error.RequestInFlight,
            .done => |r| {
                switch (r) {
                    .write => |b| {
                        const idx: Index = if (b.len >= 8) std.mem.readInt(u64, b[0..8], .little) else 0;
                        try self.respond(reply_to, id, r);
                        return idx;
                    },
                    .err => |e| {
                        try self.respond(reply_to, id, r);
                        return switch (e) {
                            .abort => error.Aborted,
                            .not_leader => error.NotLeader,
                        };
                    },
                    .read, .status => {
                        var m = r;
                        m.deinit(self.allocator);
                        return error.RequestIdReused;
                    },
                }
            },
        }
        errdefer self.dedupCancel(id);
        const idx = try self.appendAndReplicate(command);
        try self.role.leader.pending_writes.put(self.allocator, idx, .{ .reply_to = reply_to, .id = id });
        try self.advanceCommit();
        return idx;
    }

    /// Membership-change entrypoint (leader only): append exactly one
    /// voter add/remove as a replicated log entry. Single-step discipline
    /// (etcd-style): at most one UNAPPLIED conf entry may exist anywhere —
    /// overlapping majorities could otherwise elect two leaders. All other
    /// rejections are loud client-visible errors (never silent divergence):
    /// - NotLeader / NotVoter (leader removed itself mid-flight is still
    ///   leader until the removal commits — allowed to propose meanwhile)
    /// - AlreadyVoter / NotVoter(target) / LastVoter / InvalidNode
    /// - ConfChangeInFlight (a previous conf entry not yet applied)
    /// The entry commits like any other (old majority first — consecutive
    /// single-step configs always overlap, so progress is guaranteed),
    /// then activates in `applyConfChange`.
    pub fn proposeConfChange(self: *Node, op: types.ConfOp, node: NodeID, addr: []const u8, reply_to: NodeID, id: RequestID) !Index {
        if (self.role != .leader) return error.NotLeader;
        if (node == 0) return error.InvalidNode;
        if (addr.len > types.max_conf_addr) return error.InvalidNode;
        const member = node == self.id or self.isVoterMember(node);
        switch (op) {
            .add => {
                if (member) return error.AlreadyVoter;
                if (addr.len == 0) return error.InvalidNode;
            },
            .remove => {
                if (!member) return error.NotVoter;
                if (addr.len != 0) return error.InvalidNode;
                // The last voter cannot be removed (a zero-voter cluster
                // could never elect again — teardown is manual).
                if (self.voterCount() <= 1) return error.LastVoter;
            },
        }
        if (try self.unappliedConf()) |_| return error.ConfChangeInFlight;
        // Ownership of `addr` transfers into the log inside appendConfEntry
        // on success (freed by the callee chain on failure) — so, like
        // there, NO errdefer here: every path owns exactly once.
        const cf = types.ConfChange{
            .op = op,
            .node = node,
            .addr = try self.allocator.dupe(u8, addr),
        };
        const idx = try self.appendConfEntry(cf);
        try self.role.leader.pending_writes.put(self.allocator, idx, .{ .reply_to = reply_to, .id = id });
        // May apply synchronously (already-quorate): if this change removed
        // us, applyConfChange stepped down and aborted our pending write —
        // the proposer gets a visible abort, never a silent hang.
        try self.advanceCommit();
        return idx;
    }

    /// True iff `node` is currently a voter (self counts).
    fn isVoterMember(self: *const Node, node: NodeID) bool {
        if (node == self.id) return self.isVoter();
        for (self.peers) |p| {
            if (p == node) return true;
        }
        return false;
    }

    /// Current voter count (self included iff voter).
    fn voterCount(self: *const Node) usize {
        return self.voter_addrs.count();
    }

    /// Index of the oldest unapplied conf entry, if any (single-flight
    /// check for proposeConfChange).
    fn unappliedConf(self: *Node) !?Index {
        var idx = self.applied_index + 1;
        const last = self.log.lastIndex();
        while (idx <= last) : (idx += 1) {
            const e = self.log.get(idx) orelse return error.Corruption;
            if (e.conf != null) return idx;
        }
        return null;
    }

    /// Append a conf entry at the current term (admission twin of
    /// appendAndReplicate for the config path). Ownership transfers into
    /// the log on success; on failure the callee frees everything itself —
    /// so NO caller errdefer here (it would double-free). Shape already
    /// validated by the caller and re-validated at encode time.
    fn appendConfEntry(self: *Node, cf: types.ConfChange) !Index {
        std.debug.assert(self.role == .leader);
        const idx = try self.log.appendConf(self.term, cf);
        const stored = self.log.get(idx).?;
        try persist.writeLogEntry(self.store, self.allocator, stored);
        for (self.peers) |p| try self.replicateTo(p);
        return idx;
    }

    /// Client read entrypoint (local): ReadIndex flow. Non-leaders refuse.
    /// Deduped like `propose` (a retried read replays its cached bytes).
    pub fn clientRead(self: *Node, command: []const u8, reply_to: NodeID, id: RequestID) !void {
        if (self.role != .leader) return error.NotLeader;
        switch (try self.dedupBegin(id)) {
            .fresh => {},
            .in_flight => return error.RequestInFlight,
            .done => |r| {
                try self.respond(reply_to, id, r);
                return;
            },
        }
        errdefer self.dedupCancel(id);
        const l = &self.role.leader;
        l.read_seq += 1;
        const cmd = try self.allocator.dupe(u8, command);
        errdefer self.allocator.free(cmd);
        try l.pending_reads.append(self.allocator, .{ .seq = l.read_seq, .reply_to = reply_to, .id = id, .command = cmd });
        for (self.peers) |p| try self.send(p, .{ .read = .{ .seq = l.read_seq } });
        if (self.peers.len == 0) try self.advanceReads();
    }

    /// Client status entrypoint (local): served immediately by the leader.
    pub fn clientStatus(self: *Node, reply_to: NodeID, id: RequestID) !void {
        if (self.role != .leader) return error.NotLeader;
        try self.respond(reply_to, id, .{ .status = .{
            .leader = self.id,
            .term = self.term,
            .commit_index = self.log.commit_index,
            .applied_index = self.applied_index,
        } });
    }

    fn broadcastHeartbeat(self: *Node) !void {
        std.debug.assert(self.role == .leader);
        std.debug.assert(self.log.lastTerm() == self.term or self.log.lastIndex() == self.log.base_index);
        self.metrics.heartbeats_sent += @as(u64, self.peers.len);
        const l = &self.role.leader;
        for (self.peers) |p| {
            try self.send(p, .{ .heartbeat = .{
                .last_index = self.log.lastIndex(),
                .commit_index = self.log.commit_index,
                .read_seq = l.read_seq,
            } });
        }
    }

    /// Push entries (or a snapshot) toward one peer's `next_index`.
    fn replicateTo(self: *Node, peer: NodeID) !void {
        const l = &self.role.leader;
        const prog = l.progress.getPtr(peer) orelse return;
        // Send only when the peer lags or needs a probe; heartbeats cover the rest.
        if (prog.next_index > self.log.lastIndex() + 1) prog.next_index = self.log.lastIndex() + 1;
        const caught_up = prog.next_index == self.log.lastIndex() + 1 and prog.match_index == self.log.lastIndex();
        if (caught_up) return;
        if (prog.next_index <= self.log.base_index) {
            // Retry stale inflight snapshots: the marker only clears on a
            // response, so a dropped image would wedge this peer forever.
            // A live transfer is left alone (no duplicate floods).
            if (l.snapshot_inflight.get(peer)) |inflight| {
                if (self.now_ms - inflight.sent_ms < self.config.snapshot_retry_ms) return;
            }
            var snap = (try persist.loadSnapshot(self.store, self.allocator)) orelse return error.Corruption;
            defer snap.deinit(self.allocator);
            try l.snapshot_inflight.put(self.allocator, peer, .{ .last_index = snap.last_index, .sent_ms = self.now_ms });
            const data = try self.allocator.dupe(u8, snap.data);
            errdefer self.allocator.free(data);
            // Membership rides along: prefer the image's own voters
            // (produced at voters_index <= snap.last — exactly the config
            // that generated this state); a pre-membership image carries
            // none, so fall back to the leader's current set rather than
            // stranding the follower on an empty config.
            const send_voters: []types.Voter = if (snap.voters.len > 0)
                try dupeVoters(self.allocator, snap.voters)
            else blk: {
                const vs = try self.voters(self.allocator);
                break :blk vs;
            };
            errdefer {
                for (send_voters) |*v| v.deinit(self.allocator);
                self.allocator.free(send_voters);
            }
            const send_voters_index: Index = if (snap.voters.len > 0) snap.voters_index else self.voters_index;
            try self.send(peer, .{ .snapshot = .{
                .last_index = snap.last_index,
                .last_term = snap.last_term,
                .data = data,
                .voters = send_voters,
                .voters_index = send_voters_index,
            } });
            self.metrics.snapshots_sent += 1;
            return;
        }
        const base_idx = prog.next_index - 1;
        const base_term: Term = if (base_idx == 0)
            0
        else if (base_idx == self.log.base_index)
            self.log.base_term
        else if (self.log.get(base_idx)) |e|
            e.term
        else
            return error.Corruption;
        const end = @min(prog.next_index + self.config.max_append_entries, self.log.lastIndex() + 1);
        var entries: std.ArrayList(Entry) = .empty;
        errdefer {
            for (entries.items) |*e| e.deinit(self.allocator);
            entries.deinit(self.allocator);
        }
        // Byte budget alongside the count cap (see Config): estimated as
        // payload + fixed per-entry overhead (index/term/tag/lengths). The
        // first entry always ships even over budget — admission control
        // guarantees it fits a frame alone, and progress must never stall.
        // (Exact encoded size is only known after encoding; the estimate is
        // deliberately conservative so real frames stay under the cap.)
        const entry_overhead: usize = 64;
        var budgeted: usize = 0;
        var idx = prog.next_index;
        while (idx < end) : (idx += 1) {
            const e = self.log.get(idx) orelse return error.Corruption;
            const e_size = (if (e.command) |c| c.len else 0) + entry_overhead;
            if (idx > prog.next_index and budgeted + e_size > self.config.max_append_bytes) break;
            budgeted += e_size;
            try entries.append(self.allocator, try e.clone(self.allocator));
        }
        try self.send(peer, .{ .append = .{
            .base_index = base_idx,
            .base_term = base_term,
            .entries = try entries.toOwnedSlice(self.allocator),
        } });
        self.metrics.appends_sent += 1;
        // Optimistic bump to what was ACTUALLY sent (idx, not the count
        // cap end: byte-budget splits send fewer); regresses on reject.
        prog.next_index = idx;
    }

    /// Advance the commit index to the majority median (current-term only).
    fn advanceCommit(self: *Node) !void {
        std.debug.assert(self.role == .leader);
        const l = &self.role.leader;
        var matches: std.ArrayList(Index) = .empty;
        defer matches.deinit(self.allocator);
        try matches.append(self.allocator, self.log.lastIndex());
        var it = l.progress.valueIterator();
        while (it.next()) |p| try matches.append(self.allocator, p.match_index);
        util.sortU64(matches.items);
        // Lower median: present on a majority (upper median over-commits
        // on even cluster sizes, e.g. single-node "quorum" of two).
        const median = matches.items[(matches.items.len - 1) / 2];
        if (median > self.log.commit_index) {
            const e = self.log.get(median) orelse return;
            if (e.term != self.term) return; // §5.4.2: only current-term entries
            self.log.commit(median);
            try persist.saveCommit(self.store, self.allocator, median, self.term);
        }
        try self.applyCommitted();
    }

    /// Apply newly committed entries in order, completing client writes.
    fn applyCommitted(self: *Node) !void {
        while (self.applied_index < self.log.commit_index) {
            const next = self.applied_index + 1;
            const e = self.log.get(next) orelse break; // compacted away; snapshot covers it
            // Membership changes apply to the node itself, never to the
            // user state machine (and complete the proposer's write with
            // the applied-index result, like ordinary writes).
            if (e.conf) |*cf| {
                try e.validate();
                // Fetch the pending write BEFORE applying: a leader that
                // removes ITSELF steps down inside applyConfChange, tearing
                // the leader role (and its pending map) down — its own
                // proposer must still get the committed-index success.
                const own = if (self.role == .leader)
                    self.role.leader.pending_writes.fetchRemove(next)
                else
                    null;
                try self.applyConfChange(next, cf);
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if (own) |kv| {
                    var out: [8]u8 = undefined;
                    std.mem.writeInt(u64, &out, next, .little);
                    const res = try self.allocator.dupe(u8, &out);
                    errdefer self.allocator.free(res);
                    try self.completeClient(kv.value.reply_to, kv.value.id, .{ .write = res });
                }
                continue;
            }
            const res = self.sm.apply(self.sm.ctx, e) catch |err| {
                // Deterministic machines must not fail; a failure still counts
                // as applied (toydb) and aborts the client (defensive).
                std.log.warn("state machine apply failed at index {d}: {s}", .{ next, @errorName(err) });
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if (self.role == .leader) {
                    if (self.role.leader.pending_writes.fetchRemove(next)) |kv| {
                        try self.completeClient(kv.value.reply_to, kv.value.id, .{ .err = .abort });
                    }
                }
                continue;
            };
            self.applied_index = next;
            self.metrics.entries_applied += 1;
            if (self.role == .leader) {
                if (self.role.leader.pending_writes.fetchRemove(next)) |kv| {
                    try self.completeClient(kv.value.reply_to, kv.value.id, .{ .write = res });
                } else {
                    self.allocator.free(res);
                }
            } else {
                self.allocator.free(res);
            }
        }
        try self.maybeSnapshot();
    }

    /// Confirm queued reads whose sequence reached a quorum (ReadIndex).
    fn advanceReads(self: *Node) !void {
        const l = &self.role.leader;
        var acks: std.ArrayList(ReadSequence) = .empty;
        defer acks.deinit(self.allocator);
        try acks.append(self.allocator, l.read_seq); // leader counts itself
        var it = l.progress.valueIterator();
        while (it.next()) |p| try acks.append(self.allocator, p.read_ack);
        util.sortU64(acks.items);
        // Lower median, same majority argument as advanceCommit.
        const quorum = acks.items[(acks.items.len - 1) / 2];
        var kept: std.ArrayList(PendingRead) = .empty;
        defer kept.deinit(self.allocator);
        for (l.pending_reads.items) |*r| {
            if (r.seq > quorum) {
                try kept.append(self.allocator, .{ .seq = r.seq, .reply_to = r.reply_to, .id = r.id, .command = r.command });
                continue;
            }
            // Only serve when the commit belongs to this term and is applied.
            const commit_term: Term = if (self.log.commit_index == 0)
                self.term
            else if (self.log.get(self.log.commit_index)) |e|
                e.term
            else
                self.term;
            if (commit_term != self.term or self.applied_index < self.log.commit_index) {
                try kept.append(self.allocator, .{ .seq = r.seq, .reply_to = r.reply_to, .id = r.id, .command = r.command });
                continue;
            }
            const out = self.sm.read(self.sm.ctx, r.command) catch |err| {
                std.log.warn("state machine read failed: {s}", .{@errorName(err)});
                try self.completeClient(r.reply_to, r.id, .{ .err = .abort });
                self.allocator.free(r.command);
                continue;
            };
            try self.completeClient(r.reply_to, r.id, .{ .read = out });
            self.metrics.reads_served += 1;
            self.allocator.free(r.command);
        }
        l.pending_reads.clearRetainingCapacity();
        try l.pending_reads.appendSlice(self.allocator, kept.items);
    }

    /// Snapshot the applied prefix once it outgrows the threshold.
    fn maybeSnapshot(self: *Node) !void {
        const threshold = self.config.snapshot_threshold;
        if (threshold == 0) return;
        if (self.log.lastIndex() - self.log.base_index < threshold) return;
        if (self.applied_index <= self.log.base_index) return;
        const data = try self.sm.takeSnapshot(self.sm.ctx, self.allocator);
        defer self.allocator.free(data);
        const term_at: Term = if (self.applied_index == self.log.base_index)
            self.log.base_term
        else if (self.log.get(self.applied_index)) |e|
            e.term
        else
            return; // compacted concurrently; retry later
        var snap = persist.Snapshot{ .last_index = self.applied_index, .last_term = term_at, .data = data };
        // The image carries the CURRENT voters (produced at voters_index,
        // always <= applied == snap.last here): a rejoining follower whose
        // conf entries compacted away still converges on a live config
        // instead of churning on a stale one (see install path).
        // saveSnapshot encodes synchronously and retains nothing.
        snap.voters = try self.voters(self.allocator);
        defer persist.freeVoters(self.allocator, snap.voters);
        snap.voters_index = self.voters_index;
        try persist.saveSnapshot(self.store, self.allocator, &snap);
        const old_base = self.log.base_index;
        self.log.compact(self.applied_index, term_at);
        try persist.deleteLogRange(self.store, self.allocator, old_base + 1, self.applied_index);
    }

    // -- role dispatch -----------------------------------------------------

    fn onFollowerMessage(self: *Node, env: *Envelope) !void {
        const f = &self.role.follower;
        switch (env.message) {
            .campaign => |c| {
                // Removed nodes never grant votes (a stale peer could
                // otherwise elect them back into leadership). Deny fast
                // without touching hard state (denials persist nothing).
                const grant = self.isVoter() and (self.voted_for == null or self.voted_for.? == env.from) and
                    (c.last_term > self.log.lastTerm() or
                        (c.last_term == self.log.lastTerm() and c.last_index >= self.log.lastIndex()));
                if (grant) {
                    self.voted_for = env.from;
                    try persist.saveHardState(self.store, self.allocator, self.term, env.from);
                    self.resetElectionTimer();
                    try self.send(env.from, .{ .campaign_response = .{ .vote = true } });
                } else {
                    try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
                }
            },
            .heartbeat => |h| {
                if (f.leader) |known| {
                    if (known != env.from) return; // competing same-term leader: ignore
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (!self.log.has(h.last_index, self.term)) {
                    // Divergent or lagging: report no match (leader will catch us up).
                    try self.send(env.from, .{ .heartbeat_response = .{ .match_index = 0, .read_seq = h.read_seq } });
                    return;
                }
                const commit_to = @min(h.commit_index, h.last_index);
                if (commit_to > self.log.commit_index) {
                    self.log.commit(commit_to);
                    try persist.saveCommit(self.store, self.allocator, commit_to, self.term);
                }
                try self.applyCommitted();
                try self.send(env.from, .{ .heartbeat_response = .{ .match_index = h.last_index, .read_seq = h.read_seq } });
            },
            .append => |*a| {
                if (f.leader) |known| {
                    if (known != env.from) return;
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (a.base_index != 0 and !self.log.has(a.base_index, a.base_term)) {
                    const reject = @min(a.base_index, self.log.lastIndex() + 1);
                    try self.send(env.from, .{ .append_response = .{ .match_index = 0, .reject_index = reject } });
                    return;
                }
                const old_last = self.log.lastIndex();
                try self.log.splice(a.base_index + 1, a.entries);
                if (self.log.lastIndex() > old_last) {
                    try persist.writeLogEntries(self.store, self.allocator, self.log.entries.items[old_last - self.log.base_index ..]);
                }
                if (self.log.lastIndex() < old_last) {
                    try persist.deleteLogRange(self.store, self.allocator, self.log.lastIndex() + 1, old_last);
                }
                try self.send(env.from, .{ .append_response = .{ .match_index = self.log.lastIndex(), .reject_index = 0 } });
            },
            .read => |r| {
                // Only the followed leader gets a confirmation.
                if (f.leader != null and f.leader.? == env.from) {
                    try self.send(env.from, .{ .read_response = .{ .seq = r.seq } });
                }
            },
            .snapshot => |*s| {
                if (f.leader) |known| {
                    if (known != env.from) return;
                } else {
                    f.leader = env.from;
                }
                self.resetElectionTimer();
                if (s.last_index <= self.log.commit_index) {
                    try self.send(env.from, .{ .snapshot_response = .{ .ok = true } });
                    return;
                }
                var snap = persist.Snapshot{ .last_index = s.last_index, .last_term = s.last_term, .data = s.data };
                try persist.saveSnapshot(self.store, self.allocator, &snap);
                const old_base = self.log.base_index;
                // Reset the in-memory log around the snapshot base.
                for (self.log.entries.items) |*e| e.deinit(self.allocator);
                self.log.entries.clearRetainingCapacity();
                self.log.base_index = s.last_index;
                self.log.base_term = s.last_term;
                if (self.log.commit_index < s.last_index) {
                    self.log.commit_index = s.last_index;
                    try persist.saveCommit(self.store, self.allocator, s.last_index, s.last_term);
                }
                try persist.deleteLogRange(self.store, self.allocator, old_base + 1, s.last_index);
                try self.sm.installSnapshot(self.sm.ctx, s.data);
                self.applied_index = s.last_index;
                // Adopt the snapshot's membership iff it is live and at
                // least as new as ours: installing an older config would
                // regress (and re-elect churn); an empty list means a
                // pre-membership image — keep our own set (never adopt an
                // empty config: a zero-voter node could never vote again).
                // Newer locally-committed configs arriving afterwards as log
                // entries still apply in order (monotonicity guard aside,
                // same-index replays skip harmlessly).
                if (s.voters.len > 0 and s.voters_index >= self.voters_index) {
                    var it = self.voter_addrs.iterator();
                    while (it.next()) |kv| self.allocator.free(kv.value_ptr.*);
                    self.voter_addrs.clearRetainingCapacity();
                    for (s.voters) |*v| {
                        if (!self.voter_addrs.contains(v.id)) {
                            try self.voter_addrs.put(self.allocator, v.id, try self.allocator.dupe(u8, v.addr));
                        }
                    }
                    try self.rebuildPeers();
                    self.voters_index = s.voters_index;
                    const vs = try self.voters(self.allocator);
                    defer freeVoters(self.allocator, vs);
                    try persist.saveVoters(self.store, self.allocator, s.voters_index, vs);
                }
                self.metrics.snapshots_installed += 1;
                try self.send(env.from, .{ .snapshot_response = .{ .ok = true } });
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            .client_response => |*c| {
                // Complete only requests we actually forwarded (consuming the
                // tracking); anything else is stale or confused routing and is
                // dropped — the originator already got an abort or retry path.
                // Multi-hop transit never arises: forwarders rewrite reply_to
                // to themselves, so answers always come straight back.
                if (f.forwarded.fetchRemove(c.id) != null) {
                    const moved = c.response;
                    c.response = .{ .err = .abort };
                    try self.completeClient(types.local_client, c.id, moved);
                }
            },
            .campaign_response, .heartbeat_response, .append_response, .read_response, .snapshot_response => {},
        }
    }

    fn onCandidateMessage(self: *Node, env: *Envelope) !void {
        switch (env.message) {
            .campaign_response => |r| {
                if (!r.vote) return;
                const c = &self.role.candidate;
                try c.votes.put(self.allocator, env.from, {});
                try self.checkElectionWon();
            },
            // A same-term campaign changes nothing (we already voted for
            // ourselves, so deny fast and keep waiting for our own votes).
            .campaign => {
                try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
            },
            // Any same-term leader claim ends the candidacy.
            .heartbeat, .append, .snapshot => {
                try self.stepDownSameTerm();
                try self.onFollowerMessage(env);
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            // Candidates complete nothing: pre-candidacy forwards were
            // already aborted, and anything arriving now is stale.
            .client_response => {},
            .heartbeat_response, .append_response, .read_response, .snapshot_response, .read => {},
        }
    }

    fn onLeaderMessage(self: *Node, env: *Envelope) !void {
        switch (env.message) {
            // A same-term campaign is not a leadership claim (the candidate
            // cannot win: we voted for ourselves this term), so deny fast
            // instead of abdicating into a needless election.
            .campaign => {
                try self.send(env.from, .{ .campaign_response = .{ .vote = false } });
            },
            // A competing same-term leader claim: step down, then follow.
            .heartbeat, .append, .snapshot => {
                try self.stepDownSameTerm();
                try self.onFollowerMessage(env);
            },
            .heartbeat_response => |h| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (h.read_seq > prog.read_ack) prog.read_ack = h.read_seq;
                if (h.match_index > prog.match_index) {
                    prog.match_index = h.match_index;
                    if (prog.next_index < h.match_index + 1) prog.next_index = h.match_index + 1;
                }
                try self.advanceCommit();
                if (self.role != .leader) return; // applied our own removal
                try self.advanceReads();
                try self.replicateTo(env.from);
            },
            .append_response => |r| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (r.match_index > 0) {
                    if (r.match_index > prog.match_index) prog.match_index = r.match_index;
                    if (prog.next_index < r.match_index + 1) prog.next_index = r.match_index + 1;
                    try self.advanceCommit();
                    if (self.role != .leader) return; // applied our own removal
                    try self.advanceReads();
                    try self.replicateTo(env.from);
                } else if (r.reject_index > 0 and r.reject_index > prog.match_index) {
                    prog.next_index = @min(r.reject_index, self.log.lastIndex() + 1);
                    try self.replicateTo(env.from);
                }
            },
            .read_response => |r| {
                const l = &self.role.leader;
                const prog = l.progress.getPtr(env.from) orelse return;
                if (r.seq > prog.read_ack) prog.read_ack = r.seq;
                try self.advanceReads();
            },
            .snapshot_response => |r| {
                if (!r.ok) return; // follower retries via heartbeat probes
                const l = &self.role.leader;
                const inflight = (l.snapshot_inflight.fetchRemove(env.from) orelse return).value;
                const prog = l.progress.getPtr(env.from) orelse return;
                prog.match_index = inflight.last_index;
                prog.next_index = inflight.last_index + 1;
                try self.advanceCommit();
                if (self.role != .leader) return; // applied our own removal
                try self.advanceReads();
                try self.replicateTo(env.from);
            },
            .client_request => |*c| {
                try self.onClientRequest(c.reply_to, c.id, &c.request);
            },
            // Leaders never receive legitimate responses (local completions
            // bypass messages; forwarded answers return to their forwarder).
            .client_response => {},
            .campaign_response, .read => {},
        }
    }

    /// Route one client request by role: the leader serves it, a follower
    /// with a known leader forwards it (deduped at the forwarder so a retry
    /// in flight never reaches the leader twice), everyone else aborts.
    /// Shared by the network message path and the local client-port
    /// injector so both behave identically.
    fn onClientRequest(self: *Node, reply_to: NodeID, id: RequestID, request: *Request) !void {
        switch (self.role) {
            .leader => try self.serveClientRequest(reply_to, id, request),
            .candidate => try self.completeClient(reply_to, id, .{ .err = .abort }),
            .follower => |*f| {
                const leader = f.leader orelse {
                    try self.completeClient(reply_to, id, .{ .err = .abort });
                    return;
                };
                // Relay, not a cache: a retry inside the forward window is
                // presumed in flight and dropped (the first answer will
                // come); after the window it is forwarded again, because
                // the original may have been lost (stale term / dropped
                // message) and the leader's dedup is the only authority on
                // applied-or-not. Caching here instead would poison the id
                // until a role change. Rewrite reply_to to ourselves: the
                // leader answers us and we complete it locally.
                if (f.forwarded.get(id)) |sent_ms| {
                    if (self.now_ms - sent_ms < self.config.client_timeout_ms) {
                        self.metrics.requests_deduped += 1; // in-flight retry
                        return;
                    }
                }
                var duped = try request.clone(self.allocator);
                errdefer duped.deinit(self.allocator);
                try self.send(leader, .{ .client_request = .{ .reply_to = self.id, .id = id, .request = duped } });
                try f.forwarded.put(self.allocator, id, self.now_ms);
            },
        }
    }

    /// Local (in-process/TCP client port) entrypoint: behaves exactly like
    /// a request received over the network from `reply_to` (local client).
    pub fn localClientRequest(self: *Node, id: RequestID, request: *Request) !void {
        try self.onClientRequest(types.local_client, id, request);
    }

    /// Fail a locally-injected request client-visibly (pump-side delivery
    /// failure). The dedup cache marks it done, so a retry gets the abort
    /// back immediately instead of hanging.
    pub fn abortClient(self: *Node, id: RequestID) !void {
        try self.completeClient(types.local_client, id, .{ .err = .abort });
    }

    /// Serve one client request as leader, preserving the origin for replies.
    /// Duplicate ids never reach the log twice: in-flight retries are
    /// dropped silently (the original completion answers), completed ones
    /// replay from the dedup cache.
    fn serveClientRequest(self: *Node, reply_to: NodeID, id: RequestID, request: *Request) !void {
        switch (request.*) {
            .write => |cmd| {
                _ = self.propose(cmd, reply_to, id) catch |err| switch (err) {
                    // Duplicate while the original executes: answer a
                    // retryable abort immediately (the client re-asks; the
                    // dedup cache eventually replays the real outcome).
                    // Silent dropping would strand a TCP handler until its
                    // timeout for no reason.
                    error.RequestInFlight => try self.respond(reply_to, id, .{ .err = .abort }),
                    else => return err,
                };
            },
            .read => |cmd| {
                self.clientRead(cmd, reply_to, id) catch |err| switch (err) {
                    error.RequestInFlight => try self.respond(reply_to, id, .{ .err = .abort }),
                    else => return err,
                };
            },
            .status => {
                try self.respond(reply_to, id, .{ .status = .{
                    .leader = self.id,
                    .term = self.term,
                    .commit_index = self.log.commit_index,
                    .applied_index = self.applied_index,
                } });
            },
        }
    }
};
