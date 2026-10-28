//! Deterministic Raft cluster simulator (toydb `testscripts/node` analogue).
//!
//! Owns N nodes, each with its own furnace DB + state machine + Raft node.
//! Time advances in explicit `tick` rounds (inbox drain, timers, delivery),
//! links can drop or isolate nodes, and nodes can be killed/restarted from
//! their on-disk state. No threads, no sockets, no wall clock: every
//! scenario test below is fully deterministic.
//!
//! # 为什么需要一个确定性模拟器
//!
//! Raft 的难点不在单节点逻辑，而在多节点交互 + 崩溃 + 网络分区的
//! 组合爆炸。直接用真实 socket 测试，时序非确定，bug 无法复现、无法
//! 缩小。Cluster 把 N 个 Node 放进同一进程，用显式 `tick` 推进逻辑
//! 时钟，所有消息经 `deliver()` 受 `down`/`isolated` 控制，同一 seed
//! 下场景可无限重放、逐步调试。它既是测试 oracle，也是生产时序的镜像：
//! `tick_ms` 与 Node.now_ms 走同一条代码路径，生产 pump 只需保证间隔
//! `<= tick_ms`，liveness 才不会退化（safety 永不受 pump 速度影响）。
//!
//! # 比喻
//!
//! 像一个"沙盘推演室"：所有节点是棋子，时钟是发令枪，链路开关是闸门。
//! 想复现某次脑裂，只需记下 seed 与操作序列重新跑一遍，就能把现场
//! 从头到尾重演。真实网络只是同一套规则的"慢速版"。
//!
//! # 明确不做
//!
//! - 不做并发/多线程：所有节点串行 tick，无数据竞争；线程安全问题
//!   由 `raft_net` 单独承担。
//! - 不模拟网络延迟/乱序：消息在同一 tick 内尽力投递；延迟由超时
//!   自然覆盖，乱序不模拟（Raft 只要求 at-most-once + 丢失容忍）。
//! - 不做成员变更的网络引导：`joinNode` 要求调用方先 `saveVoters`，
//!   Cluster 只编排节点的打开/关闭。
//! - 不拥有 `base_dir` 之外的清理：测试自己 `deleteTree`。
//! - 不在 Cluster 内写业务 oracle 之外的逻辑：它只提供推进与观测。
//!
//! # 不变量
//!
//! - ids 固定为 `1..size`；成员关系静态全连接（`down` 不移除 slot，
//!   `restart` 复用原目录）。
//! - `now_ms` 单调递增，每次 `tick()` 恰好 `+tick_ms`。
//! - 消息只在 `tick()` 的投递阶段跨节点；Node 本身从不直接互调。
//! - `down` 节点的 outbox 被丢弃；`isolated` 双向丢弃。
//! - `leader()` 只有在恰有一个活节点自认为 leader 时返回 Some，避免
//!   把 split-brain 误报为单 leader。
//! - `waitApplied` 以 leader 的当前 voter 集合为准，removed/joining 节点
//!   不参与 quorum 计数。
//!
//! # 布局 (ASCII)
//!
//!    Cluster
//!    +------------------+----------------------------------+
//!    | allocator / io   | base_dir (owned)                 |
//!    | config / seed    | size (1..size)                   |
//!    | now_ms           | logical clock (ms)               |
//!    | nodes            | HashMap<NodeID, *Node>           |
//!    | stores / dbs     | HashMap<NodeID, *...>            |
//!    | dirs             | HashMap<NodeID, []u8>            |
//!    | down / isolated  | HashMap<NodeID, void>            |
//!    | next_req_id      | client request id counter        |
//!    +------------------+----------------------------------+
//!
//!    tick() 一轮:
//!      now_ms += tick_ms
//!      for live nodes: node.tick(now_ms)        // drain inbox + timers
//!      for each node: takeOutbox -> deliver()  // drop if down/isolated
//!
//!    kill/restart: 关闭句柄但保留目录；restart 从磁盘恢复。

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const node_mod = @import("raft_node.zig");
const store_mod = @import("raft_store.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

pub const NodeID = types.NodeID;
pub const Index = types.Index;
pub const Node = node_mod.Node;
pub const Config = node_mod.Config;

/// Deterministic in-process Raft cluster: N nodes on one logical clock,
/// with kill/restart/isolate/heal controls. Test oracle + timing mirror.
pub const Cluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // owned
    seed: u64,
    config: Config,
    size: usize, // fixed cluster membership count (ids 1..=size)
    nodes: std.AutoHashMapUnmanaged(NodeID, *Node),
    stores: std.AutoHashMapUnmanaged(NodeID, *store_mod.FurnaceStateMachine),
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    isolated: std.AutoHashMapUnmanaged(NodeID, void),
    next_req_id: u64,
    /// Deterministic logical clock (ms): every `tick()` advances all live
    /// nodes by exactly `config.tick_ms`. Same code path as wall time on
    /// TCP — the simulator IS the timing oracle for production.
    now_ms: i64 = 0,

    /// Create `n` nodes (`1..=n`) with identical config under `base_dir`.
    pub fn open(
        allocator: std.mem.Allocator,
        io: std.Io,
        base_dir: []const u8,
        n: usize,
        config: Config,
        seed: u64,
    ) !*Cluster {
        std.debug.assert(n >= 1);
        // Own every allocation before create so a single cleanup point
        // suffices: two overlapping errdefers here used to double-destroy
        // on open failure (latent until a failing-open test existed).
        const base = try allocator.dupe(u8, base_dir);
        const self = allocator.create(Cluster) catch |e| {
            allocator.free(base);
            return e;
        };
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = base,
            .seed = seed,
            .config = config,
            .size = n,
            .nodes = .empty,
            .stores = .empty,
            .dbs = .empty,
            .dirs = .empty,
            .down = .empty,
            .isolated = .empty,
            .next_req_id = 1,
        };
        errdefer {
            self.closeParts();
            allocator.free(self.base_dir);
            allocator.destroy(self);
        }
        const dir = std.Io.Dir.cwd();
        dir.createDirPath(io, base_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        var id: NodeID = 1;
        while (id <= n) : (id += 1) {
            try self.addNode(id);
        }
        return self;
    }

    fn nodeDirName(self: *Cluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    /// Static membership: every node peers with all ids except itself,
    /// regardless of liveness (down/restarted nodes keep their slot).
    fn peerList(self: *Cluster, id: NodeID) ![]NodeID {
        var out: std.ArrayList(NodeID) = .empty;
        errdefer out.deinit(self.allocator);
        var pid: NodeID = 1;
        while (pid <= self.size) : (pid += 1) {
            if (pid != id) try out.append(self.allocator, pid);
        }
        return out.toOwnedSlice(self.allocator);
    }

    fn addNode(self: *Cluster, id: NodeID) !void {
        const gpa = self.allocator;
        const dir = std.Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        // Paired with the `free(dirname)` errdefer above: unlink first,
        // then the outer errdefer frees the buffer exactly once (it runs
        // on every failure path, whether or not the put succeeded).
        errdefer _ = self.dirs.fetchRemove(id);
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    fn closeParts(self: *Cluster) void {
        var nit = self.nodes.valueIterator();
        while (nit.next()) |np| np.*.close();
        self.nodes.deinit(self.allocator);
        var sit = self.stores.valueIterator();
        while (sit.next()) |sp| sp.*.close();
        self.stores.deinit(self.allocator);
        var dit = self.dbs.valueIterator();
        while (dit.next()) |dp| dp.*.close();
        self.dbs.deinit(self.allocator);
        var rit = self.dirs.valueIterator();
        while (rit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.down.deinit(self.allocator);
        self.isolated.deinit(self.allocator);
    }

    /// Release every node/store/directory owned by the cluster and free the
    /// cluster object itself.
    /// Why: close is the single owner-release path; leaking it leaks every
    /// node handle plus its on-disk directory. Called by tests and by
    /// NetNode teardown; the directory itself is left for the caller to
    /// delete (Cluster never owns cleanup outside base_dir).
    /// Contract: after close `self` is poisoned (`undefined`) and must not
    /// be touched; no errors (best-effort, nodes already closed).
    /// Interaction: closes each `raft_node.Node`, frees stores/dbs/dirs and
    /// the allocator-owned base_dir.
    pub fn close(self: *Cluster) void {
        self.closeParts();
        self.allocator.free(self.base_dir);
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    fn isUp(self: *Cluster, id: NodeID) bool {
        return self.nodes.contains(id) and !self.down.contains(id);
    }

    /// One deterministic round: advance the logical clock, tick every live
    /// node at the new time, then deliver all outboxes subject to
    /// down/isolated drops.
    pub fn tick(self: *Cluster) !void {
        self.now_ms += @as(i64, self.config.tick_ms);
        var it = self.nodes.iterator();
        while (it.next()) |*kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            try kv.value_ptr.*.tick(self.now_ms);
        }
        var it2 = self.nodes.iterator();
        while (it2.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) {
                var dropped = kv.value_ptr.*.takeOutbox();
                for (dropped.items) |*e| e.deinit(self.allocator);
                dropped.deinit(self.allocator);
                continue;
            }
            var out = kv.value_ptr.*.takeOutbox();
            defer out.deinit(self.allocator);
            for (out.items) |*e| {
                // Transfer ownership into deliver(); it either routes or frees.
                var env = e.*;
                e.* = undefined;
                try self.deliver(&env);
            }
        }
    }

    /// Advance the deterministic cluster by exactly `n` rounds.
    /// Why: convenience for test harnesses; semantically n calls to
    /// `tick()`, preserving clock increments and delivery ordering, so a
    /// scenario can be expressed as "run N rounds" without a manual loop.
    /// Contract: n == 0 is a no-op; any tick error propagates immediately.
    /// Interaction: drives every live node via `raft_node.Node.tick` and
    /// delivers outboxes through the same down/isolated filters as `tick`.
    pub fn tickN(self: *Cluster, n: usize) !void {
        var i: usize = 0;
        while (i < n) : (i += 1) try self.tick();
    }

    fn deliver(self: *Cluster, env: *message.Envelope) !void {
        const drop = !self.isUp(env.from) or !self.isUp(env.to) or
            self.isolated.contains(env.from) or self.isolated.contains(env.to);
        if (drop) {
            env.deinit(self.allocator);
            return;
        }
        const target = self.nodes.get(env.to) orelse {
            env.deinit(self.allocator);
            return;
        };
        const owned = env.*;
        env.* = undefined;
        target.receive(owned) catch |err| {
            var m = owned;
            m.deinit(self.allocator);
            return err;
        };
    }

    /// Live leader id, if exactly one node considers itself leader.
    pub fn leader(self: *Cluster) ?NodeID {
        var found: ?NodeID = null;
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            if (!kv.value_ptr.*.isLeader()) continue;
            if (found != null) return null; // split brain: no single leader
            found = kv.key_ptr.*;
        }
        return found;
    }

    /// Summed Raft counters over live nodes (killed nodes take their share
    /// with them; use lower bounds, not exact values, in assertions).
    pub fn raftMetrics(self: *Cluster) node_mod.RaftMetrics {
        var acc = node_mod.RaftMetrics{};
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            kv.value_ptr.*.metrics.addInto(&acc);
        }
        return acc;
    }

    /// Tick until a single leader emerges (bounded; deterministic).
    pub fn runUntilLeader(self: *Cluster, max_rounds: usize) !NodeID {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            if (self.leader()) |id| return id;
            try self.tick();
        }
        return error.NoLeader;
    }

    /// Propose a write command on the current leader.
    pub fn propose(self: *Cluster, command: []const u8) !struct { leader: NodeID, index: Index, id: u64 } {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = node.propose(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx, .id = id };
    }

    /// Result of a membership proposal (named: anonymous struct returns are
    /// distinct types and cannot unify across wrappers).
    pub const ConfResult = struct { leader: NodeID, index: Index };

    /// Propose a single-step voter add on the current leader (link the new
    /// node's transport first — see `joinNode`).
    pub fn proposeConfAdd(self: *Cluster, node: NodeID, addr: []const u8) !ConfResult {
        return self.proposeConf(.add, node, addr);
    }

    /// Propose a single-step voter remove on the current leader.
    pub fn proposeConfRemove(self: *Cluster, node: NodeID) !ConfResult {
        return self.proposeConf(.remove, node, "");
    }

    fn proposeConf(self: *Cluster, op: types.ConfOp, node: NodeID, addr: []const u8) !ConfResult {
        const lid = self.leader() orelse return error.NoLeader;
        const ldr = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = ldr.proposeConfChange(op, node, addr, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx };
    }

    /// Add a node to the cluster transport as a NON-VOTER, persisting
    /// `initial_voters` (the current membership) as its config: it follows
    /// the log passively — never campaigns — until a committed conf change
    /// adds it. This mirrors production join semantics (the fresh node
    /// must not invent a self-vote for a cluster that has not admitted it).
    pub fn joinNode(self: *Cluster, id: NodeID, initial_voters: []const types.Voter) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        const dir = std.Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        // Seed the voter table on disk first: Node.open prefers persisted
        // voters over its args, so the node opens WITHOUT a self-vote.
        {
            const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
            defer db.close();
            try persist.saveVoters(kv_mod.fromDb(db), gpa, 0, initial_voters);
        }
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    /// Snapshot of the current leader's voter list (owned; sorted).
    pub fn currentVoters(self: *Cluster, gpa: std.mem.Allocator) ![]types.Voter {
        const lid = self.leader() orelse return error.NoLeader;
        return self.nodes.get(lid).?.voters(gpa);
    }

    /// Tick until some live node has committed `index`.
    pub fn waitCommitted(self: *Cluster, index: Index, max_rounds: usize) !void {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                if (kv.value_ptr.*.log.commit_index >= index) return;
            }
            try self.tick();
        }
        return error.Timeout;
    }

    /// Tick until every voter of the leader's CURRENT config applied
    /// `index` (bounded).
    ///
    /// Membership-aware on purpose: after a conf change, removed nodes no
    /// longer receive entries (their applied_index freezes) and joining
    /// nodes are still catching up, so "every live node" is both too
    /// strict (removed laggards time it out) and too loose (a joining
    /// non-voter could satisfy the quorum count). The leader is the
    /// authority on the committed config; a quorum of IT must have applied.
    pub fn waitApplied(self: *Cluster, index: Index, max_rounds: usize) !void {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            const lid = self.leader();
            if (lid) |leader_id| {
                const ldr = self.nodes.get(leader_id).?;
                const quorum = ldr.clusterSize() / 2 + 1;
                var checked: usize = 0;
                var done = true;
                var it = self.nodes.iterator();
                while (it.next()) |kv| {
                    const id = kv.key_ptr.*;
                    if (!self.isUp(id)) continue;
                    if (self.isolated.contains(id)) continue;
                    if (!ldr.voter_addrs.contains(id)) continue;
                    checked += 1;
                    if (kv.value_ptr.*.applied_index < index) done = false;
                }
                if (checked >= quorum and done) return;
            }
            try self.tick();
        }
        return error.Timeout;
    }

    /// Full linearizable read from the current leader (bounded).
    pub fn readOnLeader(self: *Cluster, command: []const u8, max_rounds: usize) ![]u8 {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        node.clientRead(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        const Outcome = enum { pending, ok, aborted, unexpected };
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            try self.tick();
            var outcome: Outcome = .pending;
            var out: []u8 = &.{};
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                var resps = kv.value_ptr.*.takeResponses();
                defer resps.deinit(self.allocator);
                // Every drained response is consumed exactly once.
                for (resps.items) |*r| {
                    defer r.deinit(self.allocator);
                    if (outcome != .pending or r.id != id) continue;
                    switch (r.response) {
                        .read => |b| {
                            out = self.allocator.dupe(u8, b) catch {
                                outcome = .aborted;
                                continue;
                            };
                            outcome = .ok;
                        },
                        .err => outcome = .aborted,
                        else => outcome = .unexpected,
                    }
                }
            }
            switch (outcome) {
                .pending => {},
                .ok => return out,
                .aborted => return error.Aborted,
                .unexpected => return error.UnexpectedResponse,
            }
        }
        return error.Timeout;
    }

    /// Crash a node: close handles, keep its directory for restart.
    pub fn kill(self: *Cluster, id: NodeID) !void {
        const kv = self.nodes.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        const skv = self.stores.fetchRemove(id).?;
        skv.value.close();
        const dkv = self.dbs.fetchRemove(id).?;
        dkv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// Restart a killed node from its on-disk state.
    pub fn restart(self: *Cluster, id: NodeID) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const gpa = self.allocator;
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    /// Symmetrically partition one node away (drops both directions).
    pub fn isolate(self: *Cluster, id: NodeID) !void {
        try self.isolated.put(self.allocator, id, {});
    }

    /// Reconnect a previously isolated node by removing it from the
    /// isolated set.
    /// Why: heal is the inverse of `isolate`; once removed, both directions
    /// of message flow resume on the next `tick`/`deliver`.
    /// Contract: no-op if `id` was never isolated; never fails; does not
    /// resurrect a killed node (use `restart` for that).
    /// Interaction: only mutates the `isolated` map; node liveness (`down`)
    /// is untouched.
    pub fn heal(self: *Cluster, id: NodeID) void {
        _ = self.isolated.fetchRemove(id);
    }

    /// Drain one node's completed client responses (caller frees list shell;
    /// entries are moved out and must be deinited by the caller).
    pub fn takeResponses(self: *Cluster, id: NodeID) std.ArrayList(message.ClientResponse) {
        const node = self.nodes.get(id) orelse return .empty;
        return node.takeResponses();
    }

    /// Direct (possibly stale) read from one node's state machine.
    pub fn readLocal(self: *Cluster, id: NodeID, command: []const u8) ![]u8 {
        const store = self.stores.get(id) orelse return error.UnknownNode;
        var sm = store.stateMachine();
        return sm.read(sm.ctx, command);
    }
};

// Loopback-fast timing (NOT production): same wall-clock behavior as the
// old 10/20/4-tick config at ~2ms pumps. Production defaults in Config
// stay WAN-sane; the simulator is timing-agnostic either way.
const test_config: Config = .{
    .election_timeout_min_ms = 40,
    .election_timeout_max_ms = 80,
    .heartbeat_interval_ms = 10,
    .max_append_entries = 100,
    .snapshot_threshold = 0, // disabled unless a test opts in
    // Snapshot resends need to fit inside test deadlines (production
    // default is tens of seconds); logical clock here, so 200ms = 20 ticks.
    .snapshot_retry_ms = 200,
};

fn openTestCluster(gpa: std.mem.Allocator, io: std.Io, base_dir: []const u8, n: usize, seed: u64) !*Cluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base_dir) catch {};
    return Cluster.open(gpa, io, base_dir, n, test_config, seed);
}

fn writeKeys(c: *Cluster, gpa: std.mem.Allocator, start: usize, count: usize) !void {
    var i: usize = 0;
    while (i < count) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "k{d:0>3}", .{start + i});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{start + i});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
    }
}

fn readKey(c: *Cluster, gpa: std.mem.Allocator, id: NodeID, key: []const u8) !?[]u8 {
    const q = try store_mod.encodeGet(gpa, key);
    defer gpa.free(q);
    const raw = try c.readLocal(id, q);
    defer gpa.free(raw);
    if (raw.len < 1 or raw[0] == 0) return null;
    const vl = try util.decodeUvarint(raw[1..]);
    const vs = try util.checkedSlice(raw, 1 + vl.len, vl.value);
    return try gpa.dupe(u8, vs);
}

test "cluster single node elects and serves" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c1-001";
    var c = try openTestCluster(gpa, io, base, 1, 11);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(60);
    try std.testing.expectEqual(@as(NodeID, 1), lid);
    const op = try store_mod.encodeSet(gpa, "hello", "world");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 100);
    try c.waitApplied(p.index, 100);
    const q = try store_mod.encodeGet(gpa, "hello");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 100);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqualStrings("world", got[2..]);
    // Status from the leader.
    const node = c.nodes.get(lid).?;
    try node.clientStatus(types.local_client, 999);
    try c.tickN(5);
    var resps = c.takeResponses(lid);
    defer {
        for (resps.items) |*r| r.deinit(gpa);
        resps.deinit(gpa);
    }
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expect(resps.items[0].response == .status);
    try std.testing.expectEqual(lid, resps.items[0].response.status.leader);
    // Metrics observed the same story: one election won, entries applied,
    // one read served, heartbeats flowing (single node still ticks them).
    const m = c.raftMetrics();
    try std.testing.expectEqual(@as(u64, 1), m.elections_won);
    try std.testing.expect(m.elections_started >= 1);
    try std.testing.expect(m.entries_applied >= 2); // noop + write
    try std.testing.expectEqual(@as(u64, 1), m.reads_served);
}

test "cluster three nodes elect one leader" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c3-001";
    var c = try openTestCluster(gpa, io, base, 3, 22);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    // Exactly one leader, all terms agree.
    var leaders: usize = 0;
    var term: u64 = 0;
    var it = c.nodes.iterator();
    while (it.next()) |kv| {
        if (kv.value_ptr.*.isLeader()) leaders += 1;
        if (term == 0) {
            term = kv.value_ptr.*.term;
        } else {
            try std.testing.expectEqual(term, kv.value_ptr.*.term);
        }
    }
    try std.testing.expectEqual(@as(usize, 1), leaders);
    _ = lid;
    // Followers know the leader after heartbeats.
    try c.tickN(8);
    var it2 = c.nodes.iterator();
    while (it2.next()) |kv| {
        if (kv.value_ptr.*.isLeader()) continue;
        try std.testing.expectEqual(c.leader(), kv.value_ptr.*.leaderId());
    }
}

test "cluster replicates to all nodes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c3repl-001";
    var c = try openTestCluster(gpa, io, base, 3, 33);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 10);
    // Every node (including followers, read directly) converged.
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k007")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v7", v);
    }
}

test "cluster forwards follower client requests" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cfwd-001";
    var c = try openTestCluster(gpa, io, base, 3, 44);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try c.tickN(8); // let followers learn the leader
    // Pick a follower and inject a client request envelope as the harness.
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const follower = c.nodes.get(fid).?;
    try std.testing.expect(follower.leaderId() != null);
    const op = try store_mod.encodeSet(gpa, "fw", "1");
    defer gpa.free(op);
    try follower.receive(.{
        .from = types.local_client,
        .to = fid,
        .term = follower.term,
        .message = .{ .client_request = .{ .reply_to = types.local_client, .id = 4242, .request = .{ .write = try gpa.dupe(u8, op) } } },
    });
    // Run until the follower completes the forwarded write.
    var done = false;
    var i: usize = 0;
    while (i < 200 and !done) : (i += 1) {
        try c.tick();
        var resps = c.takeResponses(fid);
        defer resps.deinit(gpa);
        for (resps.items) |*r| {
            if (r.id == 4242) {
                try std.testing.expect(r.response == .write);
                r.deinit(gpa);
                done = true;
            } else {
                r.deinit(gpa);
            }
        }
    }
    try std.testing.expect(done);
    const v = (try readKey(c, gpa, lid, "fw")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("1", v);
}

test "cluster re-elects after leader kill and heals on restart" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-ckill-001";
    var c = try openTestCluster(gpa, io, base, 3, 55);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid1 = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 5);
    try c.kill(lid1);
    const lid2 = try c.runUntilLeader(150);
    try std.testing.expect(lid2 != lid1);
    try writeKeys(c, gpa, 5, 5);
    // Restart the old leader; it must catch up without diverging.
    try c.restart(lid1);
    try c.tickN(120);
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k009")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v9", v);
    }
    // Exactly one leader again.
    try std.testing.expect(c.leader() != null);
}

test "cluster minority stalls while majority proceeds" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cpart-001";
    var c = try openTestCluster(gpa, io, base, 3, 66);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    // Isolate a follower: majority keeps committing.
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    try c.isolate(fid);
    try writeKeys(c, gpa, 3, 4);
    // Isolated node is stale.
    const stale = try readKey(c, gpa, fid, "k006");
    try std.testing.expect(stale == null);
    if (stale) |s| gpa.free(s);
    // Heal: stale node converges (terms settle first).
    c.heal(fid);
    try c.tickN(150);
    const v = (try readKey(c, gpa, fid, "k006")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v6", v);
    try std.testing.expect(c.leader() != null);
}

test "cluster snapshot transfers to lagging follower" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-csnap-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 8;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 77);
    defer c.close();
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 5);
    // Isolate a follower, then advance the majority past snapshots.
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    try c.isolate(fid);
    try writeKeys(c, gpa, 5, 40);
    // Leader compacted its log via snapshots.
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.base_index > 0);
    c.heal(fid);
    // Lagging follower converges (snapshot install + catch-up).
    try c.tickN(300);
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k044")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v44", v);
    }
    const healed = c.nodes.get(fid).?;
    try std.testing.expect(healed.log.base_index > 0);
    // Kill + restart the leader: snapshot state must survive the restart.
    const lid3 = c.leader().?;
    try c.kill(lid3);
    try c.restart(lid3);
    try c.tickN(200);
    try std.testing.expect(c.leader() != null);
    const rebooted = c.nodes.get(lid3).?;
    try std.testing.expect(rebooted.log.base_index > 0);
    var jd: NodeID = 1;
    while (jd <= 3) : (jd += 1) {
        const v = (try readKey(c, gpa, jd, "k044")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v44", v);
    }
}

test "cluster conf change adds a voter end-to-end" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cadd-001";
    var c = try openTestCluster(gpa, io, base, 3, 31);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    // A joining node starts as a NON-voter seeded with the live config: it
    // follows passively and never campaigns for a cluster it is not in.
    const voters = try c.currentVoters(gpa);
    defer Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const joined = c.nodes.get(4).?;
    try std.testing.expect(!joined.isVoter());
    // Single-step add commits and activates everywhere.
    const add = try c.proposeConfAdd(4, "10.0.0.4:9004");
    try c.waitCommitted(add.index, 300);
    try c.waitApplied(add.index, 300);
    // waitApplied may return on the OLD config before node 4 has the entry
    // (the leader starts replicating only after applying the add itself):
    // tick until the new voter has applied its own admission.
    var spins: usize = 0;
    while (!joined.isVoter() and spins < 300) : (spins += 1) try c.tick();
    try std.testing.expect(joined.isVoter());
    try std.testing.expectEqual(@as(usize, 4), c.nodes.get(c.leader().?).?.clusterSize());
    // The new voter replicates and serves reads.
    try writeKeys(c, gpa, 3, 3);
    const v = (try readKey(c, gpa, 4, "k005")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v5", v);
    // Membership (with the conf addr) survives a restart: persisted voters
    // win over boot-time peer args.
    try c.kill(4);
    try c.restart(4);
    try c.tickN(60);
    const rebooted = c.nodes.get(4).?;
    try std.testing.expect(rebooted.isVoter());
    const v2 = (try readKey(c, gpa, 4, "k005")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("v5", v2);
}

test "cluster conf change removes a follower and it stays out" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-crm-001";
    var c = try openTestCluster(gpa, io, base, 3, 41);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const rm = try c.proposeConfRemove(fid);
    try c.waitCommitted(rm.index, 300);
    try c.waitApplied(rm.index, 300);
    try std.testing.expectEqual(@as(usize, 2), c.nodes.get(lid).?.clusterSize());
    try std.testing.expect(!c.nodes.get(lid).?.voter_addrs.contains(fid));
    // The removed node stops receiving as soon as the removal commits on
    // the leader (commit info only flows to current voters), so it may
    // never learn about its own removal — standard Raft leaves it running
    // but toothless: the up-to-dateness rule denies it every vote (any
    // voter that committed the removal has a longer log), so it can only
    // bump terms, never win. Operators decommission it; do that here.
    try c.kill(fid);
    try c.tickN(120);
    try std.testing.expect(c.leader() != null);
    // The surviving pair still commits.
    try writeKeys(c, gpa, 3, 2);
}

test "cluster leader removing itself hands off to the survivors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cself-001";
    var c = try openTestCluster(gpa, io, base, 3, 51);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    const rm = try c.proposeConfRemove(lid);
    try c.waitCommitted(rm.index, 300);
    // It steps down on apply (client abort visible); survivors elect.
    try c.tickN(120);
    const old = c.nodes.get(lid).?;
    try std.testing.expect(!old.isLeader());
    try std.testing.expect(!old.isVoter());
    const lid2 = try c.runUntilLeader(300);
    try std.testing.expect(lid2 != lid);
    try std.testing.expectEqual(@as(usize, 2), c.nodes.get(lid2).?.clusterSize());
    try writeKeys(c, gpa, 3, 2);
}

test "cluster snapshot install carries membership to a new voter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-csnapmem-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 8;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 61);
    defer c.close();
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    const voters = try c.currentVoters(gpa);
    defer Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const add = try c.proposeConfAdd(4, "10.0.0.4:9004");
    try c.waitCommitted(add.index, 300);
    try c.waitApplied(add.index, 300);
    // Kill the new voter while the majority compacts past its position.
    try c.kill(4);
    try writeKeys(c, gpa, 3, 40);
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.base_index > add.index);
    try c.restart(4);
    try c.tickN(600);
    const joiner = c.nodes.get(4).?;
    try std.testing.expect(joiner.isVoter());
    const v = (try readKey(c, gpa, 4, "k042")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v42", v);
}

test "cluster dedups retried client writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cdedup-001";
    var c = try openTestCluster(gpa, io, base, 3, 71);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const leader = c.nodes.get(lid).?;
    const op = try store_mod.encodeSet(gpa, "dk", "dv");
    defer gpa.free(op);
    const idx = try leader.propose(op, types.local_client, 9001);
    // Retry while in flight: refused loudly, not appended.
    try std.testing.expectError(error.RequestInFlight, leader.propose(op, types.local_client, 9001));
    try c.waitCommitted(idx, 200);
    try c.waitApplied(idx, 200);
    // Discard the answer (simulates a shed/lost client response).
    {
        var lost = leader.takeResponses();
        defer lost.deinit(gpa);
        for (lost.items) |*r| r.deinit(gpa);
    }
    // A retry with the SAME id but a DIFFERENT command replays the cached
    // outcome: same index, zero new log entries, nothing re-applied.
    const op2 = try store_mod.encodeSet(gpa, "dk2", "nope");
    defer gpa.free(op2);
    const last_before = leader.log.lastIndex();
    const idx2 = try leader.propose(op2, types.local_client, 9001);
    try std.testing.expectEqual(idx, idx2);
    try std.testing.expectEqual(last_before, leader.log.lastIndex());
    var resps = leader.takeResponses();
    defer resps.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expectEqual(@as(u64, 9001), resps.items[0].id);
    try std.testing.expect(resps.items[0].response == .write);
    for (resps.items) |*r| r.deinit(gpa);
    try std.testing.expect(leader.metrics.requests_deduped >= 2);
}

test "cluster dedups retried forwarded requests" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cfwd-001";
    var c = try openTestCluster(gpa, io, base, 3, 81);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const follower = c.nodes.get(fid).?;
    const leader = c.nodes.get(lid).?;
    const last_before = leader.log.lastIndex();
    // Inject the same client request twice before any tick: the follower
    // forwards once (the in-window retry is presumed in flight) and the
    // leader's dedup backstops any duplicate — one log entry, one answer.
    var copies: usize = 0;
    while (copies < 2) : (copies += 1) {
        const env = message.Envelope{
            .from = types.local_client,
            .to = fid,
            .term = follower.term,
            .message = .{ .client_request = .{
                .reply_to = types.local_client,
                .id = 777,
                .request = .{ .write = try store_mod.encodeSet(gpa, "fk", "fv") },
            } },
        };
        try follower.receive(env);
    }
    try c.tickN(300);
    try std.testing.expectEqual(last_before + 1, leader.log.lastIndex());
    var resps = follower.takeResponses();
    defer resps.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expectEqual(@as(u64, 777), resps.items[0].id);
    for (resps.items) |*r| r.deinit(gpa);
    // The leader deduped the in-flight duplicate (the follower may also
    // have suppressed it). At least one node saw a duplicate.
    try std.testing.expect(leader.metrics.requests_deduped + follower.metrics.requests_deduped >= 1);
    const v = (try readKey(c, gpa, fid, "fk")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("fv", v);
}

test "cluster linearizable reads see committed writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cread-001";
    var c = try openTestCluster(gpa, io, base, 3, 88);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "rk", "rv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 200);
    const q = try store_mod.encodeGet(gpa, "rk");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 200);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqualStrings("rv", got[2..]);
}

test "cluster uncommitted write is lost on leader failover" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cquorum-001";
    var c = try openTestCluster(gpa, io, base, 3, 101);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "q", "1");
    defer gpa.free(op);
    const p = try c.propose(op);
    // Kill the leader before any replication round runs: the write reached
    // only one node, so the new majority must NOT observe it as committed.
    try c.kill(lid);
    const lid2 = try c.runUntilLeader(150);
    try std.testing.expect(lid2 != lid);
    const q = try store_mod.encodeGet(gpa, "q");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 200);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0); // absent: never committed
    _ = p;
}

test "cluster two nodes commit only with both" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c2quorum-002";
    var c = try openTestCluster(gpa, io, base, 2, 102);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "q", "1");
    defer gpa.free(op);
    const p = try c.propose(op);
    // With the follower reachable the write commits normally.
    try c.waitCommitted(p.index, 200);
    try c.waitApplied(p.index, 200);
    const other: NodeID = if (lid == 1) 2 else 1;
    const v = (try readKey(c, gpa, other, "q")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("1", v);
    // Isolating the follower stalls further commits (upper median would
    // wrongly commit on the leader alone).
    try c.isolate(other);
    const op2 = try store_mod.encodeSet(gpa, "q", "2");
    defer gpa.free(op2);
    const p2 = try c.propose(op2);
    var i: usize = 0;
    while (i < 30) : (i += 1) try c.tick();
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.commit_index < p2.index);
    c.heal(other);
    try c.waitCommitted(p2.index, 200);
}

// Deterministic chaos: seeded faults (kill/restart/partition) interleaved
// with writes, then full convergence + metrics assertions. Faults are
// bounded (max one node down) so a majority always exists somewhere; every
// fallible step has a round cap, so the test cannot hang.
test "cluster chaos converges with metrics" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cchaos-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 16;
    // Seed sweep: FURNACE_SEED=0 keeps the baked-in scenario bit-identical.
    const seed = util.testSeed(io, gpa);
    var c = try Cluster.open(gpa, io, base, 3, cfg, if (seed == 0) 20240 else seed);
    defer c.close();

    const Prng = struct {
        s: u64,
        fn below(self: *@This(), n: usize) usize {
            var x = self.s;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.s = x;
            return @as(usize, @intCast((x *% 2685821657736338717) % @as(u64, @intCast(n))));
        }
    };
    var rng = Prng{ .s = if (seed == 0) 0xC0FFEE else seed *% 0x9e3779b97f4a7c15 };
    // Acked writes every node must eventually show (key -> owned value).
    var expected: std.StringHashMapUnmanaged([]u8) = .empty;
    defer {
        var it = expected.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            gpa.free(kv.value_ptr.*);
        }
        expected.deinit(gpa);
    }
    // Every key ever proposed (acked or not): used only for cross-node
    // convergence, never for exact values. A timed-out write may still have
    // reached a majority and commit later, so exact assertions on unacked
    // writes are unsound; agreement across nodes is the real invariant.
    var touched: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var it2 = touched.iterator();
        while (it2.next()) |kv| gpa.free(kv.key_ptr.*);
        touched.deinit(gpa);
    }
    const noteTouched = struct {
        fn f(
            gpa2: std.mem.Allocator,
            touched2: *std.StringHashMapUnmanaged(void),
            key: []const u8,
        ) !void {
            if (touched2.contains(key)) return;
            try touched2.put(gpa2, try gpa2.dupe(u8, key), {});
        }
    }.f;
    var down: [3]bool = .{ false, false, false };
    var down_count: usize = 0;
    var isolated: [3]bool = .{ false, false, false };
    var ver: usize = 0;

    // Phase 1: elect, then 10 acked writes.
    _ = try c.runUntilLeader(200);
    var kidx: usize = 0;
    while (kidx < 10) : (kidx += 1) {
        ver += 1;
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{kidx});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        try noteTouched(gpa, &touched, k);
    }

    // Phase 2: 120 seeded chaos rounds over a DISJOINT key range
    // (ck100+): timed-out writes may commit later, so chaos keys get
    // convergence assertions only — never exact ones that could collide
    // with phase-1/3 pinned keys.
    var round: usize = 0;
    var key_cursor: usize = 100;
    const nkeys = 20;
    while (round < 120) : (round += 1) {
        // Deterministic leader kill once, mid-chaos, to force re-election.
        if (round == 60) {
            if (c.leader()) |lid| {
                if (down_count == 0) {
                    try c.kill(lid);
                    down[lid - 1] = true;
                    down_count += 1;
                }
            }
        }
        const r = rng.below(100);
        if (r < 30) {
            // Write (fire-and-wait briefly; touched always, exact never:
            // a timed-out write may still commit later).
            const k = 100 + (key_cursor % nkeys);
            key_cursor += 1;
            ver += 1;
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const ks = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{k});
            const vs = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
            const op = try store_mod.encodeSet(gpa, ks, vs);
            defer gpa.free(op);
            const p = c.propose(op) catch {
                try noteTouched(gpa, &touched, ks);
                try c.tickN(2);
                continue;
            };
            // Touched regardless of outcome; exact value recorded only if acked
            // (a timed-out write may still commit later — see note above).
            try noteTouched(gpa, &touched, ks);
            c.waitApplied(p.index, 25) catch {
                try c.tickN(2);
                continue;
            };
            // Acked: replace any previous expectation (owned copies only;
            // the stack buffers `ks`/`vs` never enter the map).
            if (expected.fetchRemove(ks)) |old| {
                gpa.free(old.key);
                gpa.free(old.value);
            }
            try expected.put(gpa, try gpa.dupe(u8, ks), try gpa.dupe(u8, vs));
            try c.tickN(2);
        } else if (r < 40) {
            // Kill (at most one down at a time).
            if (down_count > 0) {
                try c.tickN(2);
                continue;
            }
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (!c.nodes.contains(id)) {
                try c.tickN(2);
                continue;
            }
            c.kill(id) catch {
                try c.tickN(2);
                continue;
            };
            down[id - 1] = true;
            down_count += 1;
            try c.tickN(3);
        } else if (r < 50) {
            // Restart a down node.
            var id: ?NodeID = null;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (down[i]) {
                    id = @intCast(i + 1);
                    break;
                }
            }
            if (id) |nid| {
                c.restart(nid) catch {};
                down[nid - 1] = false;
                down_count -= 1;
            }
            try c.tickN(3);
        } else if (r < 60) {
            // Isolate a random up, non-isolated node.
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                const nid: NodeID = @intCast(i + 1);
                if (!down[i] and !isolated[i] and c.nodes.contains(nid)) {
                    cands[nc] = nid;
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.isolate(pick) catch {};
                isolated[pick - 1] = true;
            }
            try c.tickN(3);
        } else if (r < 70) {
            // Heal a random isolated node.
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (isolated[i]) {
                    cands[nc] = @intCast(i + 1);
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.heal(pick);
                isolated[pick - 1] = false;
            }
            try c.tickN(5);
        } else {
            try c.tickN(3);
        }
    }

    // Phase 3: heal + restart everything, elect, settle, verify.
    {
        var i: usize = 0;
        while (i < 3) : (i += 1) {
            const nid: NodeID = @intCast(i + 1);
            if (isolated[i]) {
                c.heal(nid);
                isolated[i] = false;
            }
            if (down[i]) {
                c.restart(nid) catch {};
                down[i] = false;
                down_count -= 1;
            }
        }
    }
    _ = try c.runUntilLeader(300);
    // Phase 2.5: deterministic snapshot drill. Isolate one follower for
    // 30 acked writes (> snapshot threshold 16), then heal it: its
    // next_index ends up behind the leader's compacted base, forcing a
    // real snapshot transfer on catch-up. Without this, fast timing heals
    // every lag via AppendEntries and the snapshot counters below stay
    // zero — the drill keeps the "chaos exercises snapshots" proof
    // deterministic instead of timing-lucky.
    {
        // Precondition (established by phase 3 just above): all nodes up,
        // one real quorum-backed leader. Isolate a follower for 30 acked
        // writes while the other two keep committing.
        const lid = c.leader() orelse return error.NoLeader;
        var lagger: NodeID = 0;
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            if (id != lid) {
                lagger = id;
                break;
            }
        }
        try std.testing.expect(lagger != 0);
        try c.isolate(lagger);
        isolated[lagger - 1] = true;
        var w: usize = 0;
        while (w < 30) : (w += 1) {
            ver += 1;
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{200 + w});
            const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
            const op = try store_mod.encodeSet(gpa, k, v);
            defer gpa.free(op);
            try noteTouched(gpa, &touched, k);
            const p = try c.propose(op);
            try c.waitCommitted(p.index, 300);
            try c.waitApplied(p.index, 300);
            if (expected.fetchRemove(k)) |old| {
                gpa.free(old.key);
                gpa.free(old.value);
            }
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        }
        c.heal(lagger);
        isolated[lagger - 1] = false;
        try c.tickN(5);
    }
    var f: usize = 0;
    while (f < 5) : (f += 1) {
        ver += 1;
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{30 + f});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        try noteTouched(gpa, &touched, k);
    }
    // One linearizable read (also proves reads_served moves).
    {
        const q = try store_mod.encodeGet(gpa, "ck000");
        defer gpa.free(q);
        const got = try c.readOnLeader(q, 200);
        defer gpa.free(got);
        try std.testing.expect(got[0] == 1);
    }
    // Quiesce: every node applies everything anyone applied.
    {
        var max_applied: u64 = 0;
        var it = c.nodes.iterator();
        while (it.next()) |kv| {
            max_applied = @max(max_applied, kv.value_ptr.*.applied_index);
        }
        try c.waitApplied(max_applied, 300);
    }
    // Settle: "all >= max" is NOT enough — the leader can apply beyond max
    // while followers catch up, and reads taken in that window diverge on
    // a healthy cluster. Wait until applied indexes stop moving entirely.
    {
        var quiet: usize = 0;
        var rounds: usize = 0;
        var prev = [_]u64{ 0, 0, 0 };
        var first = true;
        while (quiet < 3 and rounds < 200) : (rounds += 1) {
            try c.tickN(10);
            var cur = [_]u64{ 0, 0, 0 };
            var it = c.nodes.iterator();
            while (it.next()) |kv| {
                const i = kv.key_ptr.* - 1;
                if (i < 3) cur[i] = kv.value_ptr.*.applied_index;
            }
            if (!first and std.mem.eql(u64, &prev, &cur)) {
                quiet += 1;
            } else {
                quiet = 0;
            }
            prev = cur;
            first = false;
        }
        try std.testing.expect(quiet == 3);
    }
    // Full convergence over every touched key: AUDIT all mismatches
    // first (deterministic forensic record), assert after.
    {
        var mismatches: usize = 0;
        var tit = touched.iterator();
        while (tit.next()) |kv| {
            const vals = [_]?[]u8{
                if (readKey(c, gpa, 1, kv.key_ptr.*)) |v| v else |_| null,
                if (readKey(c, gpa, 2, kv.key_ptr.*)) |v| v else |_| null,
                if (readKey(c, gpa, 3, kv.key_ptr.*)) |v| v else |_| null,
            };
            defer for (vals) |v| if (v) |x| gpa.free(x);
            const s0: ?[]const u8 = vals[0];
            const s1: ?[]const u8 = vals[1];
            const s2: ?[]const u8 = vals[2];
            const eq01 = if (s0 == null and s1 == null) true else if (s0 != null and s1 != null) std.mem.eql(u8, s0.?, s1.?) else false;
            const eq02 = if (s0 == null and s2 == null) true else if (s0 != null and s2 != null) std.mem.eql(u8, s0.?, s2.?) else false;
            if (!eq01 or !eq02) {
                mismatches += 1;
                std.debug.print("MISMATCH key={s} n1={?s} n2={?s} n3={?s} applied={d},{d},{d}\n", .{
                    kv.key_ptr.*,
                    s0,
                    s1,
                    s2,
                    c.nodes.get(1).?.applied_index,
                    c.nodes.get(2).?.applied_index,
                    c.nodes.get(3).?.applied_index,
                });
            }
        }
        try std.testing.expectEqual(@as(usize, 0), mismatches);
    }
    // Exact values only for acked writes.
    {
        var eit = expected.iterator();
        while (eit.next()) |kv| {
            const got = try readKey(c, gpa, 1, kv.key_ptr.*);
            defer if (got) |x| gpa.free(x);

            try std.testing.expect(got != null);
            try std.testing.expectEqualStrings(kv.value_ptr.*, got.?);
        }
    }
    // Metrics moved on every axis.
    {
        const m = c.raftMetrics();
        try std.testing.expect(m.elections_won >= 2); // initial + post-kill
        try std.testing.expect(m.elections_started >= m.elections_won);
        try std.testing.expect(m.heartbeats_sent > 0);
        try std.testing.expect(m.appends_sent > 0);
        try std.testing.expect(m.entries_applied >= 15);
        try std.testing.expect(m.reads_served >= 1);
        try std.testing.expect(m.snapshots_sent + m.snapshots_installed >= 1);
    }
}

test "cluster splits batches by byte budget and converges" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-splitsend-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.max_append_entries = 100; // count cap never binds here...
    cfg.max_command_bytes = 256; // ...single ~209B commands fit...
    cfg.max_append_bytes = 300; // ...but two never fit (273B each est.)
    var c = try Cluster.open(gpa, io, base, 3, cfg, 92);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    // Ten ~209B commands: each replication round carries exactly one, so
    // convergence needs several rounds — all must still arrive, in order.
    var i: usize = 0;
    while (i < 10) : (i += 1) {
        var kb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "bk{d:0>3}", .{i});
        var vb: [200]u8 = undefined;
        @memset(&vb, @truncate('a' + i));
        const op = try store_mod.encodeSet(gpa, k, &vb);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 500);
        try c.waitApplied(p.index, 500);
    }
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "bk009")).?;
        defer gpa.free(v);
        try std.testing.expectEqual(@as(usize, 200), v.len);
    }
}

test "node open rejects incoherent size config" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-badcfg-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.max_command_bytes = 1 << 20;
    cfg.max_append_bytes = 1 << 10; // budget < cap: can never make progress
    try std.testing.expectError(error.InvalidConfig, Cluster.open(gpa, io, base, 1, cfg, 93));
}

test "cluster rejects oversized and reserved commands at admission" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-admit-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    // Small custom cap: rejection paths don't need megabytes to prove.
    var cfg = test_config;
    cfg.max_command_bytes = 1024;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 91);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    // Oversized: nothing appended, log untouched, loud error.
    const big = try gpa.alloc(u8, 1025);
    defer gpa.free(big);
    @memset(big, 'x');
    try std.testing.expectError(error.CommandTooLarge, c.propose(big));
    // Reserved first byte (persist-magic guard): loud, never appended.
    const forged = [_]u8{ types.reserved_cmd_byte, 1, 2, 3 };
    try std.testing.expectError(error.ReservedCommand, c.propose(&forged));
    // Cluster healthy afterwards: normal writes flow.
    try writeKeys(c, gpa, 0, 3);
}

test "cluster admits exactly-at-cap commands with default config" {
    // Boundary proof at the real 8MB default, on a single node (one copy
    // in memory instead of three — same admission code path). The command
    // is a VALID KV write sized to exactly the cap: encodeSet framing is
    // 1 (kind) + 1 + key + L + value with L = uvarint length of the value
    // length, so value_len = cap - 3 - key.len - L. Deliberately NOT raw
    // bytes: those would fail in the state machine and log a warn, and
    // warn-level output fails `zig build test` by runner policy.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-admit-002";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    var c = try Cluster.open(gpa, io, base, 1, test_config, 94);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    const cap = test_config.max_command_bytes;
    const key = "edge";
    const value_len = cap - 2 - key.len - 4; // 1 kind + 1 keylen + key + L(==4) + value == cap
    const val = try gpa.alloc(u8, value_len);
    defer gpa.free(val);
    @memset(val, 'y');
    const op = try store_mod.encodeSet(gpa, key, val);
    defer gpa.free(op);
    try std.testing.expectEqual(cap, op.len);
    const lid = c.leader().?;
    const idx = try c.nodes.get(lid).?.propose(op, types.local_client, 9001);
    try c.waitCommitted(idx, 200);
    try c.waitApplied(idx, 200);
    const back = (try readKey(c, gpa, 1, key)).?;
    defer gpa.free(back);
    try std.testing.expectEqual(value_len, back.len);
}
