//! TCP transport for Raft: length-prefixed `Envelope` frames over a static
//! peer mesh. Mirrors the deterministic simulator's delivery contract, over
//! real loopback sockets: at-most-once per envelope, loss tolerated (Raft
//! timeouts + retries already assume an unreliable network), framing
//! corruption fails the connection, never the process.
//!
//! Connection model (no handshake needed): the lower id dials, the higher
//! id accepts; races resolve last-writer-wins under one mutex per peer.
//! One listener thread + one dialer thread + one reader thread per live
//! connection per node. The Raft `Node` itself is only ever touched on the
//! driver thread (`pump`): sockets talk to a mutex inbox queue, never to
//! the node directly — thread-safety by construction, not by auditing.
//!
//! Out of scope v1 (documented, not hidden): TLS, dynamic membership.
//! Send backpressure IS handled: pump encodes + enqueues (bounded per-peer
//! queue, drop-oldest + counters), a per-peer sender thread drains to the
//! socket — a slow peer stalls only itself, never pump or other peers.
//!
//! # 为什么需要真实 TCP 传输层
//!
//! 模拟器再确定也不能覆盖真实 socket 的半开连接、线程调度、帧边界与
//! 丢包时序；NetNode 把 Node 接到 loopback TCP，同时严格遵守"Node
//! 只在 driver 线程被碰"的纪律，让真实网络下的 liveness/safety 可测。
//! 传输层只搬运字节：它从不替 Node 做决定，帧损坏只断连、不崩进程，
//! 因为 Raft 已把网络视为不可靠并自带超时重试。
//!
//! # 比喻
//!
//! 像一个"外交邮局"：每个节点有自己的邮差线程收发信，但真正读信并
//! 决定回信的只有馆长 (pump)；邮差永远不替馆长做决定，只把信放进
//! 收件箱。这样线程安全靠构造保证，而不是靠事后审计。
//!
//! # 明确不做
//!
//! - 不做 TLS/认证/加密（v1 out of scope，文档化而非隐藏）。
//! - 不做动态成员变更的网络引导：地址来自 conf entry，NetNode 需
//!   外部 `addPeer`/`syncMembership`。
//! - 不保证消息顺序或不丢：Raft 自愈；帧损坏直接断连。
//! - 不在 socket 线程里调用 Node 方法（inbox 是唯一线程安全入口）。
//! - 不做 0-copy/零分配优化：正确性与可读性优先。
//!
//! # 不变量
//!
//! - Node 只在 `pump()` 上下文被访问；`Inbox.push` 是线程安全的唯一
//!   入口。
//! - 每个 Peer 最多一个 dialed socket + 一个 sender thread；accepted
//!   socket 无状态、不入 peers 表（最多两 TCP/节点对）。
//! - 帧长度 u32 LE，范围 `1..max_frame_bytes`；0 或超限 => Corruption
//!   => 断连。
//! - `running` 原子标志是所有线程的退出条件；`stop()` 先停 senders 再
//!   关 socket，避免 writer 竞争 sweep。
//! - client port 协议与 peer 帧共用长度前缀，同样受
//!   `max_frame_bytes` 约束。
//! - `peers_mu` 只保护 peers 映射结构；peer 内容各有自己的 mutex。
//!
//! # 布局 (ASCII)
//!
//!    Peer frame (TCP stream 上):
//!    +-------------+---------------------------+
//!    | len u32 LE  | payload (codec Envelope)  |
//!    +-------------+---------------------------+
//!    1 <= len <= max_frame_bytes；payload 由 raft_codec 编解码。
//!
//!    Client request frame (经 peer framing 包装):
//!    tag(1)=0xC1 | id u64LE | kind(1) | len u32LE | body
//!    kind: 0=read, 1=write, 2=status
//!
//!    Client response frame:
//!    tag(1)=0xC2 | id u64LE | result(1) | len u32LE | body
//!    result: 0=ok, 1=err (body = 1-byte ClientError)
//!
//!    NetNode (内存态)
//!    +------------------+----------------------------------+
//!    | id/allocator/io  | port, client_port                |
//!    | node/store/db    | dirname (owned)                  |
//!    | config           | peers: HashMap<NodeID, *Peer>     |
//!    | peers_mu         | synced_voters (version)          |
//!    | inbox            | thread-safe arrival queue        |
//!    | running          | listeners / dialer / threads     |
//!    | client_inbox     | client_waiters / client_mu       |
//!    | conns/readers     | accepted-socket lifecycle        |
//!    +------------------+----------------------------------+

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const node_mod = @import("raft_node.zig");
const store_mod = @import("raft_store.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");
const codec = @import("raft_codec.zig");
const cluster_mod = @import("raft_cluster.zig");

pub const NodeID = types.NodeID;
pub const Index = types.Index;
pub const Node = node_mod.Node;
pub const Config = node_mod.Config;

const Io = std.Io;
const Net = Io.net;

/// Frame cap shared with the codec (oversize = sender bug, fail loudly).
pub const max_frame_bytes: usize = codec.max_frame_bytes;

/// Wall clock in milliseconds (for deadlines and dial backoff).
fn nowMs(io: Io) i64 {
    const ns = Io.Clock.awake.now(io).nanoseconds;
    return @intCast(@divTrunc(ns, std.time.ns_per_ms));
}

/// Cooperative sleep (test pacing only, never on a hot path).
fn sleepMs(io: Io, ms: u64) void {
    const dur = Io.Clock.Duration{
        .raw = .{ .nanoseconds = @as(i96, @intCast(ms)) * std.time.ns_per_ms },
        .clock = .awake,
    };
    dur.sleep(io) catch {};
}

/// Fixed loopback base; each test adds its own offset so parallel runs and
/// TIME_WAIT leftovers never collide (plus SO_REUSEADDR).
pub const test_port_base: u16 = 24800;

/// Dial backoff schedule (pure, unit-tested): exponential from 100ms,
/// capped at 5s. Jitter is applied by the caller (see dialLoop): without it
/// a whole mesh restart would retry in lockstep and thundering-herd the
/// listener. Fixed 200ms was the old behavior — fine on loopback, hostile
/// everywhere else (hot spin against a down peer, synchronized storms).
pub const dial_base_ms: u64 = 100;
pub const dial_cap_ms: u64 = 5000;

/// Exponential backoff (ms) for dial retries, clamped to `dial_cap_ms`.
/// Why: a down peer must not be hammered (CPU storm / log spam); growing
/// then capping keeps recovery prompt while bounding cost. Pure so the
/// distribution is testable without sockets.
/// Contract: pure function of `fails`; never fails or allocates. `fails`
/// above 6 saturates at the cap.
/// Interaction: consumed by `dialSleepMs` and the dialer loop in `NetNode`.
pub fn dialBackoffMs(fails: u32) u64 {
    const shift: u6 = @intCast(@min(fails, 6));
    return @min(dial_cap_ms, dial_base_ms << shift);
}

/// Full-jitter sleep for one failure count: uniform in [0, backoff].
/// `rand` is caller-supplied (dialLoop's xorshift); passing it in keeps
/// this pure and the distribution testable.
pub fn dialSleepMs(fails: u32, rand: u64) u64 {
    const cap = dialBackoffMs(fails);
    return rand % (cap + 1);
}

/// One mesh edge (our dialed connection to a peer). Exactly one mutex
/// guards the socket; the dialer is the only creator. Accepted connections
/// are receive-only and never stored (their reader threads push straight
/// to the inbox and die with the socket) — so there is no replace race
/// and no handshake: at most two TCP connections per pair, each side
/// sending on its own dialed one.
const Peer = struct {
    id: NodeID,
    addr: Net.IpAddress,
    mu: std.atomic.Mutex = .unlocked,
    stream: ?Net.Stream = null,
    /// Consecutive dial failures (saturating); reset on success. Drives
    /// the backoff schedule above.
    dial_fails: u32 = 0,
    next_dial_ms: i64 = 0, // 0 = dial immediately (first attempt, no wait)
    /// Outbound queue drained by this peer's sender thread (see below).
    /// Lets the pump stay nonblocking: slow peers stall only their own
    /// sender, never heartbeats to everyone else.
    queue: SendQueue = .{},
    sender_thread: ?std.Thread = null,
    sent: u64 = 0,
    dropped: u64 = 0,
};

/// Bounded per-peer send queue: pump encodes + enqueues (fast, no I/O
/// under any lock), a dedicated sender thread drains to the socket.
///
/// Semantics: FIFO (chunk runs stay contiguous, like the old
/// hold-the-lock bulk send); full (by count OR bytes, always keeping >= 1)
/// drops OLDEST first and reports how many — safe because every message
/// class here is retried at the Raft level (appends/heartbeats regenerate;
/// client answers ride client timeouts + dedup). Closed queues free input
/// and report it dropped, so pump-after-stop cannot leak.
const SendQueue = struct {
    mu: std.atomic.Mutex = .unlocked,
    wake: std.Io.Semaphore = .{},
    items: std.ArrayList([]u8) = .empty, // owned encoded envelopes
    bytes: usize = 0,
    closed: bool = false,
    max_items: usize = 1024,
    max_bytes: usize = 64 << 20,

    fn init(max_items: usize, max_bytes: usize) SendQueue {
        return .{ .max_items = max_items, .max_bytes = max_bytes };
    }

    /// Enqueue owned bytes; ALWAYS consumes them (frees on closed/OOM).
    /// Returns the number of older items dropped to make room.
    fn push(self: *SendQueue, gpa: std.mem.Allocator, io: Io, bytes: []u8) usize {
        var dropped: usize = 0;
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        if (self.closed) {
            gpa.free(bytes);
            return 1;
        }
        self.items.append(gpa, bytes) catch {
            // OOM enqueueing: free the input (ownership always transfers)
            // and count it dropped, like any other loss.
            gpa.free(bytes);
            return 1;
        };
        self.bytes += bytes.len;
        // Shed oldest while over either cap, always keeping the newcomer:
        // the newest heartbeat/append supersedes whatever fell off.
        while ((self.items.items.len > self.max_items or self.bytes > self.max_bytes) and self.items.items.len > 1) {
            const old = self.items.orderedRemove(0);
            self.bytes -= old.len;
            gpa.free(old);
            dropped += 1;
        }
        self.wake.post(io);
        return dropped;
    }

    /// Blocking pop; null iff closed AND drained (sender exits). Locking:
    /// never holds `mu` across the wait (wakeup-only semaphore, no missed
    /// wakeups: every push and close posts exactly once per transition).
    fn pop(self: *SendQueue, gpa: std.mem.Allocator, io: Io) ?[]u8 {
        _ = gpa;
        while (true) {
            self.wake.waitUncancelable(io);
            while (!self.mu.tryLock()) std.atomic.spinLoopHint();
            if (self.items.items.len > 0) {
                const out = self.items.orderedRemove(0);
                self.bytes -= out.len;
                self.mu.unlock();
                return out;
            }
            const done = self.closed;
            self.mu.unlock();
            if (done) return null;
            // Spurious wakeup (drops consumed permits without items — see
            // push): loop back to wait. No missed wakeup is possible:
            // empty can only become non-empty via push (which posts).
        }
    }

    /// Idempotent: wakes all waiters; waiters drain then exit.
    fn close(self: *SendQueue, io: Io) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        self.closed = true;
        self.mu.unlock();
        self.wake.post(io);
    }

    /// Free everything still queued (stop/close paths; idempotent).
    fn drain(self: *SendQueue, gpa: std.mem.Allocator) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        for (self.items.items) |b| gpa.free(b);
        self.items.clearRetainingCapacity();
        self.bytes = 0;
    }

    fn deinit(self: *SendQueue, gpa: std.mem.Allocator) void {
        std.debug.assert(self.items.items.len == 0);
        self.items.deinit(gpa);
    }
};

/// Decoded arrivals waiting for the driver thread.
const Inbox = struct {
    mu: std.atomic.Mutex = .unlocked,
    list: std.ArrayList(message.Envelope) = .empty,

    /// Thread-safe enqueue of an owned envelope into the arrival queue.
    /// Why: socket reader threads never touch `Node`; push is the sole
    /// cross-thread entry point, moving ownership into the mutex-guarded
    /// list. On OOM the envelope is dropped (Raft tolerates loss) instead
    /// of unwinding a reader mid-frame.
    /// Contract: `env` is consumed on success or on OOM drop; caller must
    /// not use it afterwards. Safe to call concurrently from readers.
    /// Interaction: drained by `Node.pump` via `drain`; only Inbox touches
    /// the mutex, keeping Node single-threaded.
    pub fn push(self: *Inbox, gpa: std.mem.Allocator, env: message.Envelope) void {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        self.list.append(gpa, env) catch {
            // OOM on the receive path: drop the envelope (Raft-tolerant
            // loss) rather than unwind a reader thread mid-frame.
            var m = env;
            m.deinit(gpa);
        };
    }

    /// Atomically take all queued envelopes out of the inbox.
    /// Why: the driver thread (`pump`) needs a stable, lock-free snapshot
    /// to process; draining under the mutex keeps readers pushing without
    /// blocking on node work.
    /// Contract: returns the previous list (possibly empty); the inbox is
    /// left empty. Caller owns and must deinit the returned list/entries.
    /// Interaction: counterpart to `push`; called only on the driver thread.
    pub fn drain(self: *Inbox) std.ArrayList(message.Envelope) {
        while (!self.mu.tryLock()) std.atomic.spinLoopHint();
        defer self.mu.unlock();
        const out = self.list;
        self.list = .empty;
        return out;
    }
};

/// Read one exact frame (u32 LE length + payload) from a stream.
/// Short reads loop (legal on streams); oversize fails closed.
fn readFrame(gpa: std.mem.Allocator, io: Io, stream: *const Net.Stream) ![]u8 {
    var rbuf: [8192]u8 = undefined;
    var r = stream.reader(io, &rbuf);
    var lb: [4]u8 = undefined;
    try r.interface.readSliceAll(&lb);
    const len = std.mem.readInt(u32, &lb, .little);
    if (len == 0 or len > max_frame_bytes) return error.Corruption;
    const out = try gpa.alloc(u8, len);
    errdefer gpa.free(out);
    try r.interface.readSliceAll(out);
    return out;
}

/// Write one frame (best effort; any error drops the message).
fn writeFrame(io: Io, stream: *const Net.Stream, payload: []const u8) !void {
    if (payload.len == 0 or payload.len > max_frame_bytes) return error.Corruption;
    var wbuf: [8192]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(payload.len), .little);
    try w.interface.writeAll(&lb);
    try w.interface.writeAll(payload);
    try w.interface.flush();
}

// -- client-port protocol -------------------------------------------------
//
// A client is NOT a Raft node: it speaks a tiny dedicated frame protocol on
// the node's client port (never the peer port) and may connect to ANY node
// (followers forward through Raft, exactly like in-process requests).
//
//   request:  tag(1)=0xC1 | id u64LE | kind(1) | len u32LE | body
//   response: tag(1)=0xC2 | id u64LE | result(1) | len u32LE | body
//
// kind:   0=read, 1=write, 2=status
// result: 0=ok (body = state machine bytes / index / status), 1=err
//         (body = 1-byte ClientError code)
//
// Frames reuse the peer framing (u32 length prefix via readFrame/writeFrame)
// so max_frame_bytes bounds them too. One request gets exactly one response;
// a handler timeout answers abort so the client can retry the SAME id —
// dedup then makes the retry at-most-once (see Node.dedupBegin).
const client_req_tag: u8 = 0xC1;
const client_resp_tag: u8 = 0xC2;
const client_header_len: usize = 1 + 8 + 1 + 4;

const ClientKind = enum(u8) { read = 0, write = 1, status = 2, _ };

const ErrCode = enum(u8) {
    abort = 1,
    not_leader = 2,
    invalid = 3, // malformed/unsupported request

    fn from(e: message.ClientError) ErrCode {
        return switch (e) {
            .abort => .abort,
            .not_leader => .not_leader,
        };
    }
};

const ClientRequestFrame = struct {
    id: u64,
    kind: u8,
    body: []const u8, // borrowed from the frame
};

fn parseClientRequest(frame: []const u8) ?ClientRequestFrame {
    if (frame.len < client_header_len) return null;
    if (frame[0] != client_req_tag) return null;
    const id = std.mem.readInt(u64, frame[1..9], .little);
    const kind = frame[9];
    if (kind > @intFromEnum(ClientKind.status)) return null;
    const len = std.mem.readInt(u32, frame[10..14], .little);
    if (len != frame.len - client_header_len) return null;
    return .{ .id = id, .kind = kind, .body = frame[client_header_len..] };
}

/// Build an owned response frame.
fn clientResponseFrame(gpa: std.mem.Allocator, id: u64, result: u8, body: []const u8) ![]u8 {
    if (body.len > codec.max_frame_bytes - client_header_len) return error.Corruption;
    const out = try gpa.alloc(u8, client_header_len + body.len);
    errdefer gpa.free(out);
    out[0] = client_resp_tag;
    std.mem.writeInt(u64, out[1..9], id, .little);
    out[9] = result;
    std.mem.writeInt(u32, out[10..14], @intCast(body.len), .little);
    @memcpy(out[client_header_len..], body);
    return out;
}

/// A connected client's response slot, stack-owned by its handler thread
/// and published in `client_waiters` for the pump. `frame` ownership moves
/// to the handler once `has` is set (pump writes both under `client_mu`).
const ClientSlot = struct {
    req_id: u64,
    has: bool = false,
    frame: []u8 = &.{},
};

const PendingClient = struct {
    id: u64,
    kind: u8,
    body: []u8, // owned until the pump moves it into a Request
};

/// One Raft node wired to real TCP: listener/dialer/sender threads,
/// client port, and a thread-safe inbox. Node touched only on pump().
pub const NetNode = struct {
    id: NodeID,
    allocator: std.mem.Allocator,
    io: Io,
    port: u16,
    node: *Node,
    store: *store_mod.FurnaceStateMachine,
    db: *db_mod.DB,
    dirname: []u8,
    /// Own copy of the node config (transport knobs like queue caps must
    /// survive here: peers can be added at runtime, long after open).
    config: Config,
    peers: std.AutoHashMapUnmanaged(NodeID, *Peer),
    /// Guards the PEERS MAP STRUCTURE only (peer contents have their own
    /// mu): the dialer holds it for a whole round, pump-side membership
    /// sync tryLocks it (a contended lock skips the sync — retried next
    /// pump — so pump never blocks behind a wedged dial round).
    peers_mu: std.atomic.Mutex = .unlocked,
    /// Last membership version reconciled (null = never). Membership is
    /// versioned by Node.voters_index, so syncs run only on change.
    synced_voters: ?u64 = null,
    /// Conf addrs that failed to parse (un-dialable peers). Counted, not
    /// silent: the operator sees the warn + this counter.
    addr_rejects: u64 = 0,
    inbox: Inbox,
    running: std.atomic.Value(bool),
    listener: ?Net.Server = null,
    listener_thread: ?std.Thread = null,
    dialer_thread: ?std.Thread = null,
    /// Client-port listener (0 disables the whole client path).
    client_port: u16,
    client_listener: ?Net.Server = null,
    client_thread: ?std.Thread = null,
    /// Client requests parsed by handler threads, drained by pump.
    client_inbox: std.ArrayListUnmanaged(PendingClient) = .empty,
    /// Guards `client_inbox` + `client_waiters` + slot contents. Never held
    /// across I/O or sleeps (handlers poll).
    client_mu: std.atomic.Mutex = .unlocked,
    /// In-flight TCP client request id -> the handler's slot. One
    /// outstanding request per connection; a duplicate live id from
    /// another connection is refused.
    client_waiters: std.AutoHashMapUnmanaged(u64, *ClientSlot) = .empty,
    /// Accepted-connection lifecycle (one mutex for both lists): every
    /// accepted socket is tracked until its reader exits, and every reader
    /// thread is joined in `stop`. Without this, readers outlive node
    /// teardown and touch freed memory (observed segfault). Only the
    /// remover closes a socket: exactly-once close by construction.
    tmu: std.atomic.Mutex = .unlocked,
    conns: std.ArrayList(Net.Stream),
    readers: std.ArrayList(std.Thread),
    next_req_id: u64 = 1,
    /// Chunked transfers aborted fail-closed on receive (counted; sender retries).
    rx_chunk_drops: std.atomic.Value(u64),

    /// Allocate and wire a NetNode: its Raft Node, store, DB, peer map and
    /// inbox, but do not start listeners/threads yet (call `start`).
    /// Why: construction must complete all fallible allocation before any
    /// thread observes `self`; splitting open/start keeps partial failures
    /// clean (errdefer destroys self).
    /// Contract: returns an owned `*NetNode` the caller must `close`; on
    /// error nothing is leaked. `peer_addrs` is borrowed for the lifetime.
    /// Interaction: creates `raft_node.Node` + `raft_store.FurnaceStateMachine`
    /// + furnace DB under `dirname`; peers are added later via sync.
    pub fn open(
        gpa: std.mem.Allocator,
        io: Io,
        id: NodeID,
        dirname: []const u8,
        port: u16,
        client_port: u16,
        peer_addrs: *const std.AutoHashMapUnmanaged(NodeID, Net.IpAddress),
        config: Config,
        seed: u64,
    ) !*NetNode {
        const self = try gpa.create(NetNode);
        errdefer gpa.destroy(self);
        self.* = .{
            .id = id,
            .allocator = gpa,
            .io = io,
            .port = port,
            .client_port = client_port,
            .node = undefined,
            .store = undefined,
            .db = undefined,
            .dirname = try gpa.dupe(u8, dirname),
            .config = config,
            .peers = .empty,
            .inbox = .{},
            .running = std.atomic.Value(bool).init(false),
            .conns = .empty,
            .readers = .empty,
            .rx_chunk_drops = std.atomic.Value(u64).init(0),
        };
        errdefer {
            // dirname only: peers is still empty here (the loop below has
            // its own cleanup), and deiniting it again there would double
            // free the backing array.
            gpa.free(self.dirname);
        }
        const dir = Io.Dir.cwd();
        dir.createDirPath(io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        const db = try db_mod.DB.open(gpa, io, self.dirname, db_mod.Options.forTests());
        errdefer db.close();
        self.db = db;
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        self.store = store;
        var pit = peer_addrs.iterator();
        while (pit.next()) |kv| {
            if (kv.key_ptr.* == id) continue;
            const p = try gpa.create(Peer);
            errdefer gpa.destroy(p);
            p.* = .{ .id = kv.key_ptr.*, .addr = kv.value_ptr.* };
            // Queue caps come from config (same values a runtime-added
            // peer would get — no privileged first generation).
            p.queue = SendQueue.init(config.send_queue_items, config.send_queue_bytes);
            try self.peers.put(gpa, kv.key_ptr.*, p);
        }
        errdefer {
            var it = self.peers.valueIterator();
            while (it.next()) |pp| gpa.destroy(pp.*);
            self.peers.deinit(gpa);
        }
        var peer_ids: std.ArrayList(NodeID) = .empty;
        defer peer_ids.deinit(gpa);
        var it2 = self.peers.iterator();
        while (it2.next()) |kv| try peer_ids.append(gpa, kv.key_ptr.*);
        // Node.open dupes the peer list internally (same as the simulator).
        const node = try Node.open(gpa, id, peer_ids.items, config, store.stateMachine(), kv_mod.fromDb(db), seed, nowMs(self.io));
        errdefer node.close();
        self.node = node;
        return self;
    }

    /// Start listener + dialer threads (idempotent-ish: call once).
    pub fn start(self: *NetNode) !void {
        self.running.store(true, .release);
        var addr = Net.IpAddress{ .ip4 = .loopback(self.port) };
        self.listener = try Net.IpAddress.listen(&addr, self.io, .{ .reuse_address = true });
        errdefer {
            if (self.listener) |*l| l.deinit(self.io);
            self.listener = null;
        }
        self.listener_thread = try std.Thread.spawn(.{}, listenLoop, .{self});
        errdefer {
            self.running.store(false, .release);
            if (self.listener) |*l| l.deinit(self.io);
            self.listener = null;
            self.listener_thread.?.join();
            self.listener_thread = null;
        }
        self.dialer_thread = try std.Thread.spawn(.{}, dialLoop, .{self});
        if (self.client_port != 0) {
            var caddr = Net.IpAddress{ .ip4 = .loopback(self.client_port) };
            self.client_listener = try Net.IpAddress.listen(&caddr, self.io, .{ .reuse_address = true });
            errdefer {
                if (self.client_listener) |*l| l.deinit(self.io);
                self.client_listener = null;
            }
            self.client_thread = try std.Thread.spawn(.{}, clientListenLoop, .{self});
        }
        // One sender per peer (started with the node; runtime-added peers
        // spawn their own in addPeer). Spawn failures unwind the ones
        // already started so start() stays all-or-nothing. The null check
        // is load-bearing, not defensive: two writers on one socket would
        // interleave chunk runs and corrupt reassembly.
        errdefer self.stopSenders();
        var sit = self.peers.valueIterator();
        while (sit.next()) |pp| {
            const p = pp.*;
            if (p.sender_thread == null) {
                p.sender_thread = try std.Thread.spawn(.{}, senderLoop, .{ self, p });
            }
        }
    }

    /// Stop all sender threads (idempotent): close queues so waiters drain
    /// and exit, then join. Called by stop() before socket teardown and by
    /// start()'s unwind path.
    fn stopSenders(self: *NetNode) void {
        var it = self.peers.valueIterator();
        while (it.next()) |pp| pp.*.queue.close(self.io);
        var jt = self.peers.valueIterator();
        while (jt.next()) |pp| {
            const p = pp.*;
            if (p.sender_thread) |t| {
                t.join();
                p.sender_thread = null;
            }
        }
    }

    /// Stop threads and close sockets/DB (directory kept for restart).
    /// Wake-up discipline (measured: plain close() does NOT unblock a
    /// parked accept under Threaded Io): the listener is woken with a
    /// self-dial (a real connection event, always observed), peer reads
    /// with shutdown()+close (shutdown is the documented concurrent
    /// cancellation for streams).
    pub fn stop(self: *NetNode) void {
        self.running.store(false, .release);
        // Wake the listener with a dummy self-connection.
        var self_addr = Net.IpAddress{ .ip4 = .loopback(self.port) };
        if (Net.IpAddress.connect(&self_addr, self.io, .{ .mode = .stream })) |*c| {
            c.close(self.io);
        } else |_| {}
        if (self.listener) |*l| {
            l.deinit(self.io);
            self.listener = null;
        }
        // Client port: same wake trick (a real connection event), then
        // deinit the listener and join the accept loop. Live handlers park
        // on readFrame: the conns sweep below closes their sockets, which
        // is what makes them exit; they poll `running` between requests.
        if (self.client_port != 0) {
            var caddr = Net.IpAddress{ .ip4 = .loopback(self.client_port) };
            if (Net.IpAddress.connect(&caddr, self.io, .{ .mode = .stream })) |*c| {
                c.close(self.io);
            } else |_| {}
            if (self.client_listener) |*l| {
                l.deinit(self.io);
                self.client_listener = null;
            }
        }
        // Senders first: close queues (waiters drain and exit), join them,
        // drop anything left queued — all Raft-tolerant — BEFORE touching
        // sockets, so no writer races the sweep below.
        self.stopSenders();
        var qit = self.peers.valueIterator();
        while (qit.next()) |pp| pp.*.queue.drain(self.allocator);
        var it = self.peers.valueIterator();
        while (it.next()) |pp| {
            const p = pp.*;
            while (!p.mu.tryLock()) std.atomic.spinLoopHint();
            if (p.stream) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
                p.stream = null;
            }
            p.mu.unlock();
        }
        if (self.listener_thread) |t| {
            t.join();
            self.listener_thread = null;
        }
        if (self.dialer_thread) |t| {
            t.join();
            self.dialer_thread = null;
        }
        if (self.client_thread) |t| {
            t.join();
            self.client_thread = null;
        }
        // Drain accepted sockets + readers until quiescent. The listen
        // protocol above guarantees no new tracks appear once observed, so
        // this terminates (in practice, one round): sweep closes wake every
        // parked reader, joins reap them, and the re-check catches any
        // straggler tracked mid-sweep. Clearing (not just joining) keeps a
        // second stop() (kill then close) from joining twice.
        while (true) {
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (self.conns.items.len == 0 and self.readers.items.len == 0) {
                self.tmu.unlock();
                break;
            }
            for (self.conns.items) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
            }
            self.conns.clearRetainingCapacity();
            const threads = self.readers.toOwnedSlice(self.allocator) catch {
                // OOM mid-teardown: retry (the next round re-steals).
                self.tmu.unlock();
                continue;
            };
            self.tmu.unlock();
            defer self.allocator.free(threads);
            for (threads) |t| t.join();
        }
        // Drain the network inbox (owned envelopes).
        var left = self.inbox.drain();
        defer left.deinit(self.allocator);
        for (left.items) |*e| e.deinit(self.allocator);
        // Client requests that never reached the pump: free their bodies.
        // (Handler slots above are gone: the sweep joined every handler,
        // and each handler unregisters itself before exiting.)
        var pending = self.takeClientRequests();
        defer pending.deinit(self.allocator);
        for (pending.items) |*p| self.allocator.free(p.body);
    }

    /// Stop threads/sockets, close the node/store/db, and free the NetNode.
    /// Why: close is the sole release path and must run `stop` first so no
    /// reader thread touches freed memory; then tears down Raft state.
    /// Contract: after close `self` is poisoned; safe to call once. Does
    /// not delete `dirname` (caller owns disk cleanup).
    /// Interaction: stops senders/sockets, closes `raft_node.Node` and
    /// `FurnaceStateMachine`, frees peer maps and inboxes.
    pub fn close(self: *NetNode) void {
        const gpa = self.allocator;
        self.stop();
        self.node.close();
        self.store.close();
        self.db.close();
        var it = self.peers.valueIterator();
        while (it.next()) |pp| {
            // Queues are drained by stop(); deinit storage here. No sender
            // thread may exist past stop (joined there) — assert it.
            std.debug.assert(pp.*.sender_thread == null);
            pp.*.queue.deinit(gpa);
            gpa.destroy(pp.*);
        }
        self.peers.deinit(gpa);
        self.client_inbox.deinit(gpa);
        self.client_waiters.deinit(gpa);
        // Post-stop these hold no live threads/sockets (stop joins and
        // clears both lists); deinit the backing arrays only.
        std.debug.assert(self.conns.items.len == 0);
        std.debug.assert(self.readers.items.len == 0);
        self.conns.deinit(gpa);
        self.readers.deinit(gpa);
        gpa.free(self.dirname);
        gpa.destroy(self);
    }

    /// Remove a socket from tracking; true iff we removed it (and thus own
    /// its close). The stop sweep and exiting readers coordinate through
    /// this: exactly one closer, never zero, never two.
    fn untrackConn(self: *NetNode, conn: *const Net.Stream) bool {
        while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
        defer self.tmu.unlock();
        for (self.conns.items, 0..) |*s, i| {
            if (s.socket.handle == conn.socket.handle) {
                _ = self.conns.orderedRemove(i);
                return true;
            }
        }
        return false;
    }

    fn listenLoop(self: *NetNode) void {
        while (self.running.load(.acquire)) {
            var srv = self.listener orelse break;
            const conn = srv.accept(self.io) catch break;
            // Re-check under the same lock the stop sweep uses: after this
            // point stop() is either already past (flag visible → close and
            // track nothing) or will still see this track in its sweep.
            // Either way no connection escapes both teardown paths.
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (!self.running.load(.acquire)) {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                break;
            }
            // Track the socket before spawning: stop() shutdowns every
            // tracked socket, so no reader can outlive teardown.
            self.conns.append(self.allocator, conn) catch {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            const t = std.Thread.spawn(.{}, readLoop, .{ self, conn }) catch {
                _ = self.conns.pop();
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            self.readers.append(self.allocator, t) catch {
                self.tmu.unlock();
                t.detach();
                continue;
            };
            self.tmu.unlock();
        }
    }

    /// Accept loop for the client port. Same track-before-spawn discipline
    /// as the peer listener (stop's sweep shutdowns every tracked socket, so
    /// a handler can never outlive teardown).
    fn clientListenLoop(self: *NetNode) void {
        while (self.running.load(.acquire)) {
            var srv = self.client_listener orelse break;
            const conn = srv.accept(self.io) catch break;
            while (!self.tmu.tryLock()) std.atomic.spinLoopHint();
            if (!self.running.load(.acquire)) {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                break;
            }
            self.conns.append(self.allocator, conn) catch {
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            const t = std.Thread.spawn(.{}, clientConnection, .{ self, conn }) catch {
                _ = self.conns.pop();
                self.tmu.unlock();
                var c = conn;
                c.close(self.io);
                continue;
            };
            self.readers.append(self.allocator, t) catch {
                self.tmu.unlock();
                t.detach();
                continue;
            };
            self.tmu.unlock();
        }
    }

    /// One client connection: strictly request -> wait -> response, one
    /// outstanding request at a time. The handler never touches the node
    /// (pump-only discipline): it registers a slot, queues the request, and
    /// polls. Timeouts answer abort so the client retries the SAME id
    /// (dedup-safe). The socket sweep on stop closes the stream, which is
    /// what unblocks readFrame.
    fn clientConnection(self: *NetNode, conn0: Net.Stream) void {
        const gpa = self.allocator;
        var conn = conn0;
        defer if (self.untrackConn(&conn)) conn.close(self.io);
        while (self.running.load(.acquire)) {
            const frame = readFrame(gpa, self.io, &conn) catch break;
            defer gpa.free(frame);
            const req = parseClientRequest(frame) orelse break;
            const body = gpa.dupe(u8, req.body) catch break;
            var slot = ClientSlot{ .req_id = req.id };
            // Register + enqueue under one critical section: the pump must
            // never see a request whose response has nowhere to go.
            var accepted = true;
            while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
            if (self.client_waiters.contains(req.id)) {
                accepted = false; // client bug: id already live elsewhere
            } else {
                self.client_waiters.put(gpa, req.id, &slot) catch {
                    accepted = false;
                };
                if (accepted) {
                    self.client_inbox.append(gpa, .{ .id = req.id, .kind = req.kind, .body = body }) catch {
                        _ = self.client_waiters.remove(req.id);
                        accepted = false;
                    };
                }
            }
            self.client_mu.unlock();
            if (!accepted) {
                gpa.free(body);
                const bad = clientResponseFrame(gpa, req.id, 1, &.{@intFromEnum(ErrCode.invalid)}) catch break;
                defer gpa.free(bad);
                writeFrame(self.io, &conn, bad) catch break;
                continue;
            }
            // Wait for the pump's encoded answer (bounded; poll instead of
            // a condvar so stop() needs no extra wakeup protocol).
            const deadline = nowMs(self.io) + @as(i64, @intCast(self.config.client_timeout_ms));
            var answer: ?[]u8 = null;
            while (self.running.load(.acquire)) {
                while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
                if (slot.has) {
                    answer = slot.frame;
                    slot.frame = &.{};
                    self.client_mu.unlock();
                    break;
                }
                self.client_mu.unlock();
                if (nowMs(self.io) >= deadline) break;
                sleepMs(self.io, 2);
            }
            if (answer == null) {
                // Timeout or stop: unregister unless the pump won the race.
                while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
                if (slot.has) {
                    answer = slot.frame;
                    slot.frame = &.{};
                } else {
                    _ = self.client_waiters.remove(req.id);
                }
                self.client_mu.unlock();
            }
            if (answer) |resp| {
                defer gpa.free(resp);
                writeFrame(self.io, &conn, resp) catch break;
            } else {
                const late = clientResponseFrame(gpa, req.id, 1, &.{@intFromEnum(ErrCode.abort)}) catch break;
                defer gpa.free(late);
                writeFrame(self.io, &conn, late) catch break;
            }
        }
    }

    /// Atomically steal the queued client requests (pump side).
    fn takeClientRequests(self: *NetNode) std.ArrayList(PendingClient) {
        while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
        const out = self.client_inbox;
        self.client_inbox = .empty;
        self.client_mu.unlock();
        return out;
    }

    /// Inject queued client requests into the node (pump thread only). A
    /// request whose delivery fails gets an immediate client-visible abort.
    fn pumpClientRequests(self: *NetNode) void {
        var pending = self.takeClientRequests();
        defer pending.deinit(self.allocator);
        for (pending.items) |*p| {
            var req = switch (p.kind) {
                @intFromEnum(ClientKind.read) => message.Request{ .read = p.body },
                @intFromEnum(ClientKind.write) => message.Request{ .write = p.body },
                @intFromEnum(ClientKind.status) => message.Request{ .status = {} },
                else => {
                    // parseClientRequest already rejects these; defensive.
                    self.allocator.free(p.body);
                    self.node.abortClient(p.id) catch {};
                    p.body = &.{};
                    continue;
                },
            };
            defer req.deinit(self.allocator);
            self.node.localClientRequest(p.id, &req) catch {
                self.node.abortClient(p.id) catch {};
            };
        }
    }

    /// Encode a node response for the wire (result + body), or fail.
    fn encodeClientResponse(gpa: std.mem.Allocator, id: u64, response: *const message.Response) ![]u8 {
        var scratch: [32]u8 = undefined;
        return switch (response.*) {
            .read => |b| clientResponseFrame(gpa, id, 0, b),
            .write => |b| clientResponseFrame(gpa, id, 0, b),
            .status => |st| blk: {
                std.mem.writeInt(u64, scratch[0..8], st.leader, .little);
                std.mem.writeInt(u64, scratch[8..16], st.term, .little);
                std.mem.writeInt(u64, scratch[16..24], st.commit_index, .little);
                std.mem.writeInt(u64, scratch[24..32], st.applied_index, .little);
                break :blk clientResponseFrame(gpa, id, 0, &scratch);
            },
            .err => |e| blk: {
                scratch[0] = @intFromEnum(ErrCode.from(e));
                break :blk clientResponseFrame(gpa, id, 1, scratch[0..1]);
            },
        };
    }

    /// Match completed responses to waiting connections. Requests that no
    /// TCP client is waiting for (in-process harness callers) are put back
    /// on the node's response list unchanged.
    fn deliverClientResponses(self: *NetNode) void {
        var resps = self.node.takeResponses();
        defer resps.deinit(self.allocator);
        for (resps.items) |*r| {
            // Encode BEFORE taking the waiter slot: the handover under the
            // lock must be complete (frame + flag) in one critical section,
            // so a polling handler can never observe has=true without a
            // frame.
            const frame = encodeClientResponse(self.allocator, r.id, &r.response) catch null;
            while (!self.client_mu.tryLock()) std.atomic.spinLoopHint();
            const waiter = self.client_waiters.fetchRemove(r.id);
            if (waiter) |kv| {
                if (frame) |f| {
                    kv.value.frame = f;
                    kv.value.has = true;
                }
                // Encoding failed (OOM): the handler times out and answers
                // abort; the client retries and the dedup cache replays the
                // real answer. Nothing to hand over here.
                self.client_mu.unlock();
                r.response.deinit(self.allocator);
                continue;
            }
            self.client_mu.unlock();
            if (frame) |f| self.allocator.free(f);
            // Not a client-port request: restore for the in-process harness.
            self.node.responses.append(self.allocator, r.*) catch {
                r.response.deinit(self.allocator);
            };
        }
    }

    /// Per-peer sender: the ONLY writer of `peer.stream`. Drains the queue
    /// FIFO (chunk runs stay contiguous, preserving the old atomic-bulk
    /// guarantee for reassembly) and owns exactly-once close discipline
    /// with the dialer and stop sweep (see below). Pump never blocks here:
    /// a stalled socket parks THIS thread, never heartbeats to others.
    fn senderLoop(self: *NetNode, peer: *Peer) void {
        const gpa = self.allocator;
        while (true) {
            const bytes = peer.queue.pop(gpa, self.io) orelse break; // closed + drained
            defer gpa.free(bytes);
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            const s = peer.stream orelse {
                // Between connections (dialer redialing): drop, count it.
                // Raft regenerates every class carried here.
                peer.dropped += 1;
                peer.mu.unlock();
                continue;
            };
            peer.mu.unlock();
            if (bytes.len > max_frame_bytes) {
                const chunks = codec.chunkEncode(gpa, bytes, codec.chunk_bytes) catch {
                    self.countDrop(peer);
                    continue;
                };
                defer {
                    for (chunks) |ch| gpa.free(ch);
                    gpa.free(chunks);
                }
                var ok = true;
                var c = s;
                for (chunks) |ch| {
                    writeFrame(self.io, &c, ch) catch {
                        ok = false;
                        break;
                    };
                }
                if (!ok) {
                    self.replaceStream(peer, &c);
                    self.countDrop(peer);
                    continue;
                }
            } else {
                var c = s;
                writeFrame(self.io, &c, bytes) catch {
                    self.replaceStream(peer, &c);
                    self.countDrop(peer);
                    continue;
                };
            }
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.sent += 1;
            peer.mu.unlock();
        }
    }

    /// Socket-error path shared by sender outcomes: close + null the stream
    /// ONLY if it is still the one that failed (a redial may already have
    /// replaced it — never null a healthy successor).
    fn replaceStream(self: *NetNode, peer: *Peer, failed: *Net.Stream) void {
        while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
        defer peer.mu.unlock();
        if (peer.stream) |*cur| {
            if (cur.socket.handle == failed.socket.handle) {
                var c = cur.*;
                c.close(self.io);
                peer.stream = null;
            }
        }
    }

    fn countDrop(self: *NetNode, peer: *Peer) void {
        _ = self;
        while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
        defer peer.mu.unlock();
        peer.dropped += 1;
    }

    fn dialLoop(self: *NetNode) void {
        // Jitter source for backoff (xorshift64*; seeded per node so two
        // nodes never share a retry phase; wall-clock mixed in so two
        // restarts of the same node don't either — determinism is not
        // needed here, desynchronization is).
        var rng: u64 = @as(u64, self.id) *% 0x9E3779B97F4A7C15 ^ @as(u64, @bitCast(nowMs(self.io)));
        if (rng == 0) rng = 0x853C49E6748FEA9B;
        while (self.running.load(.acquire)) {
            // Whole-round map stability: pump-side membership removal waits
            // on this lock (it tryLocks and defers instead of blocking).
            while (!self.peers_mu.tryLock()) std.atomic.spinLoopHint();
            var it = self.peers.valueIterator();
            while (it.next()) |pp| {
                if (!self.running.load(.acquire)) break;
                const p = pp.*;
                while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                const need = p.stream == null;
                const now = nowMs(self.io);
                const due = now >= p.next_dial_ms;
                p.mu.unlock();
                if (!need or !due) continue;
                const s = Net.IpAddress.connect(&p.addr, self.io, .{ .mode = .stream }) catch {
                    // Back off with full jitter (thundering-herd-safe);
                    // saturate the counter (no wraparound to zero delay).
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                    p.dial_fails = @min(p.dial_fails + 1, std.math.maxInt(u32) - 1);
                    p.next_dial_ms = nowMs(self.io) + @as(i64, @intCast(dialSleepMs(p.dial_fails, rng)));
                    p.mu.unlock();
                    continue;
                };
                while (!p.mu.tryLock()) std.atomic.spinLoopHint();
                if (p.stream != null) {
                    // Lost a redial race with ourselves (single dialer, so
                    // only via stop/restart overlap): keep the old one.
                    p.mu.unlock();
                    var c = s;
                    c.close(self.io);
                } else {
                    // Success resets the schedule (next failure starts back
                    // at the base delay, not the capped one).
                    p.stream = s;
                    p.dial_fails = 0;
                    p.next_dial_ms = now;
                    p.mu.unlock();
                }
            }
            self.peers_mu.unlock();
            sleepMs(self.io, 50);
        }
    }

    /// Reader for an accepted connection: receive-only, routes by envelope,
    /// dies with the connection. Closes its socket only if still tracked
    /// (see `untrackConn`): the stop sweep may have closed it already.
    fn readLoop(self: *NetNode, conn: Net.Stream) void {
        var c = conn;
        defer if (self.untrackConn(&c)) c.close(self.io);
        var reasm = codec.Assembler{};
        defer reasm.deinit(self.allocator);
        while (self.running.load(.acquire)) {
            const frame = readFrame(self.allocator, self.io, &c) catch break;
            defer self.allocator.free(frame);
            if (frame.len > 0 and frame[0] == codec.chunk_tag) {
                const done = reasm.feed(self.allocator, frame) catch {
                    _ = self.rx_chunk_drops.fetchAdd(1, .monotonic);
                    continue;
                };
                const whole = done orelse continue;
                defer self.allocator.free(whole);
                var env = codec.decode(self.allocator, whole) catch continue;
                if (env.to != self.id) {
                    env.deinit(self.allocator);
                    continue;
                }
                self.inbox.push(self.allocator, env);
                continue;
            }
            var env = codec.decode(self.allocator, frame) catch continue;
            if (env.to != self.id) {
                env.deinit(self.allocator);
                continue;
            }
            self.inbox.push(self.allocator, env);
        }
    }

    /// Driver-side pump: network inbox -> node, node tick, outbox -> net.
    /// The ONLY place the node is touched (thread-safety by construction).
    /// Timing contract: whoever drives this loop must call it at least
    /// every `Config.tick_ms` (wall clock here) — election/heartbeat
    /// deadlines are wall-ms, so a slower pump stretches every timeout by
    /// the gap (liveness degrades, safety holds). The test driver below
    /// pumps in a tight loop (far faster than any deadline).
    pub fn pump(self: *NetNode) !void {
        var arrived = self.inbox.drain();
        defer arrived.deinit(self.allocator);
        for (arrived.items) |*e| {
            // Move ownership into the node; on overload (OOM) drop the
            // envelope (Raft-tolerant loss, counted implicitly by retry).
            self.node.receive(e.*) catch {
                var m = e.*;
                m.deinit(self.allocator);
            };
        }
        // TCP client requests enter the node exactly like network ones
        // (leader serves, follower forwards) BEFORE the tick so their
        // effects and answers land in this same pump round.
        self.pumpClientRequests();
        try self.node.tick(nowMs(self.io));
        // Membership AFTER tick (commits move voters_index), BEFORE the
        // outbox drains (first messages to a new voter must route).
        try self.syncMembership();
        var out = self.node.takeOutbox();
        defer out.deinit(self.allocator);
        for (out.items) |*e| {
            self.send(e);
        }
        // Hand completed answers to waiting client connections; in-process
        // harness responses are restored to the node untouched.
        self.deliverClientResponses();
    }

    /// Parse a conf-change addr into a dialable socket address. Format is
    /// `host:port` (last colon separates; host is IPv4 dotted or
    /// unbracketed IPv6, parsed by the stdlib). Anything else is a loud
    /// operator error (rejected + counted at sync time, never a stall).
    fn parsePeerAddr(text: []const u8) !Net.IpAddress {
        const ci = std.mem.lastIndexOfScalar(u8, text, ':') orelse return error.InvalidPeerAddr;
        if (ci == 0 or ci + 1 >= text.len) return error.InvalidPeerAddr;
        const port = std.fmt.parseInt(u16, text[ci + 1 ..], 10) catch return error.InvalidPeerAddr;
        return Net.IpAddress.parse(text[0..ci], port) catch return error.InvalidPeerAddr;
    }

    /// Reconcile transport peers with the node's membership table. Runs in
    /// pump (the only node-touching context), after tick (which moves
    /// voters_index) and before the outbox drains (so first messages to a
    /// new voter route immediately). New voters gain a Peer + sender
    /// thread (dialLoop picks them up next round); removed voters lose
    /// sender, socket and map slot, in stop()'s teardown order. A wedged
    /// dial round only DEFERS the sync (tryLock skip, retried next pump);
    /// OOM/spawn failures propagate loudly and also retry (synced_voters
    /// advances only on full success).
    fn syncMembership(self: *NetNode) !void {
        const n = self.node;
        if (self.synced_voters != null and self.synced_voters.? == n.voters_index) return;
        if (!self.peers_mu.tryLock()) return; // dialer mid-round; retry next pump
        defer self.peers_mu.unlock();
        const gpa = self.allocator;
        // Add voters we have no transport for (never self).
        var it = n.voter_addrs.iterator();
        while (it.next()) |kv| {
            const id = kv.key_ptr.*;
            if (id == self.id) continue;
            if (self.peers.contains(id)) continue;
            const addr = parsePeerAddr(kv.value_ptr.*) catch {
                self.addr_rejects += 1;
                std.log.warn("node {d}: unparsable conf addr for voter {d}, peer not added", .{ self.id, id });
                continue;
            };
            const p = try gpa.create(Peer);
            errdefer gpa.destroy(p);
            p.* = .{ .id = id, .addr = addr };
            p.queue = SendQueue.init(self.config.send_queue_items, self.config.send_queue_bytes);
            try self.peers.put(gpa, id, p);
            errdefer _ = self.peers.remove(id);
            p.sender_thread = try std.Thread.spawn(.{}, senderLoop, .{ self, p });
        }
        // Drop transport for removed voters. Sender joined before socket
        // teardown (no writer races the close); the dialer is excluded by
        // peers_mu, the sender doesn't touch the map — no thread can hold
        // this pointer afterwards, so destroy is immediate.
        var drop: std.ArrayList(NodeID) = .empty;
        defer drop.deinit(gpa);
        var pit = self.peers.keyIterator();
        while (pit.next()) |pid| {
            if (!n.voter_addrs.contains(pid.*)) try drop.append(gpa, pid.*);
        }
        for (drop.items) |pid| {
            const p = self.peers.fetchRemove(pid).?.value;
            p.queue.close(self.io);
            if (p.sender_thread) |t| {
                t.join();
                p.sender_thread = null;
            }
            while (!p.mu.tryLock()) std.atomic.spinLoopHint();
            if (p.stream) |*s| {
                s.shutdown(self.io, .both) catch {};
                s.close(self.io);
                p.stream = null;
            }
            p.mu.unlock();
            p.queue.drain(gpa);
            p.queue.deinit(gpa);
            gpa.destroy(p);
        }
        self.synced_voters = n.voters_index;
    }

    /// Pump-side send: encode + enqueue, never touching a socket. All
    /// framing, chunking and writes happen in the peer's sender thread, so
    /// a slow peer can never stall heartbeats to others (the pre-queue
    /// design held the peer lock across bulk writes). Unknown peers and
    /// encode failures drop + count, exactly like before.
    fn send(self: *NetNode, env: *message.Envelope) void {
        const gpa = self.allocator;
        const peer = self.peers.get(env.to) orelse {
            var m = env.*;
            m.deinit(gpa);
            return;
        };
        const bytes = codec.encode(gpa, env) catch {
            // OOM only (no size check inside); count it so stalls are
            // visible instead of silent.
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.dropped += 1;
            peer.mu.unlock();
            var m = env.*;
            m.deinit(gpa);
            return;
        };
        // push() always consumes bytes (frees on closed/OOM) and reports
        // shed load; the envelope shell is ours either way (encode duped).
        const shed = peer.queue.push(gpa, self.io, bytes);
        if (shed > 0) {
            while (!peer.mu.tryLock()) std.atomic.spinLoopHint();
            peer.dropped += shed;
            peer.mu.unlock();
        }
        var m = env.*;
        m.deinit(gpa);
    }
};

fn clientRequestFrame(gpa: std.mem.Allocator, id: u64, kind: u8, body: []const u8) ![]u8 {
    if (body.len > max_frame_bytes - client_header_len) return error.Corruption;
    const out = try gpa.alloc(u8, client_header_len + body.len);
    errdefer gpa.free(out);
    out[0] = client_req_tag;
    std.mem.writeInt(u64, out[1..9], id, .little);
    out[9] = kind;
    std.mem.writeInt(u32, out[10..14], @intCast(body.len), .little);
    @memcpy(out[client_header_len..], body);
    return out;
}

const ClientResponseFrame = struct {
    id: u64,
    result: u8,
    body: []const u8, // borrowed from the frame
};

fn parseClientResponse(frame: []const u8) ?ClientResponseFrame {
    if (frame.len < client_header_len) return null;
    if (frame[0] != client_resp_tag) return null;
    const id = std.mem.readInt(u64, frame[1..9], .little);
    const result = frame[9];
    if (result > 1) return null;
    const len = std.mem.readInt(u32, frame[10..14], .little);
    if (len != frame.len - client_header_len) return null;
    return .{ .id = id, .result = result, .body = frame[client_header_len..] };
}

/// TCP client for the client-port protocol. Connect to ANY node; followers
/// forward through Raft. On transport failure or an `abort` answer the
/// caller retries (see `request`), always with the SAME request id — the
/// leader dedup cache makes retries at-most-once. Value type: `deinit`.
/// TCP client helper: connects to a node's client port and exchanges
/// request/response frames with timeout + retry.
pub const Client = struct {
    allocator: std.mem.Allocator,
    io: Io,
    addr: Net.IpAddress,
    stream: ?Net.Stream = null,
    next_id: u64,

    /// `id_base` must be unique per client SESSION: ids are the dedup key,
    /// so two clients sharing one collide in the leader's cache and can be
    /// served each other's answers. Distinct bases (or a random u64) keep
    /// sessions apart; wall-clock seeding alone collides for clients opened
    /// in the same millisecond.
    pub fn open(allocator: std.mem.Allocator, io: Io, addr: Net.IpAddress, id_base: u64) !Client {
        std.debug.assert(id_base != 0);
        return .{ .allocator = allocator, .io = io, .addr = addr, .next_id = id_base *% 0x9E3779B97F4A7C15 | 1 };
    }

    /// Drop the cached socket and poison the client handle.
    /// Why: reusing a stale socket across reconnects corrupts framing;
    /// deinit forces a fresh connection on next use and releases OS fd.
    /// Contract: after call `self` is undefined; in-flight requests must
    /// already have completed or been abandoned by the caller.
    /// Interaction: only touches the TCP stream; no Raft state involved.
    pub fn deinit(self: *Client) void {
        self.drop();
        self.* = undefined;
    }

    fn drop(self: *Client) void {
        if (self.stream) |*s| {
            s.shutdown(self.io, .both) catch {};
            s.close(self.io);
            self.stream = null;
        }
    }

    /// One request over a fresh-or-reused connection, retrying with the
    /// SAME id up to `attempts` rounds (reconnect included) and returning
    /// the owned decoded response. `abort` answers count as retryable:
    /// nothing was applied or the dedup cache has the outcome.
    pub fn request(self: *Client, kind: ClientKind, body: []const u8, attempts: usize) !message.Response {
        std.debug.assert(attempts > 0);
        const id = self.next_id;
        self.next_id +%= 2; // odd stride: ids never collide with ourselves
        var attempt: usize = 0;
        while (attempt < attempts) : (attempt += 1) {
            if (self.stream == null) {
                self.stream = Net.IpAddress.connect(&self.addr, self.io, .{ .mode = .stream }) catch continue;
            }
            const frame = try clientRequestFrame(self.allocator, id, @intFromEnum(kind), body);
            defer self.allocator.free(frame);
            var s = self.stream.?;
            writeFrame(self.io, &s, frame) catch {
                self.drop();
                continue;
            };
            const rframe = readFrame(self.allocator, self.io, &s) catch {
                self.drop();
                continue;
            };
            defer self.allocator.free(rframe);
            const parsed = parseClientResponse(rframe) orelse {
                self.drop();
                continue;
            };
            if (parsed.id != id) {
                self.drop();
                continue;
            }
            const resp = self.decode(kind, parsed) catch {
                self.drop();
                continue;
            };
            if (resp == .err and resp.err == .abort and attempt + 1 < attempts) {
                // Back off a touch: the original may still be executing and
                // an instant re-ask just earns another abort.
                sleepMs(self.io, 10);
                continue;
            }
            return resp;
        }
        return error.ClientExhausted;
    }

    /// Decode according to the kind WE asked (the wire carries no kind on
    /// responses; a client always knows what it sent).
    fn decode(self: *Client, kind: ClientKind, f: ClientResponseFrame) !message.Response {
        if (f.result == 1) {
            if (f.body.len != 1) return error.Corruption;
            const e: message.ClientError = switch (f.body[0]) {
                1 => .abort,
                2 => .not_leader,
                else => return error.Corruption,
            };
            return .{ .err = e };
        }
        if (f.result != 0) return error.Corruption;
        return switch (kind) {
            .read => .{ .read = try self.allocator.dupe(u8, f.body) }, // caller deinits
            .write => .{ .write = try self.allocator.dupe(u8, f.body) },
            .status => blk: {
                if (f.body.len != 32) return error.Corruption;
                break :blk .{ .status = .{
                    .leader = std.mem.readInt(u64, f.body[0..8], .little),
                    .term = std.mem.readInt(u64, f.body[8..16], .little),
                    .commit_index = std.mem.readInt(u64, f.body[16..24], .little),
                    .applied_index = std.mem.readInt(u64, f.body[24..32], .little),
                } };
            },
            _ => error.Corruption,
        };
    }
};

/// Index embedded in a `.write` response body (applied entry index).
pub fn writeResponseIndex(response: *const message.Response) ?Index {
    if (response.* != .write or response.write.len < 8) return null;
    return std.mem.readInt(u64, response.write[0..8], .little);
}

/// Wall-clock-driven cluster over loopback TCP: same scenarios as the
/// deterministic simulator, with real sockets, threads and timeouts.
/// Flakiness budget: generous deadlines (tens of seconds), sequential
/// tests, distinct ports/dirs per test, SO_REUSEADDR everywhere.
/// Multi-node TCP mesh harness: ports, lifecycle, and pump scheduling
/// over real sockets (production-shaped counterpart of Cluster).
pub const NetCluster = struct {
    allocator: std.mem.Allocator,
    io: Io,
    base_dir: []u8, // owned
    seed: u64,
    config: Config,
    size: usize,
    port_base: u16,
    nodes: std.AutoHashMapUnmanaged(NodeID, *NetNode),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    next_req_id: u64,
    /// Dedicated pump thread for pure client-port tests (the test thread
    /// blocks in socket I/O). EXCLUSIVE with harness mutators (propose,
    /// kill, restart, runUntilLeader): those share the pump thread's
    /// node-touching contract. Start it after leader election; stop it
    /// before anything else.
    pump_thread: ?std.Thread = null,
    pump_stop: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    /// Open `n` nodes (`1..=n`) on `port_base+1..=port_base+n`.
    /// Client port for node `id` (peer port + offset; disjoint range).
    pub const client_port_offset: u16 = 500;

    /// Client-port number for node `id` (peer port + fixed offset).
    /// Why: client traffic uses a disjoint port range from Raft peer ports
    /// so a single listener per node can demux by port; deterministic
    /// mapping keeps harness wiring simple.
    /// Contract: pure lookup; `id` must be a live member id. Never fails.
    /// Interaction: consumed by `clientAddr` and `open`/harness setup.
    pub fn clientPort(self: *const NetCluster, id: NodeID) u16 {
        return self.port_base + client_port_offset + @as(u16, @intCast(id));
    }

    /// Loopback client address for node `id`.
    /// Why: clients connect by id without knowing ports; centralizes the
    /// port->address mapping so harnesses stay in sync with `clientPort`.
    /// Contract: pure lookup; never fails or allocates.
    /// Interaction: used by `Client.open` callers and tests.
    pub fn clientAddr(self: *const NetCluster, id: NodeID) Net.IpAddress {
        return .{ .ip4 = .loopback(self.clientPort(id)) };
    }

    /// Allocate a cluster of `n` NetNodes on ports `port_base+1..` with
    /// shared config/seed, but do not start pumps (call `startPumps`).
    /// Why: opening must finish all fallible setup (dirs, stores, nodes)
    /// before any thread/listener runs, so partial failures clean up via
    /// errdefer without live threads.
    /// Contract: returns owned `*NetCluster`; caller must `close`. `n>=1`.
    /// Interaction: creates N `NetNode`s and their furnace DBs under
    /// `base_dir`; wires peer addresses for the static mesh.
    pub fn open(
        allocator: std.mem.Allocator,
        io: Io,
        base_dir: []const u8,
        n: usize,
        port_base: u16,
        config: Config,
        seed: u64,
    ) !*NetCluster {
        std.debug.assert(n >= 1);
        const self = try allocator.create(NetCluster);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = try allocator.dupe(u8, base_dir),
            .seed = seed,
            .config = config,
            .size = n,
            .port_base = port_base,
            .nodes = .empty,
            .dirs = .empty,
            .down = .empty,
            .next_req_id = 1,
        };
        errdefer {
            self.closeParts();
            allocator.free(self.base_dir);
            allocator.destroy(self);
        }
        const dir = Io.Dir.cwd();
        dir.createDirPath(io, base_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(allocator);
        var id: NodeID = 1;
        while (id <= n) : (id += 1) {
            try addrs.put(allocator, id, .{ .ip4 = .loopback(port_base + @as(u16, @intCast(id))) });
        }
        id = 1;
        while (id <= n) : (id += 1) {
            try self.addNode(id, &addrs);
        }
        return self;
    }

    fn nodeDirName(self: *NetCluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    fn addNode(
        self: *NetCluster,
        id: NodeID,
        addrs: *const std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress),
    ) !void {
        const gpa = self.allocator;
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }

    /// Start the dedicated pump loop (see `pump_thread`).
    pub fn startPumps(self: *NetCluster) !void {
        self.pump_stop.store(false, .release);
        self.pump_thread = try std.Thread.spawn(.{}, pumpLoop, .{self});
    }

    /// Signal the pump thread to stop and join it.
    /// Why: pumps touch every node; stopping them before close prevents
    /// use-after-free of node/store memory by in-flight pump iterations.
    /// Contract: idempotent-ish (join only if thread present); never fails.
    /// Interaction: sets the atomic `pump_stop` flag consumed by
    /// `pumpLoop`; pairs with `startPumps`.
    pub fn stopPumps(self: *NetCluster) void {
        self.pump_stop.store(true, .release);
        if (self.pump_thread) |t| {
            t.join();
            self.pump_thread = null;
        }
    }

    fn pumpLoop(self: *NetCluster) void {
        while (!self.pump_stop.load(.acquire)) {
            self.pumpAll() catch break;
            sleepMs(self.io, 2);
        }
    }

    fn closeParts(self: *NetCluster) void {
        self.stopPumps();
        var nit = self.nodes.valueIterator();
        while (nit.next()) |np| np.*.close();
        self.nodes.deinit(self.allocator);
        var dit = self.dirs.valueIterator();
        while (dit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.down.deinit(self.allocator);
    }

    /// Stop pumps, close every node, and free the cluster allocation.
    /// Why: close is the single release path for a NetCluster; must stop
    /// pumps and join threads before freeing nodes/stores.
    /// Contract: after close `self` is poisoned; call `stopPumps` implicitly.
    /// Does not delete `base_dir` on disk.
    /// Interaction: closes each `NetNode` (which closes `raft_node.Node`),
    /// frees dirs/peers/inboxes and the allocator-owned base_dir.
    pub fn close(self: *NetCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    fn isUp(self: *NetCluster, id: NodeID) bool {
        return !self.down.contains(id) and self.nodes.contains(id);
    }

    /// Pump every live node once (network in, tick, network out).
    pub fn pumpAll(self: *NetCluster) !void {
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            try kv.value_ptr.*.pump();
        }
    }

    /// Live leader id, if exactly one node considers itself leader.
    pub fn leader(self: *NetCluster) ?NodeID {
        var found: ?NodeID = null;
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            if (!kv.value_ptr.*.node.isLeader()) continue;
            if (found != null) return null;
            found = kv.key_ptr.*;
        }
        return found;
    }

    /// Poll until a single leader emerges or the deadline passes.
    pub fn runUntilLeader(self: *NetCluster, deadline_ms: u64) !NodeID {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            if (self.leader()) |id| return id;
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.NoLeader;
    }

    /// Propose a write command on the current leader.
    pub fn propose(self: *NetCluster, command: []const u8) !struct { leader: NodeID, index: Index, id: u64 } {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = node.node.propose(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx, .id = id };
    }

    /// Poll until some live node has committed `index`.
    pub fn waitCommitted(self: *NetCluster, index: Index, deadline_ms: u64) !void {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                if (kv.value_ptr.*.node.log.commit_index >= index) return;
            }
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.Timeout;
    }

    /// Poll until a quorum of the leader's CURRENT config applied `index`
    /// (membership-aware: removed nodes stop receiving and joining nodes
    /// are not yet voters — see Cluster.waitApplied for the rationale).
    pub fn waitApplied(self: *NetCluster, index: Index, deadline_ms: u64) !void {
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            if (self.leader()) |leader_id| {
                const ldr = self.nodes.get(leader_id).?;
                const quorum = ldr.node.clusterSize() / 2 + 1;
                var checked: usize = 0;
                var done = true;
                var it = self.nodes.iterator();
                while (it.next()) |kv| {
                    const id = kv.key_ptr.*;
                    if (!self.isUp(id)) continue;
                    if (!ldr.node.voter_addrs.contains(id)) continue;
                    checked += 1;
                    if (kv.value_ptr.*.node.applied_index < index) done = false;
                }
                if (checked >= quorum and done) return;
            }
            try self.pumpAll();
            sleepMs(self.io, 2);
        }
        return error.Timeout;
    }

    /// Result of a membership proposal (named: anonymous struct returns are
    /// distinct types and cannot unify across wrappers).
    pub const ConfResult = struct { leader: NodeID, index: Index };

    /// Propose a single-step voter add on the current leader (wire the new
    /// node's transport first — see `joinNode`).
    pub fn proposeConfAdd(self: *NetCluster, node: NodeID, addr: []const u8) !ConfResult {
        return self.proposeConf(.add, node, addr);
    }

    /// Propose a single-step voter remove on the current leader.
    pub fn proposeConfRemove(self: *NetCluster, node: NodeID) !ConfResult {
        return self.proposeConf(.remove, node, "");
    }

    fn proposeConf(self: *NetCluster, op: types.ConfOp, node: NodeID, addr: []const u8) !ConfResult {
        const lid = self.leader() orelse return error.NoLeader;
        const ldr = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = ldr.node.proposeConfChange(op, node, addr, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx };
    }

    /// Snapshot of the current leader's voter list (owned).
    pub fn currentVoters(self: *NetCluster, gpa: std.mem.Allocator) ![]types.Voter {
        const lid = self.leader() orelse return error.NoLeader;
        return self.nodes.get(lid).?.node.voters(gpa);
    }

    /// Open a transport node as a NON-VOTER seeded with `initial_voters`
    /// (the live config), on port `port_base + id`. It follows passively
    /// until a committed conf change admits it; the current voters then
    /// dial the addr carried by that entry (Node.syncMembership).
    pub fn joinNode(self: *NetCluster, id: NodeID, initial_voters: []const types.Voter) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        const dir = Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        // Seed the voter table on disk first: Node.open prefers persisted
        // voters over its transport args, so it opens WITHOUT a self-vote.
        {
            const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
            defer db.close();
            try persist.saveVoters(kv_mod.fromDb(db), gpa, 0, initial_voters);
        }
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(gpa);
        {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                try addrs.put(gpa, kv.key_ptr.*, .{ .ip4 = .loopback(self.port_base + @as(u16, @intCast(kv.key_ptr.*))) });
            }
        }
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), &addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }

    /// Direct (possibly stale) read from one node's state machine.
    pub fn readLocal(self: *NetCluster, id: NodeID, command: []const u8) ![]u8 {
        const n = self.nodes.get(id) orelse return error.UnknownNode;
        var sm = n.store.stateMachine();
        return sm.read(sm.ctx, command);
    }

    /// Full linearizable read from the current leader.
    pub fn readOnLeader(self: *NetCluster, command: []const u8, deadline_ms: u64) ![]u8 {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        node.node.clientRead(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        const end = nowMs(self.io) + @as(i64, @intCast(deadline_ms));
        while (nowMs(self.io) < end) {
            try self.pumpAll();
            sleepMs(self.io, 2);
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                var resps = kv.value_ptr.*.node.takeResponses();
                defer resps.deinit(self.allocator);
                for (resps.items) |*r| {
                    defer r.deinit(self.allocator);
                    if (r.id != id) continue;
                    switch (r.response) {
                        .read => |b| return try self.allocator.dupe(u8, b),
                        .err => return error.Aborted,
                        else => return error.UnexpectedResponse,
                    }
                }
            }
        }
        return error.Timeout;
    }

    /// Crash a node: stop threads, close handles, keep its directory.
    pub fn kill(self: *NetCluster, id: NodeID) !void {
        const kv = self.nodes.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// Restart a killed node from its on-disk state (same port).
    pub fn restart(self: *NetCluster, id: NodeID) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
        defer addrs.deinit(gpa);
        var pid: NodeID = 1;
        while (pid <= self.size) : (pid += 1) {
            try addrs.put(gpa, pid, .{ .ip4 = .loopback(self.port_base + @as(u16, @intCast(pid))) });
        }
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const node = try NetNode.open(gpa, self.io, id, dirname, self.port_base + @as(u16, @intCast(id)), self.clientPort(id), &addrs, self.config, self.seed + id);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
        errdefer _ = self.nodes.fetchRemove(id);
        try node.start();
    }
};

const net_test_config: Config = .{
    .election_timeout_min_ms = 40,
    .election_timeout_max_ms = 80,
    .heartbeat_interval_ms = 10,
    .max_append_entries = 100,
    .snapshot_threshold = 0,
    // Wall clock here: keep snapshot resends well inside test deadlines.
    .snapshot_retry_ms = 200,
    // Client handlers answer abort after this long (fast test failures).
    .client_timeout_ms = 500,
};

fn openNetCluster(gpa: std.mem.Allocator, io: Io, base: []const u8, n: usize, port_base: u16) !*NetCluster {
    const dir = Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return NetCluster.open(gpa, io, base, n, port_base, net_test_config, 9000);
}

test "net three nodes elect, replicate and read" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n1-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 1);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    try std.testing.expect(lid >= 1 and lid <= 3);
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "nk{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "nv{d}", .{i});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 30000);
        try c.waitApplied(p.index, 30000);
        const q = try store_mod.encodeGet(gpa, k);
        defer gpa.free(q);
        const got = try c.readOnLeader(q, 30000);
        defer gpa.free(got);
        try std.testing.expect(got[0] == 1);
    }
}

test "net leader kill fails over without losing committed writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n2-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 101);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const p0 = try c.runUntilLeader(30000);
    const op = try store_mod.encodeSet(gpa, "fk", "fv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    try c.kill(p0);
    const p1 = try c.runUntilLeader(30000);
    try std.testing.expect(p1 != p0);
    // Committed write survives on the new leader.
    const q = try store_mod.encodeGet(gpa, "fk");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 30000);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    // Old leader restarts and rejoins as a follower.
    try c.restart(p0);
    const p2 = try c.runUntilLeader(30000);
    try std.testing.expect(p2 == p1);
}

test "net conf change adds a voter over the wire" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n3-001";
    const port_base = test_port_base + 201;
    var c = try openNetCluster(gpa, io, base, 3, port_base);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(30000);
    const op = try store_mod.encodeSet(gpa, "mk", "mv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    // Node 4 joins as a non-voter seeded with the live config.
    const voters = try c.currentVoters(gpa);
    defer node_mod.Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const joiner = c.nodes.get(4).?;
    try std.testing.expect(!joiner.node.isVoter());
    // Add it through Raft: the conf entry carries its dial address; the
    // leader picks it up via syncMembership and replicates the log.
    var ab: [64]u8 = undefined;
    const addr = try std.fmt.bufPrint(&ab, "127.0.0.1:{d}", .{port_base + 4});
    const add = try c.proposeConfAdd(4, addr);
    try c.waitCommitted(add.index, 30000);
    const end = nowMs(io) + 30000;
    while (!joiner.node.isVoter() and nowMs(io) < end) {
        try c.pumpAll();
        sleepMs(io, 2);
    }
    try std.testing.expect(joiner.node.isVoter());
    // Fresh writes reach the new voter; it serves reads from its own state.
    const op2 = try store_mod.encodeSet(gpa, "mk2", "mv2");
    defer gpa.free(op2);
    const p2 = try c.propose(op2);
    try c.waitCommitted(p2.index, 30000);
    try c.waitApplied(p2.index, 30000);
    const q = try store_mod.encodeGet(gpa, "mk2");
    defer gpa.free(q);
    const got = try c.readLocal(4, q);
    defer gpa.free(got);
    try std.testing.expect(got.len > 0 and got[0] == 1);
    // Membership survives a restart of the new node (persisted voters win).
    try c.kill(4);
    try c.restart(4);
    _ = try c.runUntilLeader(30000);
    try std.testing.expect(c.nodes.get(4).?.node.isVoter());
}

test "net conf change removes a voter and tears down its transport" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-n4-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 221);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const rm = try c.proposeConfRemove(fid);
    try c.waitCommitted(rm.index, 30000);
    try c.waitApplied(rm.index, 30000);
    // Pump-side membership sync drops the removed peer's transport (socket
    // + sender thread) on the survivors; the leader stops tracking it.
    const end = nowMs(io) + 30000;
    while (nowMs(io) < end) {
        const ldr = c.nodes.get(c.leader() orelse return error.NoLeader).?;
        while (!ldr.peers_mu.tryLock()) std.atomic.spinLoopHint();
        const still_there = ldr.peers.contains(fid);
        ldr.peers_mu.unlock();
        if (!still_there) break;
        try c.pumpAll();
        sleepMs(io, 2);
    }
    const ldr = c.nodes.get(c.leader().?) orelse return error.NoLeader;
    while (!ldr.peers_mu.tryLock()) std.atomic.spinLoopHint();
    const still_there = ldr.peers.contains(fid);
    ldr.peers_mu.unlock();
    try std.testing.expect(!still_there);
    // The remaining pair still commits.
    const op = try store_mod.encodeSet(gpa, "rk", "rv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 30000);
    try c.waitApplied(p.index, 30000);
    // Operator decommissions the removed node.
    try c.kill(fid);
    try std.testing.expect(c.leader() != null);
}

test "net node lifecycle starts pumps stops cleanly" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-ndebug-001";
    const dir = Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var addrs = std.AutoHashMapUnmanaged(NodeID, Io.net.IpAddress){};
    defer addrs.deinit(gpa);
    var n = try NetNode.open(gpa, io, 1, "test-raft-ndebug-001/n1", test_port_base + 191, 0, &addrs, net_test_config, 777);
    defer n.close();
    try n.start();
    var i: usize = 0;
    while (i < 50) : (i += 1) {
        try n.pump();
    }
}

test "net client port serves writes, reads and status with forwarding" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-nc1-001";
    var c = try openNetCluster(gpa, io, base, 3, test_port_base + 241);
    defer {
        c.close();
        Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(30000);
    // The test thread blocks in client I/O, so a pump thread drives the
    // cluster from here on (exclusive with harness mutators).
    try c.startPumps();
    defer c.stopPumps();
    var lead_cli = try Client.open(gpa, io, c.clientAddr(lid), @as(u64, @intCast(nowMs(io))));
    defer lead_cli.deinit();
    const set = try store_mod.encodeSet(gpa, "ck", "cv");
    defer gpa.free(set);
    var w = try lead_cli.request(.write, set, 200);
    defer w.deinit(gpa);
    try std.testing.expect(writeResponseIndex(&w).? > 0);
    const getq = try store_mod.encodeGet(gpa, "ck");
    defer gpa.free(getq);
    var r = try lead_cli.request(.read, getq, 200);
    defer r.deinit(gpa);
    try std.testing.expect(r == .read);
    try std.testing.expect(r.read.len > 0 and r.read[0] == 1);
    var st = try lead_cli.request(.status, "", 200);
    defer st.deinit(gpa);
    try std.testing.expect(st == .status);
    try std.testing.expectEqual(lid, st.status.leader);
    // A follower's client port forwards through Raft.
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    var fcli = try Client.open(gpa, io, c.clientAddr(fid), @as(u64, @intCast(nowMs(io))) ^ 0xA5A5_A5A5_A5A5_A5A5);
    defer fcli.deinit();
    const set2 = try store_mod.encodeSet(gpa, "fk2", "fv2");
    defer gpa.free(set2);
    var w2 = try fcli.request(.write, set2, 200);
    defer w2.deinit(gpa);
    try std.testing.expect(writeResponseIndex(&w2) != null);
    const q2 = try store_mod.encodeGet(gpa, "fk2");
    defer gpa.free(q2);
    var r2 = try fcli.request(.read, q2, 200);
    defer r2.deinit(gpa);
    try std.testing.expect(r2 == .read);
    try std.testing.expect(r2.read.len > 0 and r2.read[0] == 1);
}

test "dial backoff schedule is exponential and capped" {
    try std.testing.expectEqual(@as(u64, 100), dialBackoffMs(0));
    try std.testing.expectEqual(@as(u64, 200), dialBackoffMs(1));
    try std.testing.expectEqual(@as(u64, 400), dialBackoffMs(2));
    try std.testing.expectEqual(@as(u64, 3200), dialBackoffMs(5));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(6));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(100));
    try std.testing.expectEqual(@as(u64, 5000), dialBackoffMs(std.math.maxInt(u32)));
    // Full jitter stays inside [0, backoff] for a sweep of inputs.
    var i: u32 = 0;
    while (i < 8) : (i += 1) {
        const cap = dialBackoffMs(i);
        var r: u64 = 0;
        while (r < 50) : (r += 1) {
            const s = dialSleepMs(i, r *% 0x9E3779B97F4A7C15 +% i);
            try std.testing.expect(s <= cap);
        }
    }
    // Zero-rand edge: sleep 0 is legal (immediate retry, still correct).
    try std.testing.expectEqual(@as(u64, 0), dialSleepMs(0, 0));
}

test "send queue fifo, drop-oldest, close semantics" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var q = SendQueue.init(3, 1 << 20);
    defer q.deinit(gpa);
    // FIFO order.
    for ([_][]const u8{ "a", "bb", "ccc" }) |s| {
        try std.testing.expectEqual(@as(usize, 0), q.push(gpa, io, try gpa.dupe(u8, s)));
    }
    // Full by count: oldest ("a") shed, newcomer kept.
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "dddd")));
    q.close(io); // pop drains, then reports null (never blocks on empty)
    var got: std.ArrayList([]const u8) = .empty;
    defer got.deinit(gpa);
    while (q.pop(gpa, io)) |b| {
        try got.append(gpa, b);
    }
    defer {
        for (got.items) |b| gpa.free(b);
    }
    try std.testing.expectEqual(@as(usize, 3), got.items.len);
    try std.testing.expectEqualStrings("bb", got.items[0]);
    try std.testing.expectEqualStrings("ccc", got.items[1]);
    try std.testing.expectEqualStrings("dddd", got.items[2]);
    // Closed queue frees input, reports dropped, then pops null.
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "x")));
    q.close(io);
    q.close(io); // idempotent
    try std.testing.expect(q.pop(gpa, io) == null);
    q.drain(gpa); // idempotent, empty
}

test "send queue byte cap sheds oldest" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var q = SendQueue.init(1024, 10);
    defer q.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), q.push(gpa, io, try gpa.dupe(u8, "12345")));
    // 5 + 8 > 10 bytes: oldest shed even though count allows more.
    try std.testing.expectEqual(@as(usize, 1), q.push(gpa, io, try gpa.dupe(u8, "12345678")));
    const first = q.pop(gpa, io).?;
    defer gpa.free(first);
    try std.testing.expectEqualStrings("12345678", first);
    q.close(io);
    try std.testing.expect(q.pop(gpa, io) == null);
}
