//! Raft wire protocol (toydb `raft/message.rs` analogue).
//! 比喻：Message 是节点之间递送的“信封”——Envelope 是信封,Message 是信纸,
//! 节点只认信封上的 from/to/term,信纸内容由各 handler 解读。
//!
//! # 为什么消息是内存移动而非 TCP 序列化
//!
//! 本端口面向确定性仿真:所有节点在同一进程,消息以所有权转移方式
//! 递送,从不走网络。这样 crash/replay 可以按消息顺序回放,故障注入
//! 也只需丢弃消息而非模拟丢包。真正的 TCP 序列化在 `raft_codec.zig`
//! 单独实现,与内存消息同构 (Envelope <-> bytes 双向无损),仿真通过
//! 后再切到网络层。
//!
//! # 为什么 reply_to 要被转发者改写
//!
//! 客户端请求可能被非 leader 转发:转发者把 reply_to 改成自己并记录
//! 请求,保证响应“直线返回、恰好完成一次”;未跟踪的响应被丢弃
//! (发起者永远有 abort/retry 路径)。这避免了“响应绕回原始客户端”
//! 时的多跳路由与重复完成。
//!
//! # 为什么额外加 snapshot/snapshot_response
//!
//! toydb 无日志压缩;本端口为长寿命集群加入快照,避免日志无限增长。
//! 快照消息把“缺失的压缩前缀”一次性推给落后 follower,并顺带携带
//! 成员表 (voters + voters_index),否则重加入节点会永远保留旧配置。
//!
//! # 明确不做
//!
//! * 不做消息加密/鉴权:仿真环境可信;生产层 (TLS) 在传输层处理。
//! * 不做消息去重:Raft 用 term+index 幂等,重复消息 harmless。
//! * Envelope 不携带 CRC:内存移动无损坏;TCP 路径由 `raft_codec` +
//!   传输层 framing 负责完整性。
//!
//! # 不变量
//!
//! * Envelope 的 payloads 全部 owned:接收方处理后必须 `deinit`,否则泄漏
//!   (testing allocator 会报)。
//! * `reply_to == 0` 表示本地测试客户端,永不是真实节点。
//! * 快照消息的 voters/voters_index 只在“比接收方更新”时被采用
//!   (见 Node 安装路径),避免 adopted 旧配置。
//!
//! # Envelope 物理布局 (内存)
//!
//!    Envelope { from: u64, to: u64, term: u64, message: Message }
//!    Message 是带 tag 的联合体 (tag 1..12 对应变体声明顺序);
//!    具体字节布局见 `raft_codec.zig` (wire v2)。

const std = @import("std");
const types = @import("raft_types.zig");

pub const NodeID = types.NodeID;
pub const Term = types.Term;
pub const Index = types.Index;
pub const ReadSequence = types.ReadSequence;
pub const RequestID = types.RequestID;
pub const Entry = types.Entry;

/// Envelope routing a message between nodes. The sender moves ownership to
/// the transport; the receiver owns and must `deinit` it after handling.
pub const Envelope = struct {
    /// Sender node id.
    from: NodeID,
    /// Recipient node id.
    to: NodeID,
    /// Sender's current term (for stale-reply detection).
    term: Term,
    /// Owned payload; receiver must `deinit` after handling.
    message: Message,

    /// Free the owned message payload and poison self.
    pub fn deinit(self: *Envelope, allocator: std.mem.Allocator) void {
        self.message.deinit(allocator);
        self.* = undefined;
    }
};

/// Client request kinds (toydb `Request`).
pub const Request = union(enum) {
    read: []u8, // owned read command, leader-only, never replicated
    write: []u8, // owned write command, replicated then applied everywhere
    status: void,

    /// Free owned command bytes and poison self.
    pub fn deinit(self: *Request, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status => {},
        }
        self.* = undefined;
    }

    /// Deep copy (owned command bytes).
    pub fn clone(self: *const Request, allocator: std.mem.Allocator) !Request {
        return switch (self.*) {
            .read => |c| .{ .read = try allocator.dupe(u8, c) },
            .write => |c| .{ .write = try allocator.dupe(u8, c) },
            .status => .status,
        };
    }
};

/// Leader status snapshot served for `Request.status`.
pub const Status = struct {
    /// Current leader id (0 if none).
    leader: NodeID,
    /// Leader's term.
    term: Term,
    /// Highest committed index.
    commit_index: Index,
    /// Highest applied index (state machine progress).
    applied_index: Index,
};

/// Client-visible failures (toydb surfaces these via `Err(Abort)` etc.).
pub const ClientError = enum {
    /// Leadership/term changed mid-flight; the client must retry.
    abort,
    /// Submitted to a non-leader with no known leader to forward to.
    not_leader,
};

/// Client response kinds (toydb `Response`, plus errors).
pub const Response = union(enum) {
    read: []u8, // owned read result
    write: []u8, // owned apply result
    status: Status,
    err: ClientError,

    /// Free owned read/write bytes and poison self.
    pub fn deinit(self: *Response, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status, .err => {},
        }
        self.* = undefined;
    }

    /// Deep copy (for dedup caches that own their own response copy).
    /// Deep copy (owned read/write bytes).
    pub fn clone(self: *const Response, allocator: std.mem.Allocator) !Response {
        return switch (self.*) {
            .read => |c| .{ .read = try allocator.dupe(u8, c) },
            .write => |c| .{ .write = try allocator.dupe(u8, c) },
            .status => |s| .{ .status = s },
            .err => |e| .{ .err = e },
        };
    }
};

/// Completed client request routed back to `reply_to`.
pub const ClientResponse = struct {
    id: RequestID,
    response: Response,

    /// Free the owned response and poison self.
    pub fn deinit(self: *ClientResponse, allocator: std.mem.Allocator) void {
        self.response.deinit(allocator);
        self.* = undefined;
    }
};

/// Messages exchanged between Raft nodes. Payloads are owned; see `deinit`.
pub const Message = union(enum) {
    /// Candidate solicits votes; granted only if its log is at least as
    /// up-to-date as the voter's (toydb `Campaign`).
    campaign: struct {
        last_index: Index,
        last_term: Term,
    },
    /// Vote grant (followers only; candidates/leaders always deny).
    campaign_response: struct {
        vote: bool,
    },
    /// Leader heartbeat: liveness + commit advancement + read quorum.
    /// `last_index` implies the leader's term (noop entry on election win).
    heartbeat: struct {
        last_index: Index,
        commit_index: Index,
        read_seq: ReadSequence,
    },
    /// Follower heartbeat reply; nonzero `match_index` proves log match.
    heartbeat_response: struct {
        match_index: Index,
        read_seq: ReadSequence,
    },
    /// Log replication after `base_index`/`base_term` (empty = probe).
    append: struct {
        base_index: Index,
        base_term: Term,
        entries: []Entry, // owned
    },
    /// Append outcome: nonzero `match_index` accepts, nonzero
    /// `reject_index` asks the leader to retry earlier.
    append_response: struct {
        match_index: Index,
        reject_index: Index,
    },
    /// Read-index probe for linearizable reads.
    read: struct {
        seq: ReadSequence,
    },
    /// Read-index confirmation.
    read_response: struct {
        seq: ReadSequence,
    },
    /// Snapshot install for followers missing compacted prefix. `voters`
    /// + `voters_index` carry the membership as of `last_index`: a follower
    /// installing this snapshot adopts them iff newer than its own (see
    /// Node install path) — otherwise a rejoining node would keep a stale
    /// config forever (its conf entries compacted away) and campaign/vote
    /// its way into permanent churn.
    snapshot: struct {
        last_index: Index,
        last_term: Term,
        data: []u8, // owned opaque state bytes
        voters: []types.Voter, // owned voter list (addrs owned)
        voters_index: Index, // log index that produced `voters` (0 = initial)
    },
    /// Snapshot install outcome.
    snapshot_response: struct {
        ok: bool,
    },
    /// Client request (from harness with `reply_to == 0`, or forwarded).
    client_request: struct {
        reply_to: NodeID,
        id: RequestID,
        request: Request,
    },
    /// Client response routed toward `reply_to`.
    client_response: struct {
        reply_to: NodeID,
        id: RequestID,
        response: Response,
    },

    /// Free every owned payload of the current message variant and poison
    /// self.
    /// Why: `Envelope` payloads are owned by the receiver; deinit is the
    /// only release path and must dispatch per variant (append entries,
    /// snapshot data/voters, client request/response) to avoid leaking
    /// owned slices. Idempotent variants carry nothing.
    /// Contract: after call `self` is undefined; must not be called twice.
    /// Interaction: invoked by `Envelope.deinit` and by transport drop
    /// paths in `raft_net`; never touches the node state machine.
    pub fn deinit(self: *Message, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .append => |*a| {
                for (a.entries) |*e| e.deinit(allocator);
                allocator.free(a.entries);
            },
            .snapshot => |*s| {
                allocator.free(s.data);
                for (s.voters) |*v| v.deinit(allocator);
                allocator.free(s.voters);
            },
            .client_request => |*c| c.request.deinit(allocator),
            .client_response => |*c| c.response.deinit(allocator),
            .campaign, .campaign_response, .heartbeat, .heartbeat_response, .read, .read_response, .append_response, .snapshot_response => {},
        }
        self.* = undefined;
    }

    /// Message variant name for logs/debugging.
    pub fn name(self: *const Message) []const u8 {
        return switch (self.*) {
            .campaign => "campaign",
            .campaign_response => "campaign_response",
            .heartbeat => "heartbeat",
            .heartbeat_response => "heartbeat_response",
            .append => "append",
            .append_response => "append_response",
            .read => "read",
            .read_response => "read_response",
            .snapshot => "snapshot",
            .snapshot_response => "snapshot_response",
            .client_request => "client_request",
            .client_response => "client_response",
        };
    }
};

test "envelope deinit frees payloads" {
    const gpa = std.testing.allocator;
    var entries = try gpa.alloc(Entry, 1);
    entries[0] = .{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "cmd") };
    var env = Envelope{
        .from = 1,
        .to = 2,
        .term = 3,
        .message = .{ .append = .{ .base_index = 0, .base_term = 0, .entries = entries } },
    };
    try std.testing.expectEqualStrings("append", env.message.name());
    env.deinit(gpa);
}

test "request/response clone" {
    const gpa = std.testing.allocator;
    var req = Request{ .write = try gpa.dupe(u8, "op") };
    defer req.deinit(gpa);
    var dup = try req.clone(gpa);
    defer dup.deinit(gpa);
    try std.testing.expectEqualStrings("op", dup.write);
    var resp = ClientResponse{ .id = 9, .response = .{ .err = .abort } };
    defer resp.deinit(gpa);
    try std.testing.expect(resp.response == .err);
}
