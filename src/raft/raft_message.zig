//! Raft wire protocol (toydb `raft/message.rs` analogue).
//!
//! Differences from toydb, all driven by in-process deterministic simulation:
//! * Messages are moved between nodes (never serialized); there is no TCP.
//! * `RequestID` is a harness counter, not a UUID.
//! * `ClientRequest` carries `reply_to` (`0` = local client). Forwarders
//!   rewrite it to their own id and track the request, so answers come
//!   straight back and complete exactly once; untracked arrivals are
//!   dropped (the originator always has an abort/retry path).
//! * Extra `snapshot` / `snapshot_response` messages: toydb has no log
//!   compaction; we add snapshots so long-lived clusters stay bounded.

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
    from: NodeID,
    to: NodeID,
    term: Term,
    message: Message,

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

    pub fn deinit(self: *Request, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status => {},
        }
        self.* = undefined;
    }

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
    leader: NodeID,
    term: Term,
    commit_index: Index,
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

    pub fn deinit(self: *Response, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .read => |c| allocator.free(c),
            .write => |c| allocator.free(c),
            .status, .err => {},
        }
        self.* = undefined;
    }

    /// Deep copy (for dedup caches that own their own response copy).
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
