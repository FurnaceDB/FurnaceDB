//! Raft core scalar types (toydb `raft` module analogue).
//! Node IDs are small integers (`0` is reserved for "local client" in
//! `reply_to` fields and never addresses a real node).

const std = @import("std");

/// Address of a cluster member (`1..=cluster_size`).
pub const NodeID = u64;

/// Reserved pseudo-ID meaning "the local test client", used as `reply_to`
/// for client requests injected directly into a node.
pub const local_client: NodeID = 0;

/// Monotonic term number (`0` = pre-vote).
pub const Term = u64;

/// 1-based log position (`0` = "no entry / null index").
pub const Index = u64;

/// Read-index sequence number for linearizable reads.
pub const ReadSequence = u64;

/// Client request identifier assigned by the harness (toydb uses UUIDs;
/// a cluster-wide counter is enough for deterministic simulation).
pub const RequestID = u64;

/// Reserved first byte for client-submitted commands. The persisted Raft
/// log uses this prefix for internal records (membership changes); a
/// client command starting with it would be misread after a restart, so
/// `Node.appendAndReplicate` rejects such commands loudly at admission.
/// Never valid in user traffic (the KV codecs emit leading kinds 0/1/2).
pub const reserved_cmd_byte: u8 = 0xFF;

/// One replicated log entry. `command == null` is the leader-election noop.
pub const Entry = struct {
    index: Index,
    term: Term,
    command: ?[]u8, // owned; null = noop

    /// Deep copy.
    pub fn clone(self: *const Entry, allocator: std.mem.Allocator) !Entry {
        return .{
            .index = self.index,
            .term = self.term,
            .command = if (self.command) |c| try allocator.dupe(u8, c) else null,
        };
    }

    pub fn deinit(self: *Entry, allocator: std.mem.Allocator) void {
        if (self.command) |c| allocator.free(c);
        self.* = undefined;
    }
};

test "entry clone roundtrip" {
    const gpa = std.testing.allocator;
    var e = Entry{ .index = 7, .term = 3, .command = try gpa.dupe(u8, "op") };
    defer e.deinit(gpa);
    var c = try e.clone(gpa);
    defer c.deinit(gpa);
    try std.testing.expectEqual(@as(Index, 7), c.index);
    try std.testing.expectEqual(@as(Term, 3), c.term);
    try std.testing.expectEqualStrings("op", c.command.?);
    var n = Entry{ .index = 1, .term = 1, .command = null };
    defer n.deinit(gpa);
    var n2 = try n.clone(gpa);
    defer n2.deinit(gpa);
    try std.testing.expect(n2.command == null);
}
