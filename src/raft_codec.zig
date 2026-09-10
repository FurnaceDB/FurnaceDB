//! Raft wire codec: `Envelope` <-> bytes for TCP transport (`raft_net.zig`).
//!
//! Format v1 (all integers little-endian; lengths are uvarints):
//! ```text
//! envelope := version:u8(=1) from:u64 to:u64 term:u64 message
//! message  := tag:u8 body
//! ```
//! Tags 1..12 mirror `Message` variants in declaration order; scalars are
//! fixed u64, blobs are uvarint-len + bytes, enums are single bytes.
//! Unknown version/tag/kind fails closed (`error.Corruption`); trailing
//! bytes after one envelope are also corruption (framing is the
//! transport's job — see `raft_net` length prefixes — so any surplus here
//! means a framing bug, and failing loudly is the point).

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const util = @import("util.zig");

pub const Envelope = message.Envelope;
pub const Message = message.Message;
pub const Request = message.Request;
pub const Response = message.Response;
pub const Entry = types.Entry;

pub const version: u8 = 1;

/// Frame payload cap enforced by the transport (64MB); documented here so
/// both sides share the constant. Larger snapshots need chunking (out of
/// scope v1 — the sender fails the write loudly instead of truncating).
pub const max_frame_bytes: usize = 64 << 20;

const W = struct {
    list: std.ArrayList(u8),
    gpa: std.mem.Allocator,

    fn p8(self: *W, v: u8) !void {
        try self.list.append(self.gpa, v);
    }
    fn p64(self: *W, v: u64) !void {
        var b: [8]u8 = undefined;
        std.mem.writeInt(u64, &b, v, .little);
        try self.list.appendSlice(self.gpa, &b);
    }
    fn pbytes(self: *W, b: []const u8) !void {
        try util.encodeUvarint(&self.list, self.gpa, b.len);
        try self.list.appendSlice(self.gpa, b);
    }
};

const R = struct {
    buf: []const u8,
    pos: usize = 0,

    fn g8(self: *R) !u8 {
        if (self.pos >= self.buf.len) return error.Corruption;
        defer self.pos += 1;
        return self.buf[self.pos];
    }
    fn g64(self: *R) !u64 {
        if (self.pos + 8 > self.buf.len) return error.Corruption;
        defer self.pos += 8;
        return std.mem.readInt(u64, self.buf[self.pos..][0..8], .little);
    }
    fn gbytes(self: *R) ![]const u8 {
        const ln = try util.decodeUvarint(self.buf[self.pos..]);
        self.pos += ln.len;
        const s = try util.checkedSlice(self.buf, self.pos, ln.value);
        self.pos += s.len;
        return s;
    }
};

fn encodeEntry(w: *W, e: *const Entry) !void {
    try w.p64(e.index);
    try w.p64(e.term);
    if (e.command) |c| {
        try w.p8(1);
        try w.pbytes(c);
    } else {
        try w.p8(0);
    }
}

fn decodeEntry(gpa: std.mem.Allocator, r: *R) !Entry {
    const index = try r.g64();
    const term = try r.g64();
    const has = try r.g8();
    if (has == 0) return .{ .index = index, .term = term, .command = null };
    if (has != 1) return error.Corruption;
    return .{ .index = index, .term = term, .command = try gpa.dupe(u8, try r.gbytes()) };
}

fn encodeRequest(w: *W, q: *const Request) !void {
    switch (q.*) {
        .read => |c| {
            try w.p8(0);
            try w.pbytes(c);
        },
        .write => |c| {
            try w.p8(1);
            try w.pbytes(c);
        },
        .status => try w.p8(2),
    }
}

fn decodeRequest(gpa: std.mem.Allocator, r: *R) !Request {
    return switch (try r.g8()) {
        0 => .{ .read = try gpa.dupe(u8, try r.gbytes()) },
        1 => .{ .write = try gpa.dupe(u8, try r.gbytes()) },
        2 => .status,
        else => error.Corruption,
    };
}

fn encodeResponse(w: *W, r: *const Response) !void {
    switch (r.*) {
        .read => |b| {
            try w.p8(0);
            try w.pbytes(b);
        },
        .write => |b| {
            try w.p8(1);
            try w.pbytes(b);
        },
        .status => |s| {
            try w.p8(2);
            try w.p64(s.leader);
            try w.p64(s.term);
            try w.p64(s.commit_index);
            try w.p64(s.applied_index);
        },
        .err => |e| {
            try w.p8(3);
            try w.p8(switch (e) {
                .abort => 0,
                .not_leader => 1,
            });
        },
    }
}

fn decodeResponse(gpa: std.mem.Allocator, r: *R) !Response {
    return switch (try r.g8()) {
        0 => .{ .read = try gpa.dupe(u8, try r.gbytes()) },
        1 => .{ .write = try gpa.dupe(u8, try r.gbytes()) },
        2 => .{ .status = .{
            .leader = try r.g64(),
            .term = try r.g64(),
            .commit_index = try r.g64(),
            .applied_index = try r.g64(),
        } },
        3 => .{ .err = switch (try r.g8()) {
            0 => .abort,
            1 => .not_leader,
            else => return error.Corruption,
        } },
        else => error.Corruption,
    };
}

fn encodeMessage(w: *W, m: *const Message) !void {
    switch (m.*) {
        .campaign => |c| {
            try w.p8(1);
            try w.p64(c.last_index);
            try w.p64(c.last_term);
        },
        .campaign_response => |c| {
            try w.p8(2);
            try w.p8(if (c.vote) 1 else 0);
        },
        .heartbeat => |h| {
            try w.p8(3);
            try w.p64(h.last_index);
            try w.p64(h.commit_index);
            try w.p64(h.read_seq);
        },
        .heartbeat_response => |h| {
            try w.p8(4);
            try w.p64(h.match_index);
            try w.p64(h.read_seq);
        },
        .append => |a| {
            try w.p8(5);
            try w.p64(a.base_index);
            try w.p64(a.base_term);
            try util.encodeUvarint(&w.list, w.gpa, a.entries.len);
            for (a.entries) |*e| try encodeEntry(w, e);
        },
        .append_response => |a| {
            try w.p8(6);
            try w.p64(a.match_index);
            try w.p64(a.reject_index);
        },
        .read => |r| {
            try w.p8(7);
            try w.p64(r.seq);
        },
        .read_response => |r| {
            try w.p8(8);
            try w.p64(r.seq);
        },
        .snapshot => |s| {
            try w.p8(9);
            try w.p64(s.last_index);
            try w.p64(s.last_term);
            try w.pbytes(s.data);
        },
        .snapshot_response => |s| {
            try w.p8(10);
            try w.p8(if (s.ok) 1 else 0);
        },
        .client_request => |c| {
            try w.p8(11);
            try w.p64(c.reply_to);
            try w.p64(c.id);
            try encodeRequest(w, &c.request);
        },
        .client_response => |c| {
            try w.p8(12);
            try w.p64(c.reply_to);
            try w.p64(c.id);
            try encodeResponse(w, &c.response);
        },
    }
}

fn decodeMessage(gpa: std.mem.Allocator, r: *R) !Message {
    return switch (try r.g8()) {
        1 => .{ .campaign = .{ .last_index = try r.g64(), .last_term = try r.g64() } },
        2 => .{ .campaign_response = .{ .vote = (try r.g8()) != 0 } },
        3 => .{ .heartbeat = .{
            .last_index = try r.g64(),
            .commit_index = try r.g64(),
            .read_seq = try r.g64(),
        } },
        4 => .{ .heartbeat_response = .{ .match_index = try r.g64(), .read_seq = try r.g64() } },
        5 => {
            const base_index = try r.g64();
            const base_term = try r.g64();
            const n = try util.decodeUvarint(r.buf[r.pos..]);
            r.pos += n.len;
            if (n.value > 1 << 20) return error.Corruption; // absurd batch
            const entries = try gpa.alloc(Entry, @intCast(n.value));
            var done: usize = 0;
            errdefer {
                var i: usize = 0;
                while (i < done) : (i += 1) entries[i].deinit(gpa);
                gpa.free(entries);
            }
            while (done < entries.len) : (done += 1) {
                entries[done] = try decodeEntry(gpa, r);
            }
            return .{ .append = .{ .base_index = base_index, .base_term = base_term, .entries = entries } };
        },
        6 => .{ .append_response = .{ .match_index = try r.g64(), .reject_index = try r.g64() } },
        7 => .{ .read = .{ .seq = try r.g64() } },
        8 => .{ .read_response = .{ .seq = try r.g64() } },
        9 => .{ .snapshot = .{
            .last_index = try r.g64(),
            .last_term = try r.g64(),
            .data = try gpa.dupe(u8, try r.gbytes()),
        } },
        10 => .{ .snapshot_response = .{ .ok = (try r.g8()) != 0 } },
        11 => {
            const reply_to = try r.g64();
            const id = try r.g64();
            const req = try decodeRequest(gpa, r);
            return .{ .client_request = .{ .reply_to = reply_to, .id = id, .request = req } };
        },
        12 => {
            const reply_to = try r.g64();
            const id = try r.g64();
            const resp = try decodeResponse(gpa, r);
            return .{ .client_response = .{ .reply_to = reply_to, .id = id, .response = resp } };
        },
        else => error.Corruption,
    };
}

/// Encode one envelope (owned bytes).
pub fn encode(gpa: std.mem.Allocator, env: *const Envelope) ![]u8 {
    var w = W{ .list = .empty, .gpa = gpa };
    errdefer w.list.deinit(gpa);
    try w.p8(version);
    try w.p64(env.from);
    try w.p64(env.to);
    try w.p64(env.term);
    try encodeMessage(&w, &env.message);
    return w.list.toOwnedSlice(gpa);
}

/// Decode exactly one envelope (owned); trailing bytes are corruption.
pub fn decode(gpa: std.mem.Allocator, buf: []const u8) !Envelope {
    var r = R{ .buf = buf };
    if ((try r.g8()) != version) return error.Corruption;
    const from = try r.g64();
    const to = try r.g64();
    const term = try r.g64();
    var msg = try decodeMessage(gpa, &r);
    errdefer msg.deinit(gpa);
    if (r.pos != buf.len) return error.Corruption;
    return .{ .from = from, .to = to, .term = term, .message = msg };
}

fn roundtrip(gpa: std.mem.Allocator, env: Envelope) !void {
    const bytes = try encode(gpa, &env);
    defer gpa.free(bytes);
    var back = try decode(gpa, bytes);
    defer back.deinit(gpa);
    try std.testing.expectEqual(env.from, back.from);
    try std.testing.expectEqual(env.to, back.to);
    try std.testing.expectEqual(env.term, back.term);
    try std.testing.expectEqualStrings(env.message.name(), back.message.name());
}

test "codec roundtrips every variant" {
    const gpa = std.testing.allocator;
    const cmd = try gpa.dupe(u8, "op-bytes");
    defer gpa.free(cmd);
    const snap = try gpa.dupe(u8, "snap-image");
    defer gpa.free(snap);
    const entries = try gpa.alloc(Entry, 2);
    defer {
        for (entries) |*e| e.deinit(gpa);
        gpa.free(entries);
    }
    entries[0] = .{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "a") };
    entries[1] = .{ .index = 2, .term = 1, .command = null };
    const envs = [_]Envelope{
        .{ .from = 1, .to = 2, .term = 3, .message = .{ .campaign = .{ .last_index = 9, .last_term = 2 } } },
        .{ .from = 2, .to = 1, .term = 3, .message = .{ .campaign_response = .{ .vote = true } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .heartbeat = .{ .last_index = 9, .commit_index = 7, .read_seq = 42 } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .heartbeat_response = .{ .match_index = 9, .read_seq = 42 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .append = .{ .base_index = 7, .base_term = 4, .entries = entries } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .append_response = .{ .match_index = 9, .reject_index = 0 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .read = .{ .seq = 11 } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .read_response = .{ .seq = 11 } } },
        .{ .from = 1, .to = 2, .term = 4, .message = .{ .snapshot = .{ .last_index = 5, .last_term = 3, .data = snap } } },
        .{ .from = 2, .to = 1, .term = 4, .message = .{ .snapshot_response = .{ .ok = true } } },
        .{ .from = 0, .to = 1, .term = 4, .message = .{ .client_request = .{ .reply_to = 0, .id = 77, .request = .{ .write = cmd } } } },
        .{ .from = 1, .to = 0, .term = 4, .message = .{ .client_response = .{ .reply_to = 0, .id = 77, .response = .{ .err = .not_leader } } } },
    };
    for (envs) |e| try roundtrip(gpa, e);
    // Status-carrying variants (exercising the nested Status struct).
    const st = Envelope{
        .from = 1,
        .to = 0,
        .term = 4,
        .message = .{ .client_response = .{
            .reply_to = 0,
            .id = 78,
            .response = .{ .status = .{ .leader = 1, .term = 4, .commit_index = 9, .applied_index = 9 } },
        } },
    };
    try roundtrip(gpa, st);
    // (status carries no owned data; nothing to free)
    const rd = Envelope{
        .from = 0,
        .to = 1,
        .term = 4,
        .message = .{ .client_request = .{ .reply_to = 0, .id = 79, .request = .status } },
    };
    try roundtrip(gpa, rd);
}

test "codec rejects hostile inputs" {
    const gpa = std.testing.allocator;
    const cmd = try gpa.dupe(u8, "payload-123");
    defer gpa.free(cmd);
    const env = Envelope{
        .from = 1,
        .to = 2,
        .term = 9,
        .message = .{ .append = .{
            .base_index = 3,
            .base_term = 2,
            .entries = @constCast(&[_]Entry{.{ .index = 4, .term = 2, .command = cmd }}),
        } },
    };
    const bytes = try encode(gpa, &env);
    defer gpa.free(bytes);
    // Every strict prefix fails cleanly (never panics, never leaks: the
    // testing allocator would report either).
    var cut: usize = 0;
    while (cut < bytes.len) : (cut += 1) {
        if (decode(gpa, bytes[0..cut])) |back| {
            var m = back;
            m.deinit(gpa);
            try std.testing.expect(false); // strict prefixes must not decode
        } else |_| {}
    }
    // Trailing garbage, bad version, bad tag: all corruption.
    {
        var tainted = try gpa.dupe(u8, bytes);
        defer gpa.free(tainted);
        tainted[0] = 99;
        try std.testing.expectError(error.Corruption, decode(gpa, tainted));
    }
    {
        var tainted = try gpa.alloc(u8, bytes.len + 1);
        defer gpa.free(tainted);
        @memcpy(tainted[0..bytes.len], bytes);
        tainted[bytes.len] = 0xAA;
        try std.testing.expectError(error.Corruption, decode(gpa, tainted));
    }
    try std.testing.expectError(error.Corruption, decode(gpa, &.{ 1, 2, 3 }));
    try std.testing.expectError(error.Corruption, decode(gpa, &.{}));
}
