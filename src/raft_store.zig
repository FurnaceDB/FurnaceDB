//! Pebble-backed Raft state machine (toydb `raft/state.rs` KV test machine,
//! production-grade here): applies replicated KV ops to a pebble DB.
//!
//! Op encoding (always >= 1 byte, so empty command bytes unambiguously mean
//! the leader-election noop):
//! * write: kind u8 (`1`=set, `2`=del) + key_len uvarint + key + [val_len + value]
//! * read:  kind u8 (`0`=get) + key_len uvarint + key
//! * write result: applied index u64LE; read result: found u8 + [val].
//! The applied index is persisted under the raft prefix atomically with each
//! apply batch, so replays after a crash are idempotent and safe.

const std = @import("std");
const types = @import("raft_types.zig");
const node_mod = @import("raft_node.zig");
const persist = @import("raft_persist.zig");
const db_mod = @import("db.zig");
const util = @import("util.zig");

pub const Index = types.Index;

pub const OpKind = enum(u8) {
    get = 0,
    set = 1,
    del = 2,
    _,
};

/// Encode a point write op (owned).
pub fn encodeSet(allocator: std.mem.Allocator, key: []const u8, value: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.set));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    try util.encodeUvarint(&out, allocator, value.len);
    try out.appendSlice(allocator, value);
    return out.toOwnedSlice(allocator);
}

/// Encode a point delete op (owned).
pub fn encodeDel(allocator: std.mem.Allocator, key: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.del));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    return out.toOwnedSlice(allocator);
}

/// Encode a point read command (owned).
pub fn encodeGet(allocator: std.mem.Allocator, key: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.get));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    return out.toOwnedSlice(allocator);
}

const DecodedOp = struct {
    kind: OpKind,
    key: []const u8, // borrowed
    value: []const u8, // borrowed (empty for del)
};

fn decodeOp(cmd: []const u8) !DecodedOp {
    if (cmd.len < 1) return error.Corruption;
    const kind = std.enums.fromInt(OpKind, cmd[0]) orelse return error.Corruption;
    var pos: usize = 1;
    const kl = try util.decodeUvarint(cmd[pos..]);
    pos += kl.len;
    const klen: usize = @intCast(kl.value);
    if (pos + klen > cmd.len) return error.Corruption;
    const key = cmd[pos .. pos + klen];
    pos += klen;
    var value: []const u8 = &.{};
    if (kind == .set) {
        const vl = try util.decodeUvarint(cmd[pos..]);
        pos += vl.len;
        const vlen: usize = @intCast(vl.value);
        if (pos + vlen != cmd.len) return error.Corruption;
        value = cmd[pos .. pos + vlen];
    } else if (pos != cmd.len) {
        return error.Corruption;
    }
    return .{ .kind = kind, .key = key, .value = value };
}

/// Applied-index key under the raft prefix.
fn appliedKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, persist.prefix);
    try out.appendSlice(gpa, "applied");
    return out.toOwnedSlice(gpa);
}

/// State machine applying replicated ops to a borrowed pebble DB.
/// All handles borrow; the cluster owns the DB and the store.
pub const PebbleStateMachine = struct {
    allocator: std.mem.Allocator,
    db: *db_mod.DB,
    applied_index: Index,

    /// Open against an existing DB, recovering the applied index.
    pub fn open(allocator: std.mem.Allocator, db: *db_mod.DB) !*PebbleStateMachine {
        const self = try allocator.create(PebbleStateMachine);
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .db = db, .applied_index = 0 };
        const k = try appliedKey(allocator);
        defer allocator.free(k);
        if (try db.get(k)) |v| {
            defer allocator.free(v);
            if (v.len != 8) return error.Corruption;
            self.applied_index = std.mem.readInt(u64, v[0..8], .little);
        }
        return self;
    }

    pub fn close(self: *PebbleStateMachine) void {
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    pub fn stateMachine(self: *PebbleStateMachine) node_mod.StateMachine {
        return .{
            .ctx = self,
            .getAppliedIndex = struct {
                fn f(ctx: ?*anyopaque) Index {
                    const s: *PebbleStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applied_index;
                }
            }.f,
            .apply = struct {
                fn f(ctx: ?*anyopaque, entry: *const types.Entry) anyerror![]u8 {
                    const s: *PebbleStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applyEntry(entry);
                }
            }.f,
            .read = struct {
                fn f(ctx: ?*anyopaque, command: []const u8) anyerror![]u8 {
                    const s: *PebbleStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.readCommand(command);
                }
            }.f,
            .takeSnapshot = struct {
                fn f(ctx: ?*anyopaque, gpa: std.mem.Allocator) anyerror![]u8 {
                    const s: *PebbleStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.takeSnapshot(gpa);
                }
            }.f,
            .installSnapshot = struct {
                fn f(ctx: ?*anyopaque, data: []const u8) anyerror!void {
                    const s: *PebbleStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.installSnapshot(data);
                }
            }.f,
        };
    }

    fn applyEntry(self: *PebbleStateMachine, entry: *const types.Entry) ![]u8 {
        // Noop (leader-election marker): just advance.
        if (entry.command == null) {
            try self.setApplied(entry.index);
            return try self.allocator.alloc(u8, 0);
        }
        const op = try decodeOp(entry.command.?);
        var b = self.db.newBatch();
        defer b.deinit();
        switch (op.kind) {
            .set => try b.set(op.key, op.value),
            .del => try b.delete(op.key),
            .get => return error.Corruption, // reads must never replicate
            _ => return error.Corruption,
        }
        // Atomic with the op: crash replay re-applies idempotently.
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, entry.index, .little);
        try b.set(ak, &ab);
        try self.db.apply(&b);
        self.applied_index = entry.index;
        var out: [8]u8 = undefined;
        std.mem.writeInt(u64, &out, entry.index, .little);
        return try self.allocator.dupe(u8, &out);
    }

    fn setApplied(self: *PebbleStateMachine, index: Index) !void {
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, index, .little);
        try self.db.set(ak, &ab);
        self.applied_index = index;
    }

    fn readCommand(self: *PebbleStateMachine, command: []const u8) ![]u8 {
        const op = try decodeOp(command);
        if (op.kind != .get) return error.Corruption;
        const v = try self.db.get(op.key);
        defer if (v) |x| self.allocator.free(x);
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(self.allocator);
        if (v) |val| {
            try out.append(self.allocator, 1);
            try util.encodeUvarint(&out, self.allocator, val.len);
            try out.appendSlice(self.allocator, val);
        } else {
            try out.append(self.allocator, 0);
        }
        return out.toOwnedSlice(self.allocator);
    }

    /// Snapshot image: applied u64LE + count u32LE + klen/key/vlen/value records.
    /// Only non-raft-prefixed user keys are included.
    fn takeSnapshot(self: *PebbleStateMachine, gpa: std.mem.Allocator) ![]u8 {
        var kvs: std.ArrayList(struct { k: []u8, v: []u8 }) = .empty;
        defer {
            for (kvs.items) |*kv| {
                gpa.free(kv.k);
                gpa.free(kv.v);
            }
            kvs.deinit(gpa);
        }
        var it = try self.db.newIter(.{});
        defer it.deinit();
        it.seekToFirst();
        while (it.valid()) : (it.next()) {
            if (std.mem.startsWith(u8, it.key(), persist.prefix)) continue;
            try kvs.append(gpa, .{
                .k = try gpa.dupe(u8, it.key()),
                .v = try gpa.dupe(u8, it.value()),
            });
        }
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        var hb: [12]u8 = undefined;
        std.mem.writeInt(u64, hb[0..8], self.applied_index, .little);
        std.mem.writeInt(u32, hb[8..12], @intCast(kvs.items.len), .little);
        try out.appendSlice(gpa, &hb);
        for (kvs.items) |*kv| {
            try util.encodeUvarint(&out, gpa, kv.k.len);
            try out.appendSlice(gpa, kv.k);
            try util.encodeUvarint(&out, gpa, kv.v.len);
            try out.appendSlice(gpa, kv.v);
        }
        return out.toOwnedSlice(gpa);
    }

    fn installSnapshot(self: *PebbleStateMachine, data: []const u8) !void {
        if (data.len < 12) return error.Corruption;
        const applied = std.mem.readInt(u64, data[0..8], .little);
        const n = std.mem.readInt(u32, data[8..12], .little);
        var pos: usize = 12;
        var b = self.db.newBatch();
        defer b.deinit();
        // Delete all current user keys first.
        var it = try self.db.newIter(.{});
        defer it.deinit();
        it.seekToFirst();
        while (it.valid()) : (it.next()) {
            if (!std.mem.startsWith(u8, it.key(), persist.prefix)) {
                try b.delete(it.key());
            }
        }
        var i: u32 = 0;
        while (i < n) : (i += 1) {
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            const klen: usize = @intCast(kl.value);
            if (pos + klen > data.len) return error.Corruption;
            const k = data[pos .. pos + klen];
            pos += klen;
            const vl = try util.decodeUvarint(data[pos..]);
            pos += vl.len;
            const vlen: usize = @intCast(vl.value);
            if (pos + vlen > data.len) return error.Corruption;
            try b.set(k, data[pos .. pos + vlen]);
            pos += vlen;
        }
        if (pos != data.len) return error.Corruption;
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, applied, .little);
        try b.set(ak, &ab);
        try self.db.apply(&b);
        self.applied_index = applied;
    }
};

test "store apply/read roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-raft-store-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var store = try PebbleStateMachine.open(gpa, database);
    defer store.close();
    var sm = store.stateMachine();
    try std.testing.expectEqual(@as(Index, 0), sm.getAppliedIndex(sm.ctx));
    const op = try encodeSet(gpa, "k", "v");
    defer gpa.free(op);
    const res = try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op });
    defer gpa.free(res);
    try std.testing.expectEqual(@as(Index, 1), sm.getAppliedIndex(sm.ctx));
    const q = try encodeGet(gpa, "k");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    // Noop advances without touching data.
    const noop = try sm.apply(sm.ctx, &.{ .index = 2, .term = 1, .command = null });
    defer gpa.free(noop);
    try std.testing.expectEqual(@as(Index, 2), sm.getAppliedIndex(sm.ctx));
}

test "store snapshot install roundtrip" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-raft-store-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer database.close();
    var store = try PebbleStateMachine.open(gpa, database);
    defer store.close();
    var sm = store.stateMachine();
    const op1 = try encodeSet(gpa, "a", "1");
    defer gpa.free(op1);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op1 }));
    const op2 = try encodeSet(gpa, "b", "2");
    defer gpa.free(op2);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 2, .term = 1, .command = op2 }));
    const snap = try sm.takeSnapshot(sm.ctx, gpa);
    defer gpa.free(snap);
    // Diverge, then restore.
    const op3 = try encodeSet(gpa, "c", "3");
    defer gpa.free(op3);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 3, .term = 1, .command = op3 }));
    try sm.installSnapshot(sm.ctx, snap);
    try std.testing.expectEqual(@as(Index, 2), sm.getAppliedIndex(sm.ctx));
    const q = try encodeGet(gpa, "c");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0); // "c" gone after restore
}
