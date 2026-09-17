//! Furnace-backed Raft state machine (toydb `raft/state.rs` KV test machine,
//! production-grade here): applies replicated KV ops to a furnace DB.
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
const kv_mod = @import("../kv/kv.zig");
const util = @import("../kv/util.zig");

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
    const key = try util.checkedSlice(cmd, pos, kl.value);
    pos += key.len;
    var value: []const u8 = &.{};
    if (kind == .set) {
        const vl = try util.decodeUvarint(cmd[pos..]);
        pos += vl.len;
        value = try util.checkedSlice(cmd, pos, vl.value);
        pos += value.len;
        if (pos != cmd.len) return error.Corruption;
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

/// State machine applying replicated ops to a borrowed key-value store.
/// Takes the `KvStore` interface (not `*db.DB`): production passes
/// `kv.fromDb(db)`, unit tests pass a `MemStore`.
/// All handles borrow; the cluster owns the backend and the store.
pub const FurnaceStateMachine = struct {
    allocator: std.mem.Allocator,
    store: kv_mod.KvStore,
    applied_index: Index,

    /// Open against an existing store, recovering the applied index.
    pub fn open(allocator: std.mem.Allocator, store: kv_mod.KvStore) !*FurnaceStateMachine {
        const self = try allocator.create(FurnaceStateMachine);
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .store = store, .applied_index = 0 };
        const k = try appliedKey(allocator);
        defer allocator.free(k);
        if (try store.get(allocator, k)) |v| {
            defer allocator.free(v);
            if (v.len != 8) return error.Corruption;
            self.applied_index = std.mem.readInt(u64, v[0..8], .little);
        }
        return self;
    }

    pub fn close(self: *FurnaceStateMachine) void {
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    pub fn stateMachine(self: *FurnaceStateMachine) node_mod.StateMachine {
        return .{
            .ctx = self,
            .getAppliedIndex = struct {
                fn f(ctx: ?*anyopaque) Index {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applied_index;
                }
            }.f,
            .apply = struct {
                fn f(ctx: ?*anyopaque, entry: *const types.Entry) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applyEntry(entry);
                }
            }.f,
            .read = struct {
                fn f(ctx: ?*anyopaque, command: []const u8) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.readCommand(command);
                }
            }.f,
            .takeSnapshot = struct {
                fn f(ctx: ?*anyopaque, gpa: std.mem.Allocator) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.takeSnapshot(gpa);
                }
            }.f,
            .installSnapshot = struct {
                fn f(ctx: ?*anyopaque, data: []const u8) anyerror!void {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.installSnapshot(data);
                }
            }.f,
        };
    }

    fn applyEntry(self: *FurnaceStateMachine, entry: *const types.Entry) ![]u8 {
        // Noop (leader-election marker): just advance.
        if (entry.command == null) {
            try self.setApplied(entry.index);
            return try self.allocator.alloc(u8, 0);
        }
        const op = try decodeOp(entry.command.?);
        // Raft's own reserved keys are never valid user data: a replicated
        // write targeting them would corrupt hard state, log or snapshots.
        if (std.mem.startsWith(u8, op.key, persist.prefix)) return error.Corruption;
        // Atomic with the op: crash replay re-applies idempotently.
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, entry.index, .little);
        switch (op.kind) {
            .set => try self.store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab } }),
            .del => try self.store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab } }),
            .get => return error.Corruption, // reads must never replicate
            _ => return error.Corruption,
        }
        self.applied_index = entry.index;
        var out: [8]u8 = undefined;
        std.mem.writeInt(u64, &out, entry.index, .little);
        return try self.allocator.dupe(u8, &out);
    }

    fn setApplied(self: *FurnaceStateMachine, index: Index) !void {
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, index, .little);
        try self.store.put(ak, &ab);
        self.applied_index = index;
    }

    fn readCommand(self: *FurnaceStateMachine, command: []const u8) ![]u8 {
        const op = try decodeOp(command);
        if (op.kind != .get) return error.Corruption;
        // Reserved keys are invisible to client reads (see applyEntry).
        if (std.mem.startsWith(u8, op.key, persist.prefix)) {
            var out: [1]u8 = .{0};
            return try self.allocator.dupe(u8, &out);
        }
        const v = try self.store.get(self.allocator, op.key);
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
    fn takeSnapshot(self: *FurnaceStateMachine, gpa: std.mem.Allocator) ![]u8 {
        const kvs = try self.store.scan(gpa, "");
        defer kv_mod.freeKVs(gpa, kvs);
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        var hb: [12]u8 = undefined;
        std.mem.writeInt(u64, hb[0..8], self.applied_index, .little);
        // Count first: reserved keys are filtered out of the image.
        var n: u32 = 0;
        for (kvs) |*kv| {
            if (!std.mem.startsWith(u8, kv.key, persist.prefix)) n += 1;
        }
        std.mem.writeInt(u32, hb[8..12], n, .little);
        try out.appendSlice(gpa, &hb);
        for (kvs) |*kv| {
            if (std.mem.startsWith(u8, kv.key, persist.prefix)) continue;
            try util.encodeUvarint(&out, gpa, kv.key.len);
            try out.appendSlice(gpa, kv.key);
            try util.encodeUvarint(&out, gpa, kv.value.len);
            try out.appendSlice(gpa, kv.value);
        }
        return out.toOwnedSlice(gpa);
    }

    fn installSnapshot(self: *FurnaceStateMachine, data: []const u8) !void {
        if (data.len < 12) return error.Corruption;
        const applied = std.mem.readInt(u64, data[0..8], .little);
        const n = std.mem.readInt(u32, data[8..12], .little);
        // Validate the image BEFORE touching storage: corrupt input must fail
        // before any scan/apply work starts, not midway (same atomicity the
        // old batch path had, but with errors surfacing in parse order).
        var pos: usize = 12;
        var i: u32 = 0;
        while (i < n) : (i += 1) {
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            _ = try util.checkedSlice(data, pos, kl.value);
            pos += kl.value;
            const vl = try util.decodeUvarint(data[pos..]);
            pos += vl.len;
            _ = try util.checkedSlice(data, pos, vl.value);
            pos += vl.value;
        }
        if (pos != data.len) return error.Corruption;
        // Delete all current user keys first, then install the image,
        // atomically with the applied index.
        const gpa = self.allocator;
        const cur = try self.store.scan(gpa, "");
        defer kv_mod.freeKVs(gpa, cur);
        var writes: std.ArrayList(kv_mod.Write) = .empty;
        defer writes.deinit(gpa);
        for (cur) |*kv| {
            if (!std.mem.startsWith(u8, kv.key, persist.prefix)) {
                try writes.append(gpa, .{ .key = kv.key, .value = null });
            }
        }
        pos = 12;
        i = 0;
        while (i < n) : (i += 1) {
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            const k = try util.checkedSlice(data, pos, kl.value);
            pos += k.len;
            const vl = try util.decodeUvarint(data[pos..]);
            pos += vl.len;
            const v = try util.checkedSlice(data, pos, vl.value);
            pos += v.len;
            try writes.append(gpa, .{ .key = k, .value = v });
        }
        const ak = try appliedKey(gpa);
        defer gpa.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, applied, .little);
        try writes.append(gpa, .{ .key = ak, .value = &ab });
        try self.store.apply(writes.items);
        self.applied_index = applied;
    }
};

test "store apply/read roundtrip" {
    // Memory fake: state-machine logic needs no disk (adapter parity is
    // covered in kv.zig; cluster tests cover the integrated stack).
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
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
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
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

test "store rejects reserved prefix writes" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const kvstore = mem.store();
    var store = try FurnaceStateMachine.open(gpa, kvstore);
    defer store.close();
    var sm = store.stateMachine();
    const evil = try encodeSet(gpa, "\x00__raft__/hs", "evil");
    defer gpa.free(evil);
    try std.testing.expectError(error.Corruption, sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = evil }));
    try std.testing.expectEqual(@as(Index, 0), sm.getAppliedIndex(sm.ctx));
    // Hard state untouched.
    try std.testing.expectEqualDeep(persist.HardState{}, try persist.loadHardState(kvstore, gpa));
    // Reserved keys are invisible to client reads.
    const q = try encodeGet(gpa, "\x00__raft__/hs");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0);
}

test "store rejects corrupt snapshot images without mutating data" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
    defer store.close();
    var sm = store.stateMachine();
    const op1 = try encodeSet(gpa, "a", "1");
    defer gpa.free(op1);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op1 }));
    // Truncated image (header claims 1 record, body empty) fails...
    var bad: std.ArrayList(u8) = .empty;
    defer bad.deinit(gpa);
    var hb: [12]u8 = undefined;
    std.mem.writeInt(u64, hb[0..8], 1, .little);
    std.mem.writeInt(u32, hb[8..12], 1, .little);
    try bad.appendSlice(gpa, &hb);
    try std.testing.expectError(error.Truncated, sm.installSnapshot(sm.ctx, bad.items));
    // ...trailing garbage fails too...
    const snap = try sm.takeSnapshot(sm.ctx, gpa);
    defer gpa.free(snap);
    var evil: std.ArrayList(u8) = .empty;
    defer evil.deinit(gpa);
    try evil.appendSlice(gpa, snap);
    try evil.append(gpa, 0xFF);
    try std.testing.expectError(error.Corruption, sm.installSnapshot(sm.ctx, evil.items));
    // ...and the good data is still there in both cases.
    const q = try encodeGet(gpa, "a");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqual(@as(Index, 1), sm.getAppliedIndex(sm.ctx));
}
