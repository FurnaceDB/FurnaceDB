//! WriteBatch: atomic group of mutations, Pebble Batch analogue.
//! Encoding (for WAL): count u32 LE ++ ops...
//! op: kind u8 ++ key_len uvarint ++ key ++ (val_len uvarint ++ val if SET/MERGE).

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const memtable = @import("memtable.zig");
const iterator_mod = @import("iterator.zig");

/// One point mutation inside a `Batch`.
pub const Op = struct {
    kind: keys.Kind,
    key: []u8,
    value: []u8, // empty for DEL
    extra: u64 = 0, // deletesized: deleted value size hint (advisory)

    pub fn isTombstone(self: *const Op) bool {
        return self.kind == .del or self.kind == .singledel or self.kind == .deletesized;
    }

    pub fn deinit(self: *Op, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
    }
};

/// Range tombstone [start, end) inside a `Batch`.
pub const RangeDelOp = struct {
    start: []u8,
    end: []u8,
    pub fn deinit(self: *RangeDelOp, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
    }
};

/// Range-key update inside a `Batch`.
pub const RangeKeyOp = struct {
    kind: u8, // 1=set,2=unset,3=del
    start: []u8,
    end: []u8,
    suffix: []u8,
    value: []u8,
    pub fn deinit(self: *RangeKeyOp, gpa: std.mem.Allocator) void {
        gpa.free(self.start);
        gpa.free(self.end);
        gpa.free(self.suffix);
        gpa.free(self.value);
    }
};

/// Atomic group of mutations; commit with `DB.apply`. Use `initIndexed`
/// when the batch itself must be readable/iterable before commit.
pub const Batch = struct {
    allocator: std.mem.Allocator,
    ops: std.ArrayList(Op),
    log_data: std.ArrayList([]u8),
    range_dels: std.ArrayList(RangeDelOp),
    range_keys: std.ArrayList(RangeKeyOp),
    seq: keys.SequenceNum, // assigned at commit; 0 = unassigned
    count_cached: usize,
    indexed: bool = false,

    pub fn init(allocator: std.mem.Allocator) Batch {
        return .{ .allocator = allocator, .ops = .empty, .log_data = .empty, .range_dels = .empty, .range_keys = .empty, .seq = 0, .count_cached = 0 };
    }

    pub fn initIndexed(allocator: std.mem.Allocator) Batch {
        var b = init(allocator);
        b.indexed = true;
        return b;
    }

    pub fn deinit(self: *Batch) void {
        for (self.ops.items) |*o| o.deinit(self.allocator);
        self.ops.deinit(self.allocator);
        for (self.log_data.items) |d| self.allocator.free(d);
        self.log_data.deinit(self.allocator);
        for (self.range_dels.items) |*r| r.deinit(self.allocator);
        self.range_dels.deinit(self.allocator);
        for (self.range_keys.items) |*r| r.deinit(self.allocator);
        self.range_keys.deinit(self.allocator);
        self.* = undefined;
    }

    /// Drop all ops, keeping capacity for reuse.
    pub fn reset(self: *Batch) void {
        for (self.ops.items) |*o| o.deinit(self.allocator);
        self.ops.clearRetainingCapacity();
        for (self.log_data.items) |d| self.allocator.free(d);
        self.log_data.clearRetainingCapacity();
        for (self.range_dels.items) |*r| r.deinit(self.allocator);
        self.range_dels.clearRetainingCapacity();
        for (self.range_keys.items) |*r| r.deinit(self.allocator);
        self.range_keys.clearRetainingCapacity();
        self.seq = 0;
    }

    /// Total mutation count (points + range dels + range keys).
    pub fn len(self: *const Batch) usize {
        return self.ops.items.len + self.range_dels.items.len + self.range_keys.items.len;
    }

    /// True when there is nothing to commit (including log data).
    pub fn isEmpty(self: *const Batch) bool {
        return self.ops.items.len == 0 and self.range_dels.items.len == 0 and self.range_keys.items.len == 0 and self.log_data.items.len == 0;
    }

    pub fn pointLen(self: *const Batch) usize {
        return self.ops.items.len;
    }

    /// Stage a SET.
    pub fn set(self: *Batch, key: []const u8, value: []const u8) !void {
        try self.ops.append(self.allocator, .{
            .kind = .set,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.dupe(u8, value),
        });
    }

    /// Stage a DEL tombstone.
    pub fn delete(self: *Batch, key: []const u8) !void {
        try self.ops.append(self.allocator, .{
            .kind = .del,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.alloc(u8, 0),
        });
    }

    pub fn singleDelete(self: *Batch, key: []const u8) !void {
        try self.ops.append(self.allocator, .{
            .kind = .singledel,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.alloc(u8, 0),
        });
    }

    /// Sized tombstone (Pebble DeleteSized): behaves as DEL for reads while
    /// recording the deleted value's size for GC accounting.
    pub fn deleteSized(self: *Batch, key: []const u8, value_size: u64) !void {
        try self.ops.append(self.allocator, .{
            .kind = .deletesized,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.alloc(u8, 0),
            .extra = value_size,
        });
    }

    /// Stage a MERGE operand.
    pub fn merge(self: *Batch, key: []const u8, value: []const u8) !void {
        try self.ops.append(self.allocator, .{
            .kind = .merge,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.dupe(u8, value),
        });
    }

    /// WAL-only payload (not applied to memtable/SST). Mirrors Pebble LogData.
    pub fn logData(self: *Batch, data: []const u8) !void {
        try self.log_data.append(self.allocator, try self.allocator.dupe(u8, data));
    }

    /// True range tombstone (stored as keyspan, not eager point DELs).
    pub fn deleteRange(self: *Batch, start: []const u8, end: []const u8) !void {
        try self.range_dels.append(self.allocator, .{
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
        });
    }

    /// Stage a range-key SET.
    pub fn rangeKeySet(self: *Batch, start: []const u8, end: []const u8, suffix: []const u8, value: []const u8) !void {
        try self.range_keys.append(self.allocator, .{
            .kind = 1,
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.dupe(u8, suffix),
            .value = try self.allocator.dupe(u8, value),
        });
    }

    /// Stage a range-key UNSET.
    pub fn rangeKeyUnset(self: *Batch, start: []const u8, end: []const u8, suffix: []const u8) !void {
        try self.range_keys.append(self.allocator, .{
            .kind = 2,
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.dupe(u8, suffix),
            .value = try self.allocator.alloc(u8, 0),
        });
    }

    /// Stage a range-key DELETE.
    pub fn rangeKeyDelete(self: *Batch, start: []const u8, end: []const u8) !void {
        try self.range_keys.append(self.allocator, .{
            .kind = 3,
            .start = try self.allocator.dupe(u8, start),
            .end = try self.allocator.dupe(u8, end),
            .suffix = try self.allocator.alloc(u8, 0),
            .value = try self.allocator.alloc(u8, 0),
        });
    }

    /// Iterate the batch's own point ops with commit-order semantics: later
    /// ops shadow earlier ones, merges assemble, tombstones hide. Only
    /// indexed batches qualify (Pebble: ErrNotIndexed otherwise). Range
    /// dels/keys and log data are not point-iterable and are skipped. All
    /// ops are visible regardless of `opts.snapshot` (uncommitted data).
    pub fn iter(self: *const Batch, opts: iterator_mod.IterOptions) !iterator_mod.DBIterator {
        if (!self.indexed) return error.NotIndexed;
        var encs: std.ArrayList([]u8) = .empty;
        defer {
            for (encs.items) |e| self.allocator.free(e);
            encs.deinit(self.allocator);
        }
        var borrowed: std.ArrayList(iterator_mod.BorrowedEntry) = .empty;
        defer borrowed.deinit(self.allocator);
        for (self.ops.items, 0..) |*o, idx| {
            const seq: keys.SequenceNum = @intCast(idx + 1);
            var eb: std.ArrayList(u8) = .empty;
            defer eb.deinit(self.allocator);
            try eb.appendSlice(self.allocator, o.key);
            var tr: [8]u8 = undefined;
            keys.encodeTrailer(&tr, seq, o.kind);
            try eb.appendSlice(self.allocator, &tr);
            const enc = try eb.toOwnedSlice(self.allocator);
            try encs.append(self.allocator, enc);
            try borrowed.append(self.allocator, .{ .enc_key = enc, .value = o.value });
        }
        var o = opts;
        o.snapshot = keys.kMaxSequenceNum;
        return iterator_mod.DBIterator.init(self.allocator, borrowed.items, o);
    }

    /// Indexed-batch read: newest op for key within this batch (or null).
    /// Returns borrowed kind/value (do not free).
    pub fn getInBatch(self: *const Batch, key: []const u8) ?struct { kind: keys.Kind, value: []const u8 } {
        var i = self.ops.items.len;
        while (i > 0) {
            i -= 1;
            const o = self.ops.items[i];
            if (std.mem.eql(u8, o.key, key)) return .{ .kind = o.kind, .value = o.value };
        }
        return null;
    }

    /// Apply to memtable with seq base (assigns seq+i to op i). Returns next seq.
    pub fn applyToMemtable(self: *const Batch, m: *memtable.MemTable, base_seq: keys.SequenceNum) !keys.SequenceNum {
        var s = base_seq;
        for (self.ops.items) |*o| {
            try m.put(s, o.kind, o.key, o.value);
            s += 1;
        }
        return s;
    }

    /// Append the WAL encoding (points plus extended sections).
    pub fn encode(self: *const Batch, list: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, @intCast(self.ops.items.len), .little);
        try list.appendSlice(gpa, &b4);
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, self.seq, .little);
        try list.appendSlice(gpa, &b8);
        for (self.ops.items) |*o| {
            try list.append(gpa, @intFromEnum(o.kind));
            try util.encodeUvarint(list, gpa, o.key.len);
            try list.appendSlice(gpa, o.key);
            if (o.kind == .set or o.kind == .merge) {
                try util.encodeUvarint(list, gpa, o.value.len);
                try list.appendSlice(gpa, o.value);
            } else if (o.kind == .deletesized) {
                try util.encodeUvarint(list, gpa, o.extra);
            }
        }
        // Extended sections (forward-compatible: old decoders ignore trailing).
        // log_data: count + per-blob len+bytes
        try util.encodeUvarint(list, gpa, self.log_data.items.len);
        for (self.log_data.items) |d| {
            try util.encodeUvarint(list, gpa, d.len);
            try list.appendSlice(gpa, d);
        }
        // range_dels: count + start/end
        try util.encodeUvarint(list, gpa, self.range_dels.items.len);
        for (self.range_dels.items) |*r| {
            try util.encodeUvarint(list, gpa, r.start.len);
            try list.appendSlice(gpa, r.start);
            try util.encodeUvarint(list, gpa, r.end.len);
            try list.appendSlice(gpa, r.end);
        }
        // range_keys: count + kind/start/end/suffix[/value]
        try util.encodeUvarint(list, gpa, self.range_keys.items.len);
        for (self.range_keys.items) |*r| {
            try list.append(gpa, r.kind);
            try util.encodeUvarint(list, gpa, r.start.len);
            try list.appendSlice(gpa, r.start);
            try util.encodeUvarint(list, gpa, r.end.len);
            try list.appendSlice(gpa, r.end);
            try util.encodeUvarint(list, gpa, r.suffix.len);
            try list.appendSlice(gpa, r.suffix);
            if (r.kind == 1) {
                try util.encodeUvarint(list, gpa, r.value.len);
                try list.appendSlice(gpa, r.value);
            }
        }
    }

    /// Exact byte length of `encode` output.
    pub fn encodedLen(self: *const Batch) usize {
        var n: usize = 4 + 8;
        for (self.ops.items) |*o| {
            n += 1 + util.varintLen(o.key.len) + o.key.len;
            if (o.kind == .set or o.kind == .merge) n += util.varintLen(o.value.len) + o.value.len;
            if (o.kind == .deletesized) n += util.varintLen(o.extra);
        }
        n += util.varintLen(self.log_data.items.len);
        for (self.log_data.items) |d| n += util.varintLen(d.len) + d.len;
        n += util.varintLen(self.range_dels.items.len);
        for (self.range_dels.items) |*r| n += util.varintLen(r.start.len) + r.start.len + util.varintLen(r.end.len) + r.end.len;
        n += util.varintLen(self.range_keys.items.len);
        for (self.range_keys.items) |*r| {
            n += 1 + util.varintLen(r.start.len) + r.start.len + util.varintLen(r.end.len) + r.end.len + util.varintLen(r.suffix.len) + r.suffix.len;
            if (r.kind == 1) n += util.varintLen(r.value.len) + r.value.len;
        }
        return n;
    }

    /// Decode a batch produced by `encode` (tolerates older prefixes).
    pub fn decode(allocator: std.mem.Allocator, data: []const u8) !Batch {
        var b = Batch.init(allocator);
        errdefer b.deinit();
        if (data.len < 12) return error.Corruption;
        const n = std.mem.readInt(u32, data[0..4], .little);
        b.seq = std.mem.readInt(u64, data[4..12], .little);
        var pos: usize = 12;
        for (0..n) |_| {
            if (pos + 1 > data.len) return error.Corruption;
            const kind: keys.Kind = keys.Kind.fromInt(data[pos]) orelse return error.Corruption;
            pos += 1;
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            if (pos + kl.value > data.len) return error.Corruption;
            const kd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(kl.value))]);
            pos += @as(usize, @intCast(kl.value));
            var vd: []u8 = try allocator.alloc(u8, 0);
            var extra: u64 = 0;
            if (kind == .set or kind == .merge) {
                const vl = try util.decodeUvarint(data[pos..]);
                pos += vl.len;
                if (pos + vl.value > data.len) {
                    allocator.free(kd);
                    allocator.free(vd);
                    return error.Corruption;
                }
                allocator.free(vd);
                vd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(vl.value))]);
                pos += @as(usize, @intCast(vl.value));
            } else if (kind == .deletesized) {
                const xl = try util.decodeUvarint(data[pos..]);
                pos += xl.len;
                extra = xl.value;
            }
            try b.ops.append(allocator, .{ .kind = kind, .key = kd, .value = vd, .extra = extra });
        }
        // Extended sections (tolerate old encodings with no trailing data).
        if (pos < data.len) {
            const nl = try util.decodeUvarint(data[pos..]);
            pos += nl.len;
            for (0..@as(usize, @intCast(nl.value))) |_| {
                const dl = try util.decodeUvarint(data[pos..]);
                pos += dl.len;
                if (pos + dl.value > data.len) return error.Corruption;
                const dd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(dl.value))]);
                pos += @as(usize, @intCast(dl.value));
                try b.log_data.append(allocator, dd);
            }
        }
        if (pos < data.len) {
            const nr = try util.decodeUvarint(data[pos..]);
            pos += nr.len;
            for (0..@as(usize, @intCast(nr.value))) |_| {
                const sl = try util.decodeUvarint(data[pos..]);
                pos += sl.len;
                if (pos + sl.value > data.len) return error.Corruption;
                const sd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(sl.value))]);
                pos += @as(usize, @intCast(sl.value));
                const el = try util.decodeUvarint(data[pos..]);
                pos += el.len;
                if (pos + el.value > data.len) {
                    allocator.free(sd);
                    return error.Corruption;
                }
                const ed = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(el.value))]);
                pos += @as(usize, @intCast(el.value));
                try b.range_dels.append(allocator, .{ .start = sd, .end = ed });
            }
        }
        if (pos < data.len) {
            const nk = try util.decodeUvarint(data[pos..]);
            pos += nk.len;
            for (0..@as(usize, @intCast(nk.value))) |_| {
                if (pos + 1 > data.len) return error.Corruption;
                const rk_kind = data[pos];
                pos += 1;
                const sl = try util.decodeUvarint(data[pos..]);
                pos += sl.len;
                if (pos + sl.value > data.len) return error.Corruption;
                const sd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(sl.value))]);
                pos += @as(usize, @intCast(sl.value));
                const el = try util.decodeUvarint(data[pos..]);
                pos += el.len;
                if (pos + el.value > data.len) {
                    allocator.free(sd);
                    return error.Corruption;
                }
                const ed = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(el.value))]);
                pos += @as(usize, @intCast(el.value));
                const xl = try util.decodeUvarint(data[pos..]);
                pos += xl.len;
                if (pos + xl.value > data.len) {
                    allocator.free(sd);
                    allocator.free(ed);
                    return error.Corruption;
                }
                const xd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(xl.value))]);
                pos += @as(usize, @intCast(xl.value));
                var vd: []u8 = try allocator.alloc(u8, 0);
                if (rk_kind == 1) {
                    const vl = try util.decodeUvarint(data[pos..]);
                    pos += vl.len;
                    if (pos + vl.value > data.len) {
                        allocator.free(sd);
                        allocator.free(ed);
                        allocator.free(xd);
                        allocator.free(vd);
                        return error.Corruption;
                    }
                    allocator.free(vd);
                    vd = try allocator.dupe(u8, data[pos .. pos + @as(usize, @intCast(vl.value))]);
                    pos += @as(usize, @intCast(vl.value));
                }
                try b.range_keys.append(allocator, .{ .kind = rk_kind, .start = sd, .end = ed, .suffix = xd, .value = vd });
            }
        }
        return b;
    }
};

test "batch encode/decode roundtrip" {
    const gpa = std.testing.allocator;
    var b = Batch.init(gpa);
    defer b.deinit();
    try b.set("k1", "v1");
    try b.delete("k2");
    try b.merge("k3", "m");
    b.seq = 100;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try b.encode(&buf, gpa);
    var b2 = try Batch.decode(gpa, buf.items);
    defer b2.deinit();
    try std.testing.expectEqual(@as(usize, 3), b2.len());
    try std.testing.expectEqual(@as(keys.SequenceNum, 100), b2.seq);
    try std.testing.expectEqual(keys.Kind.set, b2.ops.items[0].kind);
    try std.testing.expectEqualStrings("k1", b2.ops.items[0].key);
    try std.testing.expectEqualStrings("v1", b2.ops.items[0].value);
    try std.testing.expectEqual(keys.Kind.del, b2.ops.items[1].kind);
}

test "batch apply to memtable" {
    const gpa = std.testing.allocator;
    var b = Batch.init(gpa);
    defer b.deinit();
    try b.set("a", "1");
    try b.set("b", "2");
    try b.delete("a");
    var m = try memtable.MemTable.init(gpa, 1);
    defer m.deinit();
    _ = try b.applyToMemtable(&m, 10);
    try std.testing.expect(m.isShadowed("a", 99));
    const bv = try m.get("b", 99, gpa);
    defer if (bv) |v| gpa.free(v);
    try std.testing.expectEqualStrings("2", bv.?);
}

test "batch extended encode/decode roundtrip" {
    const gpa = std.testing.allocator;
    var b = Batch.init(gpa);
    defer b.deinit();
    try b.set("k", "v");
    try b.logData("log-blob");
    try b.deleteRange("a", "m");
    try b.rangeKeySet("a", "z", "@1", "rv");
    try b.rangeKeyUnset("a", "z", "@2");
    try b.rangeKeyDelete("x", "y");
    b.seq = 7;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try b.encode(&buf, gpa);
    var b2 = try Batch.decode(gpa, buf.items);
    defer b2.deinit();
    try std.testing.expectEqual(@as(usize, 1), b2.ops.items.len);
    try std.testing.expectEqual(@as(usize, 1), b2.log_data.items.len);
    try std.testing.expectEqualStrings("log-blob", b2.log_data.items[0]);
    try std.testing.expectEqual(@as(usize, 1), b2.range_dels.items.len);
    try std.testing.expectEqualStrings("a", b2.range_dels.items[0].start);
    try std.testing.expectEqual(@as(usize, 3), b2.range_keys.items.len);
    try std.testing.expectEqual(@as(u8, 1), b2.range_keys.items[0].kind);
    try std.testing.expectEqualStrings("rv", b2.range_keys.items[0].value);
}

test "batch deletesized roundtrip" {
    const gpa = std.testing.allocator;
    var b = Batch.init(gpa);
    defer b.deinit();
    try b.deleteSized("k", 12345);
    try std.testing.expect(b.ops.items[0].isTombstone());
    var sb = Batch.init(gpa);
    defer sb.deinit();
    try sb.set("plain", "v");
    try std.testing.expect(!sb.ops.items[0].isTombstone());
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try b.encode(&buf, gpa);
    try std.testing.expectEqual(buf.items.len, b.encodedLen());
    var b2 = try Batch.decode(gpa, buf.items);
    defer b2.deinit();
    try std.testing.expectEqual(keys.Kind.deletesized, b2.ops.items[0].kind);
    try std.testing.expectEqual(@as(u64, 12345), b2.ops.items[0].extra);
    try std.testing.expectEqualStrings("k", b2.ops.items[0].key);
}

test "batch iter over own ops" {
    const gpa = std.testing.allocator;
    var b = Batch.initIndexed(gpa);
    defer b.deinit();
    try b.set("a", "1");
    try b.set("b", "2");
    try b.set("a", "3"); // shadows
    try b.delete("b"); // hides
    try b.merge("c", "m1");
    var it = try b.iter(.{});
    defer it.deinit();
    try std.testing.expect(it.first());
    try std.testing.expectEqualStrings("a", it.key());
    try std.testing.expectEqualStrings("3", it.value());
    it.next();
    try std.testing.expectEqualStrings("c", it.key());
    try std.testing.expectEqualStrings("m1", it.value());
    it.next();
    try std.testing.expect(!it.valid());

    var plain = Batch.init(gpa);
    defer plain.deinit();
    try plain.set("a", "1");
    try std.testing.expectError(error.NotIndexed, plain.iter(.{}));
}

test "batch indexed read" {
    const gpa = std.testing.allocator;
    var b = Batch.initIndexed(gpa);
    defer b.deinit();
    try b.set("k", "v1");
    try b.set("k", "v2");
    try std.testing.expectEqualStrings("v2", b.getInBatch("k").?.value);
    try b.delete("k");
    try std.testing.expectEqual(keys.Kind.del, b.getInBatch("k").?.kind);
}
