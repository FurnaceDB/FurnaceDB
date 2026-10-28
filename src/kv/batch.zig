//! WriteBatch: atomic group of mutations, Pebble Batch analogue.
//! 比喻：Batch 是一个快递包裹——要么整包送达,要么整包没到。
//!
//! # 为什么批次就是一条 WAL 记录
//!
//! 把整个批次序列化成一段字节,有两个直接好处:
//!   1. WAL 只需要一次 AddRecord,崩溃恢复时“要么全有、要么全无”;
//!   2. 序号区间连续,快照看不到“半个批次”。
//!
//! # 批次物理布局 (整条 rep, 作为 WAL 载荷; Batch 本身无 CRC,
//! # CRC 由 WAL 层包住整条记录)
//!
//!    +------------------+------------------+---------------------------+
//!    | count            | seq              | ops...                    |
//!    | u32 LE           | u64 LE           | 变长                      |
//!    +------------------+------------------+---------------------------+
//!    0                  4                  12                        len
//!
//! 注意:本端口的编码顺序是 count(4B) → seq(8B) → ops,与 goleveldb 的
//! "seq(8B)+count(4B)" 字节序不同,但语义等价 (都是头部固定 12 字节,
//! O(1) 读写 count/sequence)。解码时先读 count 再读 seq,不可混用。
//!
//! 单条 op 布局:
//!
//!    +------+----------+-----+-----------+-------+-----------+
//!    | kind | key len  | key | value len | value | (extra)   |
//!    | 1B   | uvarint  | ... | uvarint   | ...   | uvarint   |
//!    +------+----------+-----+-----------+-------+-----------+
//!    0      1          1+k   ...       ...     end
//!
//! kind 取值 (keys.Kind): set=1, merge=2, del=4, singledel=5,
//! deletesized=7。tombstone 不写 value,但 deletesized 额外写一个
//! uvarint (被删值的大小提示, 供 GC 核算)。
//!
//! # 扩展段 (forward-compatible)
//!
//! ops 之后追加三段,旧解码器可停在 ops 边界而忽略尾部:
//!   - log_data: count + (len+bytes)...
//!   - range_dels: count + (start len+bytes, end len+bytes)...
//!   - range_keys: count + (kind 1B + start + end + suffix [+value])...
//!
//! # 为什么头部固定 12 字节
//!
//! Count/Sequence 都是 O(1) 读写; 记录本身用 varint 长度,便于追加
//! 与顺序回放。头部先分配好,后续 Put/Delete 直接 append,避免每次
//! 修改都检查“头部是否存在”。
//!
//! # 为什么恢复可以放心截到批边
//!
//! WAL 的记录边界就是批次边界,Reader 丢弃半条物理记录,因此恢复要么
//! 整批、要么整批没有;这里的 count 校验再兜底“记录区被截断但头部
//! count 没变”的静默损坏——单看循环会“正常结束”,实际少回放了
//! 记录, found != Count 把它变成显式错误。

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const iterator_mod = @import("iterator.zig");

/// One point mutation inside a `Batch`.
pub const Op = struct {
    kind: keys.Kind,
    key: []u8,
    value: []u8, // empty for DEL
    extra: u64 = 0, // deletesized: deleted value size hint (advisory)

    /// True when this op is a tombstone (del/singledel/deletesized); drives skip-value encoding in `encode`/`encodedLen`.
    pub fn isTombstone(self: *const Op) bool {
        return self.kind == .del or self.kind == .singledel or self.kind == .deletesized;
    }

    /// Release owned key/value buffers of one Op. Obligation: call once per Op before freeing Batch storage; not idempotent.
    pub fn deinit(self: *Op, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
    }
};

/// Range tombstone [start, end) inside a `Batch`.
pub const RangeDelOp = struct {
    start: []u8,
    end: []u8,
    /// Release owned start/end buffers of a range tombstone.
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
    /// Release owned buffers of a range-key update.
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
    indexed: bool = false,

    /// Create an empty, unindexed batch (commit-only path). Why: avoids iterator/index overhead; use `initIndexed` only when pre-commit reads are needed.
    pub fn init(allocator: std.mem.Allocator) Batch {
        return .{ .allocator = allocator, .ops = .empty, .log_data = .empty, .range_dels = .empty, .range_keys = .empty, .seq = 0 };
    }

    /// Create an indexed batch readable via `iter`/`getInBatch` before commit. Trade-off: builds an index; returns `error.NotIndexed` otherwise.
    pub fn initIndexed(allocator: std.mem.Allocator) Batch {
        var b = init(allocator);
        b.indexed = true;
        return b;
    }

    /// Release all owned ops/log/range data and invalidate `self`. Obligation: exactly once per Batch; `self` becomes undefined afterwards.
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

    /// Number of point ops only (excludes range dels/keys and log data). Contract: `len()` = `pointLen()` + range dels + range keys.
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

    /// Stage a SingleDelete tombstone (Pebble SingleDelete): only correct if no merge operands for the key intervene; compaction relies on this contract.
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
            if (!o.isTombstone()) {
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
            if (!o.isTombstone()) n += util.varintLen(o.value.len) + o.value.len;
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
    /// Two phases: borrowed views are fully validated first (no allocation,
    /// so any throw is clean), then everything is duped in one fallible pass
    /// owned by `b`'s errdefer. Unknown point kinds, out-of-range lengths and
    /// absurd counts yield `error.Corruption`, never a panic or leak.
    pub fn decode(allocator: std.mem.Allocator, data: []const u8) !Batch {
        const TmpOp = struct { kind: keys.Kind, key: []const u8, value: []const u8, extra: u64 };
        const TmpRange = struct { start: []const u8, end: []const u8 };
        const TmpRangeKey = struct { kind: u8, start: []const u8, end: []const u8, suffix: []const u8, value: []const u8 };
        var b = Batch.init(allocator);
        errdefer b.deinit();
        if (data.len < 12) return error.Corruption;
        const n = std.mem.readInt(u32, data[0..4], .little);
        b.seq = std.mem.readInt(u64, data[4..12], .little);
        var pos: usize = 12;
        var tmp_ops: std.ArrayList(TmpOp) = .empty;
        defer tmp_ops.deinit(allocator);
        var tmp_logs: std.ArrayList([]const u8) = .empty;
        defer tmp_logs.deinit(allocator);
        var tmp_dels: std.ArrayList(TmpRange) = .empty;
        defer tmp_dels.deinit(allocator);
        var tmp_rks: std.ArrayList(TmpRangeKey) = .empty;
        defer tmp_rks.deinit(allocator);
        for (0..n) |_| {
            if (pos + 1 > data.len) return error.Corruption;
            const kind: keys.Kind = keys.Kind.fromInt(data[pos]) orelse return error.Corruption;
            switch (kind) {
                .set, .merge, .del, .singledel, .deletesized => {},
                .rangedel, _ => return error.Corruption,
            }
            pos += 1;
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            const ks = try util.checkedSlice(data, pos, kl.value);
            pos += ks.len;
            var vs: []const u8 = &.{};
            var extra: u64 = 0;
            const tombstone = kind == .del or kind == .singledel or kind == .deletesized;
            if (!tombstone) {
                const vl = try util.decodeUvarint(data[pos..]);
                pos += vl.len;
                vs = try util.checkedSlice(data, pos, vl.value);
                pos += vs.len;
            } else if (kind == .deletesized) {
                const xl = try util.decodeUvarint(data[pos..]);
                pos += xl.len;
                extra = xl.value;
            }
            try tmp_ops.append(allocator, .{ .kind = kind, .key = ks, .value = vs, .extra = extra });
        }
        // Extended sections (tolerate old encodings with no trailing data).
        // Counts are bounded by the remaining bytes: every entry consumes at
        // least one, so larger counts are corrupt rather than huge loops.
        if (pos < data.len) {
            const nl = try util.decodeUvarint(data[pos..]);
            pos += nl.len;
            const nlogs: usize = std.math.cast(usize, nl.value) orelse return error.Corruption;
            if (nlogs > data.len - pos) return error.Corruption;
            for (0..nlogs) |_| {
                const dl = try util.decodeUvarint(data[pos..]);
                pos += dl.len;
                const ds = try util.checkedSlice(data, pos, dl.value);
                pos += ds.len;
                try tmp_logs.append(allocator, ds);
            }
        }
        if (pos < data.len) {
            const nr = try util.decodeUvarint(data[pos..]);
            pos += nr.len;
            const nrds: usize = std.math.cast(usize, nr.value) orelse return error.Corruption;
            if (nrds > data.len - pos) return error.Corruption;
            for (0..nrds) |_| {
                const sl = try util.decodeUvarint(data[pos..]);
                pos += sl.len;
                const ss = try util.checkedSlice(data, pos, sl.value);
                pos += ss.len;
                const el = try util.decodeUvarint(data[pos..]);
                pos += el.len;
                const es = try util.checkedSlice(data, pos, el.value);
                pos += es.len;
                try tmp_dels.append(allocator, .{ .start = ss, .end = es });
            }
        }
        if (pos < data.len) {
            const nk = try util.decodeUvarint(data[pos..]);
            pos += nk.len;
            const nrks: usize = std.math.cast(usize, nk.value) orelse return error.Corruption;
            if (nrks > data.len - pos) return error.Corruption;
            for (0..nrks) |_| {
                if (pos + 1 > data.len) return error.Corruption;
                const rk_kind = data[pos];
                if (rk_kind != 1 and rk_kind != 2 and rk_kind != 3) return error.Corruption;
                pos += 1;
                const sl = try util.decodeUvarint(data[pos..]);
                pos += sl.len;
                const ss = try util.checkedSlice(data, pos, sl.value);
                pos += ss.len;
                const el = try util.decodeUvarint(data[pos..]);
                pos += el.len;
                const es = try util.checkedSlice(data, pos, el.value);
                pos += es.len;
                const xl = try util.decodeUvarint(data[pos..]);
                pos += xl.len;
                const xs = try util.checkedSlice(data, pos, xl.value);
                pos += xs.len;
                var vs: []const u8 = &.{};
                if (rk_kind == 1) {
                    const vl = try util.decodeUvarint(data[pos..]);
                    pos += vl.len;
                    vs = try util.checkedSlice(data, pos, vl.value);
                    pos += vs.len;
                }
                try tmp_rks.append(allocator, .{ .kind = rk_kind, .start = ss, .end = es, .suffix = xs, .value = vs });
            }
        }
        // Materialize: duplicate borrowed views into owned batch state.
        // b.deinit (errdefer) owns everything appended so far; each pending
        // duplicate is freed explicitly if a later step in its group throws.
        for (tmp_ops.items) |t| {
            const kd = try allocator.dupe(u8, t.key);
            const vd = allocator.dupe(u8, t.value) catch |err| {
                allocator.free(kd);
                return err;
            };
            b.ops.append(allocator, .{ .kind = t.kind, .key = kd, .value = vd, .extra = t.extra }) catch |err| {
                allocator.free(kd);
                allocator.free(vd);
                return err;
            };
        }
        for (tmp_logs.items) |d| {
            const dd = try allocator.dupe(u8, d);
            b.log_data.append(allocator, dd) catch |err| {
                allocator.free(dd);
                return err;
            };
        }
        for (tmp_dels.items) |t| {
            const sd = try allocator.dupe(u8, t.start);
            const ed = allocator.dupe(u8, t.end) catch |err| {
                allocator.free(sd);
                return err;
            };
            b.range_dels.append(allocator, .{ .start = sd, .end = ed }) catch |err| {
                allocator.free(sd);
                allocator.free(ed);
                return err;
            };
        }
        for (tmp_rks.items) |t| {
            const sd = try allocator.dupe(u8, t.start);
            const ed = allocator.dupe(u8, t.end) catch |err| {
                allocator.free(sd);
                return err;
            };
            const xd = allocator.dupe(u8, t.suffix) catch |err| {
                allocator.free(sd);
                allocator.free(ed);
                return err;
            };
            const vd = allocator.dupe(u8, t.value) catch |err| {
                allocator.free(sd);
                allocator.free(ed);
                allocator.free(xd);
                return err;
            };
            b.range_keys.append(allocator, .{ .kind = t.kind, .start = sd, .end = ed, .suffix = xd, .value = vd }) catch |err| {
                allocator.free(sd);
                allocator.free(ed);
                allocator.free(xd);
                allocator.free(vd);
                return err;
            };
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

test "batch decode rejects corrupt inputs" {
    const gpa = std.testing.allocator;
    // Unknown point kind.
    {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, 1, .little);
        try buf.appendSlice(gpa, &b4);
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, 0, .little);
        try buf.appendSlice(gpa, &b8);
        try buf.append(gpa, 99); // unknown kind
        try std.testing.expectError(error.Corruption, Batch.decode(gpa, buf.items));
    }
    // Huge key length in a tiny buffer (wrap hazard).
    {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, 1, .little);
        try buf.appendSlice(gpa, &b4);
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, 0, .little);
        try buf.appendSlice(gpa, &b8);
        try buf.append(gpa, 1); // set
        try util.encodeUvarint(&buf, gpa, std.math.maxInt(u64));
        try std.testing.expectError(error.Corruption, Batch.decode(gpa, buf.items));
    }
    // Absurd extended-section count in a tiny buffer.
    {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, 0, .little);
        try buf.appendSlice(gpa, &b4);
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, 0, .little);
        try buf.appendSlice(gpa, &b8);
        try util.encodeUvarint(&buf, gpa, std.math.maxInt(u64) - 1);
        try std.testing.expectError(error.Corruption, Batch.decode(gpa, buf.items));
    }
    // Bad range-key kind.
    {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, 0, .little);
        try buf.appendSlice(gpa, &b4);
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, 0, .little);
        try buf.appendSlice(gpa, &b8);
        try util.encodeUvarint(&buf, gpa, 0); // no log data
        try util.encodeUvarint(&buf, gpa, 0); // no range dels
        try util.encodeUvarint(&buf, gpa, 1); // one range key
        try buf.append(gpa, 7); // invalid kind
        try std.testing.expectError(error.Corruption, Batch.decode(gpa, buf.items));
    }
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
