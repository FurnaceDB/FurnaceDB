//! Deterministic red-black tree backing the MemTable (skiplist alternative).
//! Same contract as SkipList: keys are encoded internal keys (user ++ trailer),
//! ordered by Pebble internal order (user asc, seq desc). Values are opaque bytes.
//! Classic CLRS insertion (null leaves count as black); deinit recurses down a
//! height-bounded tree (O(log n) depth, no risk of stack overflow in practice).

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");

fn orderEncoded(a: []const u8, b: []const u8) std.math.Order {
    return keys.InternalKey.compareEncoded(a, b);
}

pub const Color = enum { red, black };

/// One tree node holding an owned encoded key and value.
pub const Node = struct {
    key: []u8, // encoded internal key, owned
    value: []u8, // owned (may be empty for tombstones)
    color: Color,
    left: ?*Node,
    right: ?*Node,
    parent: ?*Node,
};

/// Deterministic red-black tree keyed by encoded internal keys.
pub const RBTree = struct {
    allocator: std.mem.Allocator,
    root: ?*Node,
    len: usize,
    approx_size: usize,

    /// Empty tree.
    pub fn init(allocator: std.mem.Allocator) !RBTree {
        return .{ .allocator = allocator, .root = null, .len = 0, .approx_size = 0 };
    }

    fn freeSubtree(self: *RBTree, n: ?*Node) void {
        const x = n orelse return;
        self.freeSubtree(x.left);
        self.freeSubtree(x.right);
        self.allocator.free(x.key);
        self.allocator.free(x.value);
        self.allocator.destroy(x);
    }

    /// Free every node/key/value and invalidate self.
    pub fn deinit(self: *RBTree) void {
        self.freeSubtree(self.root);
        self.root = null;
        self.len = 0;
        self.approx_size = 0;
        self.* = undefined;
    }

    fn isRed(n: ?*Node) bool {
        const x = n orelse return false;
        return x.color == .red;
    }

    fn rotateLeft(self: *RBTree, x: *Node) void {
        const y = x.right.?; // must exist when called from fixup
        x.right = y.left;
        if (y.left) |l| l.parent = x;
        y.parent = x.parent;
        if (x.parent) |p| {
            if (p.left == x) p.left = y else p.right = y;
        } else {
            self.root = y;
        }
        y.left = x;
        x.parent = y;
    }

    fn rotateRight(self: *RBTree, x: *Node) void {
        const y = x.left.?; // must exist when called from fixup
        x.left = y.right;
        if (y.right) |r| r.parent = x;
        y.parent = x.parent;
        if (x.parent) |p| {
            if (p.right == x) p.right = y else p.left = y;
        } else {
            self.root = y;
        }
        y.right = x;
        x.parent = y;
    }

    fn insertFixup(self: *RBTree, z0: *Node) void {
        var z = z0;
        while (z.parent) |p| {
            if (p.color == .black) break;
            const g = p.parent.?; // red parent (non-root) always has a grandparent
            if (p == g.left) {
                const u = g.right;
                if (isRed(u)) {
                    p.color = .black;
                    u.?.color = .black;
                    g.color = .red;
                    z = g;
                } else {
                    if (z == p.right) {
                        z = p;
                        self.rotateLeft(z);
                    }
                    // Re-read: rotations above may have changed roles; use z's
                    // current parent/grandparent for the final recolor+rotate.
                    const pp = z.parent.?;
                    const gg = pp.parent.?;
                    pp.color = .black;
                    gg.color = .red;
                    self.rotateRight(gg);
                }
            } else {
                const u = g.left;
                if (isRed(u)) {
                    p.color = .black;
                    u.?.color = .black;
                    g.color = .red;
                    z = g;
                } else {
                    if (z == p.left) {
                        z = p;
                        self.rotateRight(z);
                    }
                    const pp = z.parent.?;
                    const gg = pp.parent.?;
                    pp.color = .black;
                    gg.color = .red;
                    self.rotateLeft(gg);
                }
            }
        }
        self.root.?.color = .black;
    }

    /// Insert or replace one encoded entry (inputs are duped).
    pub fn put(self: *RBTree, enc_key: []const u8, value: []const u8) !void {
        var parent: ?*Node = null;
        var cur = self.root;
        while (cur) |n| {
            switch (orderEncoded(enc_key, n.key)) {
                .eq => {
                    // replace value
                    self.approx_size -= n.value.len;
                    const nv = try self.allocator.dupe(u8, value);
                    self.allocator.free(n.value);
                    n.value = nv;
                    self.approx_size += nv.len;
                    return;
                },
                .lt => {
                    parent = n;
                    cur = n.left;
                },
                .gt => {
                    parent = n;
                    cur = n.right;
                },
            }
        }
        const nk = try self.allocator.dupe(u8, enc_key);
        errdefer self.allocator.free(nk);
        const nv = try self.allocator.dupe(u8, value);
        errdefer self.allocator.free(nv);
        const z = try self.allocator.create(Node);
        z.* = .{ .key = nk, .value = nv, .color = .red, .left = null, .right = null, .parent = parent };
        if (parent) |p| {
            if (orderEncoded(enc_key, p.key) == .lt) p.left = z else p.right = z;
        } else {
            self.root = z;
        }
        self.insertFixup(z);
        self.len += 1;
        self.approx_size += nk.len + nv.len + @sizeOf(Node);
    }

    /// Least node at or above `sub` (null subtree => null).
    pub fn minimum(sub: ?*Node) ?*Node {
        var cur = sub orelse return null;
        while (cur.left) |l| cur = l;
        return cur;
    }

    /// In-order successor (null when `n` holds the maximum).
    pub fn successor(n: *Node) ?*Node {
        if (n.right) |r| return minimum(r);
        var cur = n;
        var p = cur.parent;
        while (p) |par| {
            if (par.left == cur) return par;
            cur = par;
            p = par.parent;
        }
        return null;
    }

    /// Lower bound: least node with key >= `enc_key`.
    pub fn findGreaterOrEqual(self: *RBTree, enc_key: []const u8) ?*Node {
        var cur = self.root;
        var cand: ?*Node = null;
        while (cur) |n| {
            if (orderEncoded(n.key, enc_key) != .lt) {
                cand = n;
                cur = n.left;
            } else {
                cur = n.right;
            }
        }
        return cand;
    }

    const UserSeek = struct {
        enc: []const u8,
        owned: ?[]u8,

        fn deinit(self: *UserSeek, allocator: std.mem.Allocator) void {
            if (self.owned) |b| allocator.free(b);
        }
    };

    /// Seek encoding for (user_key, maxSeq): sorts before all versions of user_key.
    fn userSeekKey(self: *RBTree, user_key: []const u8, stack_buf: []u8) !UserSeek {
        if (user_key.len + 8 <= stack_buf.len) {
            @memcpy(stack_buf[0..user_key.len], user_key);
            keys.encodeTrailer(stack_buf[user_key.len..][0..8], keys.kMaxSequenceNum, .set);
            return .{ .enc = stack_buf[0 .. user_key.len + 8], .owned = null };
        }
        const b = try self.allocator.alloc(u8, user_key.len + 8);
        @memcpy(b[0..user_key.len], user_key);
        keys.encodeTrailer(b[user_key.len..][0..8], keys.kMaxSequenceNum, .set);
        return .{ .enc = b, .owned = b };
    }

    /// Find newest entry for user_key with seq <= snapshot.
    /// Returns borrowed key/value (do not free).
    /// Find newest entry for user_key with seq <= snapshot.
    /// Returns borrowed key/value (do not free). Long-key heap fallback
    /// propagates OOM loudly instead of answering "not found".
    pub fn get(self: *RBTree, user_key: []const u8, snapshot: keys.SequenceNum) !?keys.VersionHit {
        var buf: [1024]u8 = undefined;
        var seek = try self.userSeekKey(user_key, &buf);
        defer seek.deinit(self.allocator);
        var cur = self.findGreaterOrEqual(seek.enc);
        while (cur) |n| {
            const d = keys.InternalKey.decodeBorrowed(n.key) catch break;
            if (!std.mem.eql(u8, d.user_key, user_key)) break;
            if (d.seq <= snapshot) {
                return .{ .enc_key = n.key, .value = n.value, .seq = d.seq, .kind = d.kind };
            }
            cur = successor(n);
        }
        return null;
    }

    /// Chain-aware tombstone shadowing: walks visible versions newest-first,
    /// through merge operands, until a SET (false) or DEL/SINGLEDEL (true).
    pub fn isShadowed(self: *RBTree, user_key: []const u8, snapshot: keys.SequenceNum) !bool {
        var buf: [1024]u8 = undefined;
        var seek = try self.userSeekKey(user_key, &buf);
        defer seek.deinit(self.allocator);
        var cur = self.findGreaterOrEqual(seek.enc);
        while (cur) |n| {
            const d = keys.InternalKey.decodeBorrowed(n.key) catch return false;
            if (!std.mem.eql(u8, d.user_key, user_key)) return false;
            if (d.seq > snapshot) {
                cur = successor(n);
                continue;
            }
            switch (d.kind) {
                .set => return false,
                .merge => {
                    cur = successor(n);
                    continue;
                },
                .del, .singledel, .deletesized => return true,
                .rangedel, _ => {
                    cur = successor(n);
                    continue;
                },
            }
        }
        return false;
    }

    /// Forward cursor over internal-key order.
    pub const Iterator = struct {
        tree: *RBTree,
        cur: ?*Node,

        /// Position at the first entry.
        pub fn seekToFirst(self: *Iterator) void {
            self.cur = minimum(self.tree.root);
        }

        /// Position at the first entry >= `enc_key`.
        pub fn seek(self: *Iterator, enc_key: []const u8) void {
            self.cur = self.tree.findGreaterOrEqual(enc_key);
        }

        /// False once the cursor steps past the last entry.
        pub fn valid(self: *const Iterator) bool {
            return self.cur != null;
        }

        /// Advance one entry.
        pub fn next(self: *Iterator) void {
            if (self.cur) |n| self.cur = successor(n);
        }

        /// Borrowed encoded key at the cursor.
        pub fn key(self: *const Iterator) []const u8 {
            return self.cur.?.key;
        }

        /// Borrowed value at the cursor.
        pub fn value(self: *const Iterator) []const u8 {
            return self.cur.?.value;
        }
    };

    /// Cursor positioned at the first entry.
    pub fn iterator(self: *RBTree) Iterator {
        return .{ .tree = self, .cur = minimum(self.root) };
    }

    /// Verify red-black + BST + accounting invariants. Test/support use:
    /// call after batches of mutations in differential tests.
    pub fn checkInvariants(self: *const RBTree) !void {
        if (self.root) |r| {
            if (r.color != .black) return error.RBInvariant;
            if (r.parent != null) return error.RBInvariant;
        } else {
            if (self.len != 0) return error.RBInvariant;
            if (self.approx_size != 0) return error.RBInvariant;
            return;
        }
        const Ctx = struct {
            count: usize = 0,
            bytes: usize = 0,
            prev: ?[]const u8 = null,
        };
        var ctx = Ctx{};
        const bh = try checkNode(self.root, null, &ctx);
        _ = bh;
        if (ctx.count != self.len) return error.RBInvariant;
        if (ctx.bytes != self.approx_size) return error.RBInvariant;
    }

    fn checkNode(n: ?*Node, parent: ?*Node, ctx: anytype) !usize {
        const x = n orelse return 1; // null leaves contribute one black
        if (x.parent != parent) return error.RBInvariant;
        if (x.color == .red) {
            if (isRed(x.left) or isRed(x.right)) return error.RBInvariant;
        }
        const left_bh = try checkNode(x.left, x, ctx);
        // in-order position: everything left is strictly smaller
        if (ctx.prev) |p| {
            if (orderEncoded(p, x.key) != .lt) return error.RBInvariant;
        }
        ctx.prev = x.key;
        ctx.count += 1;
        ctx.bytes += x.key.len + x.value.len + @sizeOf(Node);
        const right_bh = try checkNode(x.right, x, ctx);
        if (left_bh != right_bh) return error.RBInvariant;
        return left_bh + (if (x.color == .black) @as(usize, 1) else 0);
    }
};

test "rbtree put/get ordering" {
    const gpa = std.testing.allocator;
    var tr = try RBTree.init(gpa);
    defer tr.deinit();
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "foo");
        keys.encodeTrailer(enc[3..][0..8], 1, .set);
        try tr.put(enc[0..11], "v1");
    }
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "foo");
        keys.encodeTrailer(enc[3..][0..8], 2, .set);
        try tr.put(enc[0..11], "v2");
    }
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "bar");
        keys.encodeTrailer(enc[3..][0..8], 1, .set);
        try tr.put(enc[0..11], "bar-v");
    }
    try std.testing.expectEqual(@as(usize, 3), tr.len);
    try tr.checkInvariants();
    const g1 = (try tr.get("foo", keys.kMaxSequenceNum)).?;
    try std.testing.expectEqualStrings("v2", g1.value);
    const g2 = (try tr.get("foo", 1)).?;
    try std.testing.expectEqualStrings("v1", g2.value);
    try std.testing.expect((try tr.get("foo", 0)) == null);
    try std.testing.expectEqualStrings("bar-v", (try tr.get("bar", 99)).?.value);

    // iterator is globally sorted
    var it = tr.iterator();
    var count: usize = 0;
    var prev: ?[]const u8 = null;
    while (it.valid()) : (it.next()) {
        if (prev) |p| {
            try std.testing.expect(orderEncoded(p, it.key()) != .gt);
        }
        prev = it.key();
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), count);
}

test "rbtree replace" {
    const gpa = std.testing.allocator;
    var tr = try RBTree.init(gpa);
    defer tr.deinit();
    var enc: [16]u8 = undefined;
    @memcpy(enc[0..1], "k");
    keys.encodeTrailer(enc[1..][0..8], 5, .set);
    try tr.put(enc[0..9], "a");
    try tr.put(enc[0..9], "b");
    try std.testing.expectEqual(@as(usize, 1), tr.len);
    try tr.checkInvariants();
    try std.testing.expectEqualStrings("b", (try tr.get("k", 99)).?.value);
}

test "rbtree seek positions at lower bound" {
    const gpa = std.testing.allocator;
    var tr = try RBTree.init(gpa);
    defer tr.deinit();
    const words = [_][]const u8{ "a", "c", "e", "g" };
    for (words, 0..) |w, i| {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..1], w);
        keys.encodeTrailer(enc[1..][0..8], @intCast(i + 1), .set);
        try tr.put(enc[0..9], w);
    }
    try tr.checkInvariants();
    var it = tr.iterator();
    var sbuf: [16]u8 = undefined;
    @memcpy(sbuf[0..1], "b");
    keys.encodeTrailer(sbuf[1..][0..8], keys.kMaxSequenceNum, .set);
    it.seek(sbuf[0..9]);
    try std.testing.expect(it.valid());
    try std.testing.expectEqualStrings("c", it.value());
    @memcpy(sbuf[0..1], "z");
    it.seek(sbuf[0..9]);
    try std.testing.expect(!it.valid());
}

/// Deterministic PRNG for tests (splitmix64; fixed default, FURNACE_SEED override).
const TestRng = struct {
    s: u64,
    fn next(self: *TestRng) u64 {
        self.s +%= 0x9e3779b97f4a7c15;
        var z = self.s;
        z = (z ^ (z >> 30)) *% 0xbf58476d1ce4e5b9;
        z = (z ^ (z >> 27)) *% 0x94d049bb133111eb;
        return z ^ (z >> 31);
    }
};

const ModelEnt = struct { key: []u8, value: []u8 };

fn modelInsert(gpa: std.mem.Allocator, model: *std.ArrayList(ModelEnt), enc_key: []const u8, value: []const u8) !void {
    var lo: usize = 0;
    var hi: usize = model.items.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (orderEncoded(model.items[mid].key, enc_key) == .lt) lo = mid + 1 else hi = mid;
    }
    if (lo < model.items.len and std.mem.eql(u8, model.items[lo].key, enc_key)) {
        gpa.free(model.items[lo].value);
        model.items[lo].value = try gpa.dupe(u8, value);
        return;
    }
    const nk = try gpa.dupe(u8, enc_key);
    errdefer gpa.free(nk);
    const nv = try gpa.dupe(u8, value);
    errdefer gpa.free(nv);
    try model.insert(gpa, lo, .{ .key = nk, .value = nv });
}

fn modelFree(gpa: std.mem.Allocator, model: *std.ArrayList(ModelEnt)) void {
    for (model.items) |e| {
        gpa.free(e.key);
        gpa.free(e.value);
    }
    model.deinit(gpa);
}

/// Model point lookup: newest version of user_key with seq <= snapshot.
const ModelHit = struct { value: []const u8, seq: keys.SequenceNum, kind: keys.Kind };

fn modelGet(model: *const std.ArrayList(ModelEnt), user_key: []const u8, snapshot: keys.SequenceNum) ?ModelHit {
    var best: ?ModelHit = null;
    for (model.items) |e| {
        const d = keys.InternalKey.decodeBorrowed(e.key) catch continue;
        if (!std.mem.eql(u8, d.user_key, user_key)) continue;
        if (d.seq > snapshot) continue;
        if (best == null or d.seq > best.?.seq) best = .{ .value = e.value, .seq = d.seq, .kind = d.kind };
    }
    return best;
}

test "rbtree fuzz vs sorted model with invariant checks" {
    const gpa = std.testing.allocator;
    const seed0 = util.testSeed(std.testing.io, gpa);
    var rng = TestRng{ .s = if (seed0 == 0) 0x12345678abcdef01 else seed0 | 1 };
    var tr = try RBTree.init(gpa);
    defer tr.deinit();
    try tr.checkInvariants();
    var model: std.ArrayList(ModelEnt) = .empty;
    defer modelFree(gpa, &model);

    const n_ops: usize = 1500;
    const n_keys: u64 = 24;
    var seq: keys.SequenceNum = 0;
    var i: usize = 0;
    while (i < n_ops) : (i += 1) {
        seq += 1;
        var kbuf: [8]u8 = undefined;
        const klen = std.fmt.bufPrint(&kbuf, "k{d}", .{rng.next() % n_keys}) catch unreachable;
        var enc: [32]u8 = undefined;
        @memcpy(enc[0..klen.len], klen);
        const kind: keys.Kind = switch (rng.next() % 5) {
            0, 1 => .set,
            2 => .merge,
            3 => .del,
            else => .set,
        };
        keys.encodeTrailer(enc[klen.len..][0..8], seq, kind);
        const ekey = enc[0 .. klen.len + 8];
        var vbuf: [16]u8 = undefined;
        const vlen = std.fmt.bufPrint(&vbuf, "v{d}", .{seq}) catch unreachable;
        try tr.put(ekey, vlen);
        try modelInsert(gpa, &model, ekey, vlen);
        if (i % 32 == 0) try tr.checkInvariants();
        if (i % 256 == 0 or i + 1 == n_ops) {
            // full in-order dump must equal the model exactly
            try std.testing.expectEqual(model.items.len, tr.len);
            var it = tr.iterator();
            var idx: usize = 0;
            while (it.valid()) : ({
                it.next();
                idx += 1;
            }) {
                try std.testing.expect(idx < model.items.len);
                try std.testing.expectEqualStrings(model.items[idx].key, it.key());
                try std.testing.expectEqualStrings(model.items[idx].value, it.value());
            }
            try std.testing.expectEqual(model.items.len, idx);
            // spot-check point lookups at random snapshots
            var s: usize = 0;
            while (s < 8) : (s += 1) {
                var qbuf: [8]u8 = undefined;
                const qlen = std.fmt.bufPrint(&qbuf, "k{d}", .{rng.next() % n_keys}) catch unreachable;
                const snap: keys.SequenceNum = rng.next() % (seq + 1);
                const want = modelGet(&model, qlen, snap);
                const got = try tr.get(qlen, snap);
                if (want == null) {
                    try std.testing.expect(got == null);
                } else {
                    try std.testing.expect(got != null);
                    try std.testing.expectEqualStrings(want.?.value, got.?.value);
                    try std.testing.expectEqual(want.?.seq, got.?.seq);
                    try std.testing.expectEqual(want.?.kind, got.?.kind);
                }
            }
        }
    }
    try tr.checkInvariants();
}
