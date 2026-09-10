//! Snapshot-isolated transactions over the public DB API (zero changes to
//! `db.zig` except a read-only merger accessor).
//!
//! Model: BEGIN pins a snapshot (repeatable reads); writes buffer in an
//! indexed mirror + a Batch; COMMIT applies the batch atomically;
//! ROLLBACK (or dropping an active `Txn` without commit — RAII rollback)
//! discards everything and releases the snapshot.
//!
//! Read-your-writes: point reads check the mirror first (merge operands
//! fold over the snapshot base with the DB's own merger); prefix scans
//! overlay the mirror onto snapshot rows. Uncommitted data is invisible
//! to everyone else.
//!
//! First-committer-wins: commit checks the txn's write-set against
//! everything committed after its begin seq (point-precise via the DB
//! conflict index, plus a conservative range fence). On conflict the txn
//! auto-rolls-back and commit returns `error.WriteConflict` (Postgres
//! aborts the same way). Read-only transactions never conflict.
//!
//! Range deletions/merges inside a txn are unsupported (the mirror folds
//! point ops only; range APIs are absent, so misuse is a compile error,
//! not a runtime surprise). Nested transactions are unsupported.
//! Read-only-DB writes buffer fine but COMMIT fails with the DB's own
//! `error.ReadOnly`.

const std = @import("std");
const db_mod = @import("db.zig");
const merger_mod = @import("merger.zig");

/// Folded per-key write state (operations applied in call order).
const MirrorOp = struct {
    base: ?[]u8, // owned SET value (null = none)
    deleted: bool, // terminal tombstone (set by delete, cleared by set)
    merges: std.ArrayList([]u8), // owned operands in call order

    pub fn deinit(self: *MirrorOp, gpa: std.mem.Allocator) void {
        if (self.base) |b| gpa.free(b);
        for (self.merges.items) |m| gpa.free(m);
        self.merges.deinit(gpa);
    }
};

pub const KV = struct {
    key: []u8, // owned
    value: []u8, // owned

    pub fn deinit(self: *KV, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
    }
};

pub fn freeKVs(gpa: std.mem.Allocator, kvs: []KV) void {
    for (kvs) |*kv| kv.deinit(gpa);
    gpa.free(kvs);
}

const State = enum {
    active,
    committed,
    rolledback,
};

/// Snapshot-isolated transaction (single-shot: begin -> commit/rollback).
pub const Txn = struct {
    db: *db_mod.DB,
    gpa: std.mem.Allocator,
    snap: db_mod.Snapshot,
    batch: db_mod.Batch,
    mirror: std.StringHashMapUnmanaged(MirrorOp),
    state: State,

    /// Begin: pin the current sequence number and register for
    /// first-committer-wins tracking. Fails only on OOM/closed DB.
    pub fn begin(db: *db_mod.DB, gpa: std.mem.Allocator) !Txn {
        const snap = try db.newSnapshot();
        errdefer {
            var s = snap;
            db.releaseSnapshot(&s);
        }
        try db.registerTxn(snap.seq);
        return .{
            .db = db,
            .gpa = gpa,
            .snap = snap,
            .batch = db_mod.Batch.init(gpa),
            .mirror = .empty,
            .state = .active,
        };
    }

    /// Drop the transaction: an active txn rolls back automatically (never
    /// leak a pinned snapshot because someone forgot `rollback`).
    pub fn deinit(self: *Txn) void {
        if (self.state == .active) self.abortActive();
        self.batch.deinit();
        var it = self.mirror.iterator();
        while (it.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        self.mirror.deinit(self.gpa);
        self.* = undefined;
    }

    fn checkActive(self: *Txn) !void {
        if (self.state != .active) return error.TxnClosed;
    }

    fn mirrorFor(self: *Txn, key: []const u8) !*MirrorOp {
        const gop = try self.mirror.getOrPut(self.gpa, key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.gpa.dupe(u8, key);
            gop.value_ptr.* = .{ .base = null, .deleted = false, .merges = .empty };
        }
        return gop.value_ptr;
    }

    /// Buffer a point write (visible to this txn immediately, to others
    /// only after commit).
    pub fn set(self: *Txn, key: []const u8, value: []const u8) !void {
        try self.checkActive();
        try self.batch.set(key, value);
        const m = try self.mirrorFor(key);
        if (m.base) |b| self.gpa.free(b);
        m.base = try self.gpa.dupe(u8, value);
        m.deleted = false;
        for (m.merges.items) |op| self.gpa.free(op);
        m.merges.clearRetainingCapacity();
    }

    /// Buffer a point tombstone.
    pub fn delete(self: *Txn, key: []const u8) !void {
        try self.checkActive();
        try self.batch.delete(key);
        const m = try self.mirrorFor(key);
        if (m.base) |b| self.gpa.free(b);
        m.base = null;
        m.deleted = true;
        for (m.merges.items) |op| self.gpa.free(op);
        m.merges.clearRetainingCapacity();
    }

    /// Buffer a merge operand (folds over set-base or snapshot base).
    pub fn merge(self: *Txn, key: []const u8, value: []const u8) !void {
        try self.checkActive();
        try self.batch.merge(key, value);
        const m = try self.mirrorFor(key);
        try m.merges.append(self.gpa, try self.gpa.dupe(u8, value));
    }

    /// Materialize one mirror entry over an optional snapshot base:
    /// tombstone -> null; set-base or snapshot base + merges folded
    /// oldest-first with the DB's own merger (merges stored in call order,
    /// reversed for the newest-first `assemble` contract). Merge-only
    /// entries without any base assemble standing alone.
    fn materialize(self: *Txn, snap_base: ?[]const u8, m: *const MirrorOp) !?[]u8 {
        if (m.deleted) return null;
        if (m.merges.items.len == 0) {
            const b = m.base orelse return null;
            return try self.gpa.dupe(u8, b);
        }
        var rev: std.ArrayList([]const u8) = .empty;
        defer rev.deinit(self.gpa);
        var i = m.merges.items.len;
        while (i > 0) {
            i -= 1;
            try rev.append(self.gpa, m.merges.items[i]);
        }
        const base: ?[]const u8 = m.base orelse snap_base;
        if (try self.db.merger().assemble(self.gpa, base, rev.items)) |out| {
            return out;
        }
        return null;
    }

    /// Point read with read-your-writes (owned value or null).
    pub fn get(self: *Txn, key: []const u8) !?[]u8 {
        try self.checkActive();
        if (self.mirror.getPtr(key)) |m| {
            // Merge-only entries need the snapshot base for folding.
            if (m.base == null and !m.deleted and m.merges.items.len > 0) {
                const base = try self.db.getAt(key, self.snap.seq);
                defer if (base) |b| self.gpa.free(b);
                return self.materialize(base, m);
            }
            return self.materialize(null, m);
        }
        return self.db.getAt(key, self.snap.seq);
    }

    /// Prefix scan with read-your-writes overlay, key-sorted (owned).
    /// Mirror sets replace, mirror tombstones hide, mirror merges fold
    /// over the snapshot base; brand-new mirror keys appear in order.
    pub fn scanPrefix(self: *Txn, prefix: []const u8) ![]KV {
        try self.checkActive();
        var list: std.ArrayList(KV) = .empty;
        errdefer {
            for (list.items) |*kv| kv.deinit(self.gpa);
            list.deinit(self.gpa);
        }
        var index = std.StringHashMapUnmanaged(usize){};
        defer index.deinit(self.gpa);
        // Snapshot rows first.
        var it = try self.db.newIter(.{ .prefix = prefix, .snapshot = self.snap.seq });
        defer it.deinit();
        it.seekToFirst();
        while (it.valid()) : (it.next()) {
            const k = try self.gpa.dupe(u8, it.key());
            errdefer self.gpa.free(k);
            const v = try self.gpa.dupe(u8, it.value());
            errdefer self.gpa.free(v);
            try index.put(self.gpa, k, list.items.len);
            // NOTE: `k` aliases the map key (map borrows our copy).
            try list.append(self.gpa, .{ .key = k, .value = v });
        }
        // Overlay mirror entries under the prefix (snapshot rows double
        // as merge bases where present).
        var mit = self.mirror.iterator();
        while (mit.next()) |kv| {
            if (!std.mem.startsWith(u8, kv.key_ptr.*, prefix)) continue;
            const slot = index.get(kv.key_ptr.*);
            const snap_base: ?[]const u8 = if (slot) |pos| list.items[pos].value else null;
            const built = try self.materialize(snap_base, kv.value_ptr);
            if (index.get(kv.key_ptr.*)) |pos| {
                if (built) |b| {
                    self.gpa.free(list.items[pos].value);
                    list.items[pos].value = b;
                } else {
                    // Tombstone hides the snapshot row: swap-remove, then
                    // repoint the index entry of the moved tail (if any).
                    const dead = list.swapRemove(pos);
                    self.gpa.free(dead.key);
                    self.gpa.free(dead.value);
                    if (pos < list.items.len) {
                        const moved = try index.getOrPut(self.gpa, list.items[pos].key);
                        moved.value_ptr.* = pos;
                    }
                    _ = index.remove(kv.key_ptr.*);
                }
            } else if (built) |b| {
                try list.append(self.gpa, .{
                    .key = try self.gpa.dupe(u8, kv.key_ptr.*),
                    .value = b,
                });
                try index.put(self.gpa, list.items[list.items.len - 1].key, list.items.len - 1);
            }
            // Tombstone over absent row: nothing to do.
        }
        // Sort by key (DB order + mirror inserts interleave arbitrarily).
        std.mem.sort(KV, list.items, {}, struct {
            fn lt(_: void, a: KV, b: KV) bool {
                return std.mem.order(u8, a.key, b.key) == .lt;
            }
        }.lt);
        return list.toOwnedSlice(self.gpa);
    }

    /// Commit: apply the buffered batch atomically, then release the
    /// snapshot. Last-writer-wins against concurrent committers.
    /// Abort an active txn: unregister, release the snapshot, mark dead.
    /// Used by rollback paths (explicit, failed-commit, and deinit all
    /// funnel here so the three cleanup steps cannot drift apart).
    fn abortActive(self: *Txn) void {
        std.debug.assert(self.state == .active);
        self.db.unregisterTxn(self.snap.seq);
        self.db.releaseSnapshot(&self.snap);
        self.state = .rolledback;
    }

    /// Commit with first-committer-wins: every key in the write-set must be
    /// untouched by concurrent committers (committed after our begin seq),
    /// and no range op may have committed concurrently (conservative fence).
    /// On conflict — or on apply failure — the txn auto-rolls-back (like
    /// Postgres aborting the txn) and the original error is returned.
    /// Read-only transactions (empty write-set) always commit cleanly.
    pub fn commit(self: *Txn) !void {
        try self.checkActive();
        errdefer self.abortActive();
        var it = self.mirror.iterator();
        var writes: usize = 0;
        while (it.next()) |kv| {
            writes += 1;
            if (self.db.hasConflict(self.snap.seq, kv.key_ptr.*)) {
                self.db.noteWriteConflict();
                return error.WriteConflict;
            }
        }
        if (writes > 0 and self.db.rangeConflicted(self.snap.seq)) {
            self.db.noteWriteConflict();
            return error.WriteConflict;
        }
        try self.db.apply(&self.batch);
        self.db.unregisterTxn(self.snap.seq);
        self.db.releaseSnapshot(&self.snap);
        self.state = .committed;
    }

    /// Roll back: discard the batch, release the snapshot.
    pub fn rollback(self: *Txn) void {
        if (self.state != .active) return;
        self.abortActive();
    }
};

test "txn read-your-writes, invisible until commit" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-basic-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    // Snapshot sees v0; uncommitted write visible only inside.
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v0", v);
    }
    try tx.set("k", "v1");
    try tx.set("new", "n");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v);
    }
    // Outside still sees the old world.
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v0", v);
        try std.testing.expect(try db.get("new") == null);
    }
    try tx.commit();
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v);
    }
    // Closed txn refuses further work.
    try std.testing.expectError(error.TxnClosed, tx.set("k", "v2"));
    try std.testing.expectError(error.TxnClosed, tx.get("k"));
}

test "txn rollback discards, repeatable read holds" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-rollback-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("k", "v1");
    try tx.delete("gone");
    // Outside write lands after BEGIN: invisible inside (snapshot).
    try db.set("k", "v2");
    try db.set("other", "o");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v1", v); // own write wins
    }
    tx.rollback();
    // Rolled back: outside world untouched by txn, keeps its own writes.
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v2", v);
    }
    try std.testing.expectError(error.TxnClosed, tx.commit());
}

test "txn scan merges snapshot rows with buffered writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-scan-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("a", "1");
    try db.set("b", "2");
    try db.set("c", "3");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("b", "20"); // override
    try tx.delete("c"); // hide
    try tx.set("d", "4"); // add
    const rows = try tx.scanPrefix("");
    defer freeKVs(gpa, rows);
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings("a", rows[0].key);
    try std.testing.expectEqualStrings("1", rows[0].value);
    try std.testing.expectEqualStrings("b", rows[1].key);
    try std.testing.expectEqualStrings("20", rows[1].value);
    try std.testing.expectEqualStrings("d", rows[2].key);
    try std.testing.expectEqualStrings("4", rows[2].value);
    tx.rollback();
}

test "txn merge folds over snapshot base" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-merge-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "base");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.merge("k", "m1");
    try tx.merge("k", "m2");
    {
        const v = (try tx.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1,m2", v);
    }
    // Outside sees only the base until commit.
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base", v);
    }
    try tx.commit();
    {
        const v = (try db.get("k")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("base,m1,m2", v);
    }
}

test "txn write-write conflict aborts the loser" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    try t1.set("k", "from-t1");
    try t2.set("k", "from-t2");
    try t1.commit();
    // t2 overlapped t1 on "k": first committer wins, loser aborts.
    try std.testing.expectError(error.WriteConflict, t2.commit());
    // Aborted txn is closed (its buffered work is gone).
    try std.testing.expectError(error.TxnClosed, t2.set("k", "late"));
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("from-t1", v);
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().write_conflicts);
}

test "txn disjoint writes both commit, readers never conflict" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    var ro = try Txn.begin(db, gpa);
    defer ro.deinit();
    try t1.set("a", "1");
    try t2.set("b", "2");
    try t1.commit();
    try t2.commit(); // disjoint keys: no conflict
    try ro.commit(); // read-only: never conflicts, even with concurrent writes
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().write_conflicts);
    const va = (try db.get("a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("1", va);
}

test "txn concurrent range write conflicts conservatively" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-fcw-003";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("k", "v1");
    // A range op commits concurrently over a DISJOINT span (outside any
    // txn): the conservative fence still aborts the point txn.
    var rb = db.newBatch();
    defer rb.deinit();
    try rb.deleteRange("m", "z");
    try db.apply(&rb);
    try std.testing.expectError(error.WriteConflict, tx.commit());
    // Loser aborted: the point write never landed, the base survives.
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v0", v);
}
