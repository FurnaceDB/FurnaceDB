//! Snapshot-isolated transactions over the public DB API (zero changes to
//! `db.zig` except a read-only merger accessor).
//!
//! # 为什么快照隔离 (snapshot isolation)
//!
//! BEGIN 锁住一个 seq (repeatable read),写只缓冲在 mirror + Batch 里,
//! COMMIT 一次性 apply。这样读永远看到一致的过去,写不阻塞读;冲突只在
//! 提交时判定 (first-committer-wins),而不是每次写都加锁。代价是写冲突
//! 要 abort 重试——但 abort 比死锁便宜,也比阻塞吞吐高。
//!
//! # 比喻:草稿纸
//!
//! 事务是一张草稿纸:读看已提交的底稿 (snapshot),写只记在草稿 (mirror)
//! 上;提交就是把草稿盖章归档 (apply),回滚就是撕掉草稿。别人永远看不到
//! 你的草稿,直到盖章。
//!
//! Model: BEGIN pins a snapshot (repeatable reads); writes buffer in an
//! indexed mirror + a Batch; COMMIT applies the batch atomically;
//! ROLLBACK (or dropping an active `Txn` without commit — RAII rollback)
//! discards everything and releases the snapshot.
//!
//! # 物理布局:Txn 内部状态
//!
//!    Txn {
//!      snap.seq        : BEGIN 时的 DB 序号 (repeatable-read 基线)
//!      batch.ops       : 缓冲的点写 (set/del/merge), COMMIT 时 apply
//!      mirror: key -> MirrorOp { base?, deleted, merges[] }
//!      savepoints      : 命名回滚点 (batch_len + mirror 深拷贝)
//!      schema_seen     : 表 -> 首次看到的 catalog 值 (DDL 冲突检测)
//!      rows_written    : 写过行的表集合
//!    }
//!
//!    MirrorOp 折叠 (materialize):
//!      deleted=true        → null (tombstone 隐藏 snapshot 行)
//!      base + merges[]     → base 再 fold merges (oldest-first)
//!      merges[] 无 base    → merges 独立 assemble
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
//!
//! 明确不做
//!   - 不做嵌套事务;
//!   - 不做 txn 内 range 删除/merge (mirror 只折 point ops);
//!   - 不做自动重试 (冲突就是 abort, 调用方重跑);
//!   - 不做分布式事务 / 2PC;
//!   - 不做 txn 间锁升级 (lock 是 NOWAIT fail-fast).
//!
//! 不变量
//!   - snap.seq 固定, repeatable read 永不漂移;
//!   - COMMIT 要么全 apply、要么 auto-rollback;
//!   - pinned_snapshots 每条出口路径归零 (commit/rollback/abort/deinit);
//!   - read-only txn (空 write-set) 永不冲突;
//!   - mirror 内 key 有序? 无——scanPrefix 末尾按键排序.

const std = @import("std");
const db_mod = @import("../kv/db.zig");
const merger_mod = @import("../kv/merger.zig");

/// Folded per-key write state (operations applied in call order).
const MirrorOp = struct {
    base: ?[]u8, // owned SET value (null = none)
    deleted: bool, // terminal tombstone (set by delete, cleared by set)
    merges: std.ArrayList([]u8), // owned operands in call order

    /// Release owned base/merges.
    pub fn deinit(self: *MirrorOp, gpa: std.mem.Allocator) void {
        if (self.base) |b| gpa.free(b);
        for (self.merges.items) |m| gpa.free(m);
        self.merges.deinit(gpa);
    }
};

/// Owned key/value pair (scan results).
pub const KV = struct {
    key: []u8, // owned
    value: []u8, // owned

    /// Release owned key/value.
    pub fn deinit(self: *KV, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
    }
};

/// Release a slice of KV pairs.
pub fn freeKVs(gpa: std.mem.Allocator, kvs: []KV) void {
    for (kvs) |*kv| kv.deinit(gpa);
    gpa.free(kvs);
}

const State = enum {
    active,
    committed,
    rolledback,
};

/// Named partial-rollback point: batch length + deep mirror clone.
/// Locks and schema notes are NOT rolled back (kept superset fails safe:
/// over-locking aborts loudly, schema re-checks stay valid).
const Savepoint = struct {
    name: []u8, // owned
    batch_len: usize,
    mirror: std.StringHashMapUnmanaged(MirrorOp),

    /// Release name and mirror.
    pub fn deinit(self: *Savepoint, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
        var it = self.mirror.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(gpa);
        }
        self.mirror.deinit(gpa);
    }
};

/// Deep-clone a mirror map (for savepoints).
fn cloneMirror(gpa: std.mem.Allocator, src: *const std.StringHashMapUnmanaged(MirrorOp)) !std.StringHashMapUnmanaged(MirrorOp) {
    var out: std.StringHashMapUnmanaged(MirrorOp) = .empty;
    errdefer {
        var it = out.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(gpa);
        }
        out.deinit(gpa);
    }
    var it = src.iterator();
    while (it.next()) |kv| {
        const nk = try gpa.dupe(u8, kv.key_ptr.*);
        errdefer gpa.free(nk);
        var merges: std.ArrayList([]u8) = .empty;
        errdefer {
            for (merges.items) |m| gpa.free(m);
            merges.deinit(gpa);
        }
        for (kv.value_ptr.merges.items) |m| {
            try merges.append(gpa, try gpa.dupe(u8, m));
        }
        const base = if (kv.value_ptr.base) |b| try gpa.dupe(u8, b) else null;
        errdefer if (base) |b| gpa.free(b);
        try out.put(gpa, nk, .{ .base = base, .deleted = kv.value_ptr.deleted, .merges = merges });
    }
    return out;
}

/// Catalog observation for schema-conflict detection (all owned).
const SeenSchema = struct {
    catkey: []u8, // catalog key bytes (layout owned by the caller layer)
    bytes: ?[]u8, // committed catalog value at first sight (null = absent)

    /// Release catalog key/bytes.
    pub fn deinit(self: *SeenSchema, gpa: std.mem.Allocator) void {
        gpa.free(self.catkey);
        if (self.bytes) |b| gpa.free(b);
    }
};

/// Snapshot-isolated transaction (single-shot: begin -> commit/rollback).
///
/// Dependency note: this type takes the concrete `*db.DB`, not the `KvStore`
/// interface, deliberately. A transaction needs snapshot reads, the
/// first-committer-wins conflict index, row locks and the live-txn registry
/// — MVCC primitives the narrow `KvStore` (get/apply/scan) intentionally
/// does not offer. Widening that interface far enough would mean
/// re-implementing MVCC in every fake backend: a second database to keep
/// correct, i.e. a bug farm. Migrate only when a second real backend exists.
pub const Txn = struct {
    db: *db_mod.DB,
    gpa: std.mem.Allocator,
    /// Unique id for row-lock ownership (see `lock`).
    id: u64,
    snap: db_mod.Snapshot,
    batch: db_mod.Batch,
    mirror: std.StringHashMapUnmanaged(MirrorOp),
    savepoints: std.ArrayList(Savepoint),
    /// First-committed-schema sighting per table (SQL records via
    /// `noteSchema`; first wins — later statements may observe more).
    schema_seen: std.StringHashMapUnmanaged(SeenSchema),
    /// Tables that received row writes this txn (SQL records).
    rows_written: std.StringHashMapUnmanaged(void),
    state: State,

    /// Begin: pin the current sequence number and register for
    /// first-committer-wins tracking. Fails only on OOM/closed DB.
    pub fn begin(db: *db_mod.DB, gpa: std.mem.Allocator) !Txn {
        const snap = try db.newSnapshot();
        errdefer {
            var s = snap;
            db.releaseSnapshot(&s);
        }
        const id = db.nextTxnId();
        try db.registerTxn(id, snap.seq);
        return .{
            .db = db,
            .gpa = gpa,
            .id = id,
            .snap = snap,
            .batch = db_mod.Batch.init(gpa),
            .mirror = .empty,
            .savepoints = .empty,
            .schema_seen = .empty,
            .rows_written = .empty,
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
        for (self.savepoints.items) |*sp| sp.deinit(self.gpa);
        self.savepoints.deinit(self.gpa);
        var sit = self.schema_seen.iterator();
        while (sit.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        self.schema_seen.deinit(self.gpa);
        var rit = self.rows_written.iterator();
        while (rit.next()) |kv| self.gpa.free(kv.key_ptr.*);
        self.rows_written.deinit(self.gpa);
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
    /// Take the row lock (fail-fast NOWAIT): locked by another live txn
    /// -> `error.LockConflict`. Own locks re-enter; released at commit /
    /// rollback along with everything else (strict holding, no leasing).
    pub fn lock(self: *Txn, key: []const u8) !void {
        try self.checkActive();
        try self.db.tryLock(key, self.id);
    }

    /// Point-write lock gate: a live foreign lock fails the write
    /// immediately (earlier and louder than commit-time FCW). Own locks
    /// and unlocked keys pass.
    fn checkWriteLock(self: *Txn, key: []const u8) !void {
        if (self.db.lockedByOther(key, self.id)) return error.LockConflict;
    }

    /// Buffer a point write (visible to this txn immediately; others only after commit).
    pub fn set(self: *Txn, key: []const u8, value: []const u8) !void {
        try self.checkActive();
        try self.checkWriteLock(key);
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
        try self.checkWriteLock(key);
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
        try self.checkWriteLock(key);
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
        self.db.unregisterTxn(self.id);
        self.db.releaseSnapshot(&self.snap);
        self.state = .rolledback;
    }

    /// Record a first-committed-schema sighting (first wins: later
    /// statements may observe newer schemas, but the earliest observation
    /// is what earlier statements ran against). `committed` is the direct
    /// committed-state read (never mirror-aware), null when absent.
    pub fn noteSchema(self: *Txn, table: []const u8, catkey: []const u8, committed: ?[]const u8) !void {
        try self.checkActive();
        if (self.schema_seen.contains(table)) return;
        const ck = try self.gpa.dupe(u8, catkey);
        errdefer self.gpa.free(ck);
        const cb = if (committed) |b| try self.gpa.dupe(u8, b) else null;
        errdefer if (cb) |b| self.gpa.free(b);
        const tk = try self.gpa.dupe(u8, table);
        errdefer self.gpa.free(tk);
        try self.schema_seen.put(self.gpa, tk, .{ .catkey = ck, .bytes = cb });
    }

    /// Record that row writes targeted `table` (for schema check at commit).
    pub fn noteRowWrite(self: *Txn, table: []const u8) !void {
        try self.checkActive();
        if (self.rows_written.contains(table)) return;
        try self.rows_written.put(self.gpa, try self.gpa.dupe(u8, table), {});
    }

    /// Commit with first-committer-wins: every key in the write-set must be
    /// untouched by concurrent committers (committed after our begin seq),
    /// no range op may have committed concurrently (conservative fence),
    /// and every row-written table's committed catalog must still equal its
    /// first sighting (catches concurrent DDL that key checks cannot see:
    /// same-name drops, recreates, column changes). On conflict — or on
    /// apply failure — the txn auto-rolls-back (like Postgres aborting the
    /// txn) and the original error is returned. Read-only transactions
    /// (empty write-set) always commit cleanly.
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
        var rit = self.rows_written.iterator();
        while (rit.next()) |kv| {
            const seen = self.schema_seen.get(kv.key_ptr.*) orelse return error.SchemaUntracked;
            const cur = try self.db.get(seen.catkey);
            defer if (cur) |x| self.gpa.free(x);
            const same = if (seen.bytes) |b| (cur != null and std.mem.eql(u8, b, cur.?)) else (cur == null);
            if (!same) {
                self.db.noteWriteConflict();
                return error.WriteConflict;
            }
        }
        try self.db.apply(&self.batch);
        self.db.unregisterTxn(self.id);
        self.db.releaseSnapshot(&self.snap);
        self.state = .committed;
    }

    /// Roll back: discard the batch, release the snapshot.
    pub fn rollback(self: *Txn) void {
        if (self.state != .active) return;
        self.abortActive();
    }

    fn findSavepoint(self: *Txn, name: []const u8) ?usize {
        for (self.savepoints.items, 0..) |*sp, i| {
            if (std.mem.eql(u8, sp.name, name)) return i;
        }
        return null;
    }

    /// Mark a partial-rollback point (deep mirror clone + batch length).
    /// Duplicate names are rejected (loud, instead of Postgres-style
    /// shadowing games).
    pub fn savepoint(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        if (self.findSavepoint(name) != null) return error.DuplicateSavepoint;
        const nm = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(nm);
        const mc = try cloneMirror(self.gpa, &self.mirror);
        errdefer {
            var it = mc.iterator();
            while (it.next()) |kv| {
                self.gpa.free(kv.key_ptr.*);
                kv.value_ptr.deinit(self.gpa);
            }
            var m = mc;
            m.deinit(self.gpa);
        }
        try self.savepoints.append(self.gpa, .{
            .name = nm,
            .batch_len = self.batch.ops.items.len,
            .mirror = mc,
        });
    }

    /// Claim a UNIQUE prefix this txn is about to write (fail-fast when
    /// another live txn pends the same values; first-wins on re-claim).
    /// Cursor is the current batch length, so savepoint rollback retracts
    /// exactly what came after.
    pub fn registerUnique(self: *Txn, prefix: []const u8) !void {
        try self.checkActive();
        try self.db.claimUnique(prefix, self.id, self.batch.ops.items.len);
    }

    /// Roll back to a savepoint: truncate the batch tail (dropping its ops)
    /// and restore the mirror clone. The savepoint survives (re-rollable);
    /// locks and schema notes are kept (fail-safe superset), but pending
    /// unique prefixes retract to the savepoint cursor (else rolled-back
    /// values would ghost-block others).
    pub fn rollbackTo(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        const idx = self.findSavepoint(name) orelse return error.NoSuchSavepoint;
        // Txn batches only ever hold point ops (no range/log APIs exist on
        // Txn); anything else here is an internal invariant violation.
        if (self.batch.range_dels.items.len + self.batch.range_keys.items.len + self.batch.log_data.items.len > 0) {
            return error.InternalError;
        }
        const sp = &self.savepoints.items[idx];
        while (self.batch.ops.items.len > sp.batch_len) {
            var op = self.batch.ops.pop() orelse break;
            op.deinit(self.batch.allocator);
        }
        self.db.truncateUniquePending(self.id, sp.batch_len);
        // Swap live mirror out, clone the savepoint back in (keeping the
        // savepoint itself intact for repeated rollbacks).
        var live = self.mirror;
        self.mirror = try cloneMirror(self.gpa, &sp.mirror);
        var it = live.iterator();
        while (it.next()) |kv| {
            self.gpa.free(kv.key_ptr.*);
            kv.value_ptr.deinit(self.gpa);
        }
        live.deinit(self.gpa);
    }

    /// Destroy a savepoint (unknown name is an error, like Postgres).
    pub fn releaseSavepoint(self: *Txn, name: []const u8) !void {
        try self.checkActive();
        const idx = self.findSavepoint(name) orelse return error.NoSuchSavepoint;
        var sp = self.savepoints.orderedRemove(idx);
        sp.deinit(self.gpa);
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

test "txn concurrent schema change aborts row writer" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-schema-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("cat/T", "schema-v1");

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    // Simulate loadSchema: record committed bytes, then write a row.
    {
        const c = try db.get("cat/T");
        defer if (c) |x| gpa.free(x);
        try tx.noteSchema("T", "cat/T", c);
    }
    try tx.set("row/1", "v");
    try tx.noteRowWrite("T");
    // Concurrent DDL lands before our commit.
    try db.set("cat/T", "schema-v2");
    try std.testing.expectError(error.WriteConflict, tx.commit());
    try std.testing.expect(try db.get("row/1") == null);
}

test "txn own ddl does not self-conflict, concurrent create does" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-schema-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    // Both create the same table concurrently (nothing committed yet).
    try t1.set("cat/T", "schema-v1");
    try t1.noteSchema("T", "cat/T", null);
    try t2.set("cat/T", "schema-v1");
    try t2.noteSchema("T", "cat/T", null);
    try t1.commit();
    // t2's catalog write collides with t1's committed one.
    try std.testing.expectError(error.WriteConflict, t2.commit());
}

test "txn row lock fail-fast, released on commit" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-lock-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    try t1.lock("k");
    // Foreign lock fails writes immediately (not just at commit).
    try std.testing.expectError(error.LockConflict, t2.set("k", "vX"));
    try std.testing.expectError(error.LockConflict, t2.delete("k"));
    try std.testing.expectError(error.LockConflict, t2.merge("k", "m"));
    try std.testing.expectError(error.LockConflict, t2.lock("k"));
    // Own writes pass under own lock; unrelated keys unaffected.
    try t1.set("k", "v1");
    try t2.set("other", "o");
    try t1.commit();
    // Disjoint write-set: t2 still commits (locks only guard "k").
    try t2.commit();
    // Released at commit: a fresh txn locks and writes the key cleanly.
    var t3 = try Txn.begin(db, gpa);
    defer t3.deinit();
    try t3.lock("k");
    try t3.set("k", "v2");
    try t3.commit();
    const v = (try db.get("k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
}

test "txn row lock released on rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-lock-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var t1 = try Txn.begin(db, gpa);
    defer t1.deinit();
    try t1.lock("k");
    t1.rollback();
    var t2 = try Txn.begin(db, gpa);
    defer t2.deinit();
    // No stale lock survives the rollback.
    try t2.lock("k");
    try t2.set("k", "v");
    try t2.commit();
}

test "txn savepoint partial rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-sp-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.set("a", "1");
    try tx.savepoint("sp1");
    try tx.set("b", "2");
    try tx.delete("a");
    // Roll back to sp1: "b" vanishes, "a" returns.
    try tx.rollbackTo("sp1");
    {
        const v = (try tx.get("a")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("1", v);
    }
    try std.testing.expect(try tx.get("b") == null);
    // Savepoint survives: roll back to it again after more writes.
    try tx.set("c", "3");
    try tx.rollbackTo("sp1");
    try std.testing.expect(try tx.get("c") == null);
    try tx.commit();
    // Committed state has exactly "a".
    {
        const v = (try db.get("a")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("1", v);
    }
    try std.testing.expect(try db.get("b") == null);
    try std.testing.expect(try db.get("c") == null);
}

test "txn savepoint errors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-sp-002";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();

    var tx = try Txn.begin(db, gpa);
    defer tx.deinit();
    try tx.savepoint("sp1");
    try std.testing.expectError(error.DuplicateSavepoint, tx.savepoint("sp1"));
    try std.testing.expectError(error.NoSuchSavepoint, tx.rollbackTo("nope"));
    try std.testing.expectError(error.NoSuchSavepoint, tx.releaseSavepoint("nope"));
    try tx.releaseSavepoint("sp1");
    try std.testing.expectError(error.NoSuchSavepoint, tx.rollbackTo("sp1"));
    try tx.commit();
    try std.testing.expectError(error.TxnClosed, tx.savepoint("late"));
}

test "txn snapshot pin released on every exit path" {
    // A leaked pin stalls version GC forever (oldestSnapshot never
    // advances), so every exit — commit, rollback, conflict-abort,
    // deinit-drop — must return pinned_snapshots to zero.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-txn-pin-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
    defer db.close();
    try db.set("k", "v0");
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);

    var t1 = try Txn.begin(db, gpa);
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().pinned_snapshots);
    try t1.set("k", "v1");
    try t1.commit();
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t1.deinit();

    var t2 = try Txn.begin(db, gpa);
    try t2.set("k", "v2");
    t2.rollback();
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t2.deinit();

    // Conflict abort path.
    var t3 = try Txn.begin(db, gpa);
    var t4 = try Txn.begin(db, gpa);
    try t3.set("k", "w3");
    try t4.set("k", "w4");
    try t3.commit();
    try std.testing.expectError(error.WriteConflict, t4.commit());
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
    t3.deinit();
    t4.deinit();

    // Forgotten rollback: deinit must auto-abort.
    {
        var t5 = try Txn.begin(db, gpa);
        defer t5.deinit();
        try t5.set("k", "dropped");
        try std.testing.expectEqual(@as(u64, 1), db.getMetrics().pinned_snapshots);
    }
    try std.testing.expectEqual(@as(u64, 0), db.getMetrics().pinned_snapshots);
}
