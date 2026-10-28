//! Shared substrate for non-Raft replication protocols (chain replication,
//! synchronous primary-backup): an in-memory op journal, a per-node applied
//! index persisted atomically with each op, and the protocol registry.
//!
//! # 为什么要有这一层"共用基座"
//!
//! 两条非 Raft 协议都要三样东西:(a) 全序 op,(b) 每节点按序回放做追
//! 赶,(c) 崩溃安全的 applied 位置。两份实现、一份代码——与 merger 的
//! "第二份实现"纪律一致:journal 是真相之源,DB 是派生状态。把 applied
//! 索引与 epoch 落盘逻辑写两次,迟早有一处漂移,于是抽到一处。
//!
//! # 比喻:复制协议的"总账本"
//!
//! Journal 是总账本,每条 op 一个序号;每个副本 DB 是账本的影子,applied
//! 索引就是"影子抄到第几页"的书签。bookkeeping 只在账本上发生,影子
//! 只追账,绝不反向改账。
//!
//! Failure model: fail-stop only (kill = process gone, disk intact).
//! Network partitions need fencing (epochs/terms); Raft (`raft_*`) owns
//! that problem — these protocols assume a stable membership view and say
//! so loudly in their docs.
//!
//! Generation fencing (epochs): every op carries the journal generation it
//! was appended in, and every store persists the generation it has adopted.
//! Rules, enforced loudly: a generation only moves forward (`bumpEpoch`,
//! `writeEpoch`); an op from an older generation than the store is rejected
//! (`StaleEpoch`) instead of forking state — this is what stops a zombie
//! ex-primary's same-seq divergent writes from merging silently. A newer
//! generation is adopted atomically with the op (this is what lets rejoin
//! replay converge across generations). Failover entry points
//! (`reconfigure`/`failover`) take the new generation explicitly: picking
//! it is an operator decision (unique per failover), and regressing it is
//! an operator bug (`EpochRegression`).
//!
//! What epochs do NOT do: stop a partitioned ex-primary from serving its
//! own stale reads/writes locally (only killing it, or leases, can do
//! that). They stop it from POISONING others. Partitions remain out of
//! model — use Raft there.
//!
//! # applied / epoch 落盘布局 (每节点 store 中的保留键)
//!
//!    +----------------------------+----------------------------+
//!    | key "\x00__repl__/applied" | key "\x00__repl__/epoch"   |
//!    | 8 字节 little-endian u64   | 8 字节 little-endian u64   |
//!    | 0 = 从未应用               | 0 = 从未 fenced (fresh DB) |
//!    +----------------------------+----------------------------+
//!    0                            8                            16
//!
//! 两者都写在与数据 op 同一批 `apply` 里 (applyOp), 所以"applied N"与
//! "adopted generation G"永远同时落盘——崩溃恢复看不到半更新。
//!
//! # Op 的内存布局 (Op struct, 无磁盘字节序——journal 只在内存)
//!
//!    +------+--------+-----+--------+-------+
//!    | seq  | kind   | key | value  | epoch |
//!    | u64  | u8     | []u8| []u8   | u64   |
//!    +------+--------+-----+--------+-------+
//!    1 起序号; delete 的 value 为空切片; epoch 在 append 时 stamped,
//!    之后绝不改动 (in-flight 不变代)。
//!
//! 明确不做
//!   - 不做网络分区 fencing (Raft 的事);
//!   - 不做后台 catch-up 线程 (调用方显式 replay/rejoin);
//!   - 不做 journal 截断的自动 GC (truncate 是显式 API, 断言前缀已 durable);
//!   - 不做多进程协调。
//!
//! 不变量
//!   - ops[i].seq == i + 1, 永不出现空洞;
//!   - applied 索引只单调递增, applyOp 强制严格 in-order (seq == cur+1);
//!   - epoch 只单调递增, 跨代采用在同一批中原子发生;
//!   - reserved 前缀 `\x00__repl__/` 永不作为用户数据.

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");

/// Node identifier (opaque u64; 0 is never a valid member).
pub const NodeID = u64;
/// Monotonic op sequence number (1-based in the journal; 0 = none).
pub const Seq = u64;

/// Replicated operation kind.
pub const OpKind = enum(u8) {
    set = 1,
    del = 2,
};

/// One totally-ordered op. `seq` starts at 1 per cluster; `value` is empty
/// for deletes. `epoch` is the fencing generation stamped at append: ops
/// never change generation in flight, and generations only move forward.
/// All slices owned.
pub const Op = struct {
    seq: Seq,
    kind: OpKind,
    key: []u8,
    value: []u8, // empty for del
    epoch: u64, // fencing generation (no default: must be stamped)

    /// Release owned key/value slices (Op owns them).
    pub fn deinit(self: *Op, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.value);
        self.* = undefined;
    }
};

/// In-memory totally-ordered op journal (the source of truth for replay).
/// Bounded by test sizes; production would truncate via checkpoint (the
/// same role Raft snapshots play). Never truncate silently: `truncate`
/// is explicit and asserts the prefix is durable elsewhere.
///
/// `epoch` is the current fencing generation: every appended op is stamped
/// with it. Generations move forward only (`bumpEpoch`); per-op checks in
/// `applyOp` reject superseded generations instead of silently forking.
pub const Journal = struct {
    allocator: std.mem.Allocator,
    ops: std.ArrayList(Op), // ops[i].seq == i + 1
    epoch: u64 = 1, // starts fenced at 1; 0 is only "never initialized"

    /// Fresh journal at generation 1 (0 means "never initialized").
    pub fn init(allocator: std.mem.Allocator) Journal {
        return .{ .allocator = allocator, .ops = .empty };
    }

    /// Release every op and the backing list.
    pub fn deinit(self: *Journal) void {
        for (self.ops.items) |*o| o.deinit(self.allocator);
        self.ops.deinit(self.allocator);
        self.* = undefined;
    }

    /// Highest assigned seq (0 when empty).
    pub fn lastSeq(self: *const Journal) Seq {
        return @intCast(self.ops.items.len);
    }

    /// Append a set op, assigning the next seq. Returns the stored op.
    pub fn appendSet(self: *Journal, key: []const u8, value: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .set,
            .epoch = self.epoch, // stamped: never mutated afterwards
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.dupe(u8, value),
        };
        errdefer {
            self.allocator.free(o.key);
            self.allocator.free(o.value);
        }
        try self.ops.append(self.allocator, o);
        return &self.ops.items[self.ops.items.len - 1];
    }

    /// Append a delete op, assigning the next seq.
    pub fn appendDel(self: *Journal, key: []const u8) !*const Op {
        const seq: Seq = @intCast(self.ops.items.len + 1);
        const o: Op = .{
            .seq = seq,
            .kind = .del,
            .epoch = self.epoch,
            .key = try self.allocator.dupe(u8, key),
            .value = try self.allocator.alloc(u8, 0),
        };
        errdefer {
            self.allocator.free(o.key);
            self.allocator.free(o.value);
        }
        try self.ops.append(self.allocator, o);
        return &self.ops.items[self.ops.items.len - 1];
    }

    /// Move to a fencing generation strictly ahead of the current one.
    /// Operator-driven (failover): callers must persist the new epoch on
    /// live members (see chain.reconfigure / primary_backup.failover).
    /// Regressing or repeating a generation is an operator bug: loud.
    pub fn bumpEpoch(self: *Journal, next: u64) !void {
        if (next <= self.epoch) return error.EpochRegression;
        self.epoch = next;
    }

    /// Borrowed op by seq (1-based), or null when beyond the tail.
    pub fn get(self: *const Journal, seq: Seq) ?*const Op {
        if (seq == 0 or seq > self.ops.items.len) return null;
        return &self.ops.items[seq - 1];
    }
};

/// Reserved applied-index key prefix (never valid user data).
pub const applied_prefix: []const u8 = "\x00__repl__/";

fn appliedKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, applied_prefix);
    try out.appendSlice(gpa, "applied");
    return out.toOwnedSlice(gpa);
}

/// Fencing-generation key (u64 LE). Absent (fresh DB) reads as 0 =
/// "never fenced", which the first applied op adopts.
fn epochKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, applied_prefix);
    try out.appendSlice(gpa, "epoch");
    return out.toOwnedSlice(gpa);
}

/// Persisted fencing generation (0 when never fenced).
pub fn readEpoch(store: kv_mod.KvStore, gpa: std.mem.Allocator) !u64 {
    const k = try epochKey(gpa);
    defer gpa.free(k);
    const v = try store.get(gpa, k);
    defer if (v) |x| gpa.free(x);
    const val = v orelse return 0;
    if (val.len != 8) return error.Corruption;
    return std.mem.readInt(u64, val[0..8], .little);
}

/// Persist a fencing generation (monotonic: regressing is an operator bug).
/// Admin paths only (failover bumps); per-op adoption rides inside
/// `applyOp`'s atomic batch instead.
pub fn writeEpoch(store: kv_mod.KvStore, gpa: std.mem.Allocator, epoch: u64) !void {
    if (epoch == 0) return error.InvalidEpoch;
    const cur = try readEpoch(store, gpa);
    if (epoch < cur) return error.EpochRegression;
    if (epoch == cur) return;
    const k = try epochKey(gpa);
    defer gpa.free(k);
    var eb: [8]u8 = undefined;
    std.mem.writeInt(u64, &eb, epoch, .little);
    try store.put(k, &eb);
}

/// Applied seq persisted in `store` (0 when never applied).
/// Takes the `KvStore` interface (not `*db.DB`) so replication logic is
/// testable against `MemStore` without a disk; production passes
/// `kv.fromDb(db)`.
pub fn readApplied(store: kv_mod.KvStore, gpa: std.mem.Allocator) !Seq {
    const k = try appliedKey(gpa);
    defer gpa.free(k);
    const v = try store.get(gpa, k);
    defer if (v) |x| gpa.free(x);
    const val = v orelse return 0;
    if (val.len != 8) return error.Corruption;
    return std.mem.readInt(u64, val[0..8], .little);
}

/// Apply one op to `store` iff it is exactly the next expected seq, bumping
/// the persisted applied index atomically in the same batch (the same
/// pattern `FurnaceStateMachine.applyEntry` uses). Out-of-order apply is a
/// protocol bug: rejected loudly, never silently reordered.
///
/// Generation fencing rides along: an op from an OLDER generation than the
/// store's is a superseded-generation write (same-seq divergent fork from
/// a zombie ex-primary) and is rejected with `StaleEpoch` instead of being
/// applied. A NEWER generation is adopted forward atomically in the same
/// batch (this is what makes cross-generation rejoin replay converge).
/// A fresh store (epoch 0) adopts whatever it first applies.
pub fn applyOp(store: kv_mod.KvStore, op: *const Op, gpa: std.mem.Allocator) !void {
    const cur = try readApplied(store, gpa);
    if (op.seq != cur + 1) return error.OutOfOrder;
    const ce = try readEpoch(store, gpa);
    if (op.epoch < ce) return error.StaleEpoch;
    const ak = try appliedKey(gpa);
    defer gpa.free(ak);
    var ab: [8]u8 = undefined;
    std.mem.writeInt(u64, &ab, op.seq, .little);
    const ek = try epochKey(gpa);
    defer gpa.free(ek);
    var eb: [8]u8 = undefined;
    std.mem.writeInt(u64, &eb, op.epoch, .little);
    // Epoch write included only when adopting forward (same atomic batch:
    // seq and generation move together or not at all).
    const adopt = op.epoch > ce;
    switch (op.kind) {
        .set => {
            if (adopt) {
                try store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab }, .{ .key = ek, .value = &eb } });
            } else {
                try store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab } });
            }
        },
        .del => {
            if (adopt) {
                try store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab }, .{ .key = ek, .value = &eb } });
            } else {
                try store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab } });
            }
        },
    }
}

/// Replay journal suffix `(from_seq, last_seq]` onto `store` in order.
/// Idempotent per op only when applied positions are honored: always pass
/// the node's real `readApplied`, never 0 on a used store (that would replay
/// the prefix and — while convergent for sets — resurrect deleted keys
/// out of order... actually in-order full replay converges too, but wastes
/// work and hides position bugs; the strict `applyOp` check catches them).
pub fn replay(store: kv_mod.KvStore, journal: *const Journal, from_seq: Seq, gpa: std.mem.Allocator) !void {
    var s = from_seq + 1;
    while (journal.get(s)) |op| : (s += 1) {
        try applyOp(store, op, gpa);
    }
}

/// Local point read skipping reserved keys (owned value or null).
pub fn readLocal(store: kv_mod.KvStore, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
    if (std.mem.startsWith(u8, key, applied_prefix)) return null;
    return store.get(gpa, key);
}

/// Replication protocol selector (stringly-typed like `merger_name` /
/// `comparer_name`: unknown names fail open to `.raft`).
pub const Protocol = enum {
    raft,
    chain,
    primary_backup,

    /// Stable wire name (matches the stringly-typed config keys).
    pub fn name(self: Protocol) []const u8 {
        return switch (self) {
            .raft => "repl.Raft",
            .chain => "repl.ChainReplication",
            .primary_backup => "repl.PrimaryBackup",
        };
    }

    /// Lenient parse: unknown names fall open to `.raft` (compat).
    pub fn parse(s: []const u8) Protocol {
        return tryParse(s) orelse .raft;
    }

    /// Strict parse: null on unknown names. Prefer this over `parse` in new
    /// code — silent fallback to `.raft` turns a typo into a wrong protocol.
    pub fn tryParse(s: []const u8) ?Protocol {
        if (std.mem.eql(u8, s, "repl.Raft")) return .raft;
        if (std.mem.eql(u8, s, "repl.ChainReplication")) return .chain;
        if (std.mem.eql(u8, s, "repl.PrimaryBackup")) return .primary_backup;
        return null;
    }
};

test "journal append/get sequencing" {
    const gpa = std.testing.allocator;
    var j = Journal.init(gpa);
    defer j.deinit();
    try std.testing.expectEqual(@as(Seq, 0), j.lastSeq());
    try std.testing.expect(j.get(1) == null);
    const a = try j.appendSet("k", "v");
    try std.testing.expectEqual(@as(Seq, 1), a.seq);
    const b = try j.appendDel("k");
    try std.testing.expectEqual(@as(Seq, 2), b.seq);
    try std.testing.expectEqual(@as(Seq, 2), j.lastSeq());
    try std.testing.expectEqualStrings("k", j.get(1).?.key);
    try std.testing.expect(j.get(3) == null);
    try std.testing.expect(j.get(0) == null);
}

test "applyOp is strictly in-order with atomic applied index" {
    // Runs on the memory fake: replication logic needs no disk. The
    // DB-backed path is covered by `kv.fromDb` (see kv.zig) plus the
    // chain/primary-backup integration tests.
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    const a = try j.appendSet("k", "v1");
    const b = try j.appendSet("k", "v2");
    // Skipping ahead is rejected, never reordered.
    try std.testing.expectError(error.OutOfOrder, applyOp(store, b, gpa));
    try applyOp(store, a, gpa);
    try std.testing.expectEqual(@as(Seq, 1), try readApplied(store, gpa));
    // Re-applying the same op is rejected (no silent double-apply).
    try std.testing.expectError(error.OutOfOrder, applyOp(store, a, gpa));
    try applyOp(store, b, gpa);
    const v = (try readLocal(store, gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
    // Reserved keys are invisible to reads.
    try std.testing.expect(try readLocal(store, gpa, "\x00__repl__/applied") == null);
}

test "replay converges a fresh store to the journal" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    _ = try j.appendSet("a", "1");
    _ = try j.appendSet("b", "2");
    _ = try j.appendDel("a");
    try replay(store, &j, 0, gpa);
    try std.testing.expect(try readLocal(store, gpa, "a") == null);
    const v = (try readLocal(store, gpa, "b")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("2", v);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(store, gpa));
    // Replaying the suffix from the real position is a no-op.
    try replay(store, &j, 3, gpa);
    try std.testing.expectEqual(@as(Seq, 3), try readApplied(store, gpa));
}

test "protocol parse fails open to raft" {
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("repl.Raft"));
    try std.testing.expectEqual(Protocol.chain, Protocol.parse("repl.ChainReplication"));
    try std.testing.expectEqual(Protocol.primary_backup, Protocol.parse("repl.PrimaryBackup"));
    try std.testing.expectEqual(Protocol.raft, Protocol.parse("bogus"));
    try std.testing.expectEqualStrings("repl.ChainReplication", Protocol.chain.name());
}

test "protocol tryParse is strict" {
    try std.testing.expectEqual(Protocol.chain, Protocol.tryParse("repl.ChainReplication").?);
    try std.testing.expect(Protocol.tryParse("bogus") == null);
    try std.testing.expect(Protocol.tryParse("") == null);
}

test "stale generation ops are rejected, never merged" {
    // The fork scenario: member adopted generation 2, then a superseded
    // generation-1 op arrives with the coincidentally-right next seq.
    // Seq-gating alone would ACCEPT it (same seq!); the epoch check must
    // reject it, leaving the converged value intact.
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    const a = try j.appendSet("k", "v1");
    try applyOp(store, a, gpa);
    try j.bumpEpoch(2);
    const b = try j.appendSet("k", "v2");
    try applyOp(store, b, gpa);
    // Forged zombie op: right next seq (3), wrong (old) generation.
    const fk = try gpa.dupe(u8, "k");
    defer gpa.free(fk);
    const fv = try gpa.dupe(u8, "evil");
    defer gpa.free(fv);
    const zombie = Op{ .seq = 3, .kind = .set, .key = fk, .value = fv, .epoch = 1 };
    try std.testing.expectError(error.StaleEpoch, applyOp(store, &zombie, gpa));
    // No fork: converged value untouched, positions unmoved.
    const v = (try readLocal(store, gpa, "k")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v2", v);
    try std.testing.expectEqual(@as(Seq, 2), try readApplied(store, gpa));
    try std.testing.expectEqual(@as(u64, 2), try readEpoch(store, gpa));
}

test "epoch generations only move forward" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var j = Journal.init(gpa);
    defer j.deinit();
    try std.testing.expectEqual(@as(u64, 1), j.epoch);
    try std.testing.expectError(error.EpochRegression, j.bumpEpoch(1));
    try std.testing.expectError(error.EpochRegression, j.bumpEpoch(0));
    try j.bumpEpoch(2);
    try std.testing.expectEqual(@as(u64, 2), j.epoch);
    // Admin write path is monotonic too (fresh store adopts implicitly,
    // regressing an adopted store is loud).
    try writeEpoch(store, gpa, 2);
    try std.testing.expectError(error.EpochRegression, writeEpoch(store, gpa, 1));
    try std.testing.expectError(error.InvalidEpoch, writeEpoch(store, gpa, 0));
    // ...while per-op adoption still converges a fresh store forward.
    try std.testing.expectEqual(@as(u64, 2), try readEpoch(store, gpa));
}
