//! Durable hinted-handoff stash for furnace replication (riak_core's
//! "fallback + handback", without the background threads).
//!
//! The situation: a coordinator routes a key to its preference list, but
//! the primary owner is down. The write still goes through — to a live
//! fallback replica — and a *hint* (key, value-or-tombstone, destination,
//! generation) is stashed durably. When the destination recovers,
//! `handbackHints` replays its hints onto it, then deletes what applied.
//!
//! Storage: hints live under a reserved prefix (`0x00__ring__/hint/`),
//! so they are control state — never migrated by the ring handoff path
//! (which skips `0x00` keys) and never visible to user reads. One hint per
//! (destination, key): stashing twice overwrites (last write wins inside
//! the stash, exactly like the fallback replica it shadows).
//!
//! Generation scoping (the honest part): a hint carries the generation it
//! was written under. Handback only applies hints matching the
//! destination's adopted generation (`expected_epoch`, read from the
//! destination via `repl_core.readEpoch`); older hints are LEFT IN PLACE
//! and counted as stale — applying them could resurrect superseded values
//! over newer writes. Stale buildup is bounded by `max_hints_per_dest`
//! (new stashes fail loudly), and `discardHints` is the explicit operator
//! escape hatch. Nothing here is silent.
//!
//! Validity assumption (documented, not checked — it cannot be): hints are
//! sound only if the destination received no writes while down (true when
//! "down" means unreachable, the same fail-stop contract as the rest of
//! this tree). A partitioned-but-serving destination is out of model;
//! epoch fencing (`StaleEpoch`) remains the backstop against merges.

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");

pub const NodeID = u64;

/// Reserved hint prefix: `\x00` keeps hints in control space (never user
/// data, never migrated, never user-visible).
pub const hint_prefix: []const u8 = "\x00__ring__/hint/";

/// Default per-destination stash bound: hints are small, but an unbounded
/// stash turns a long outage into an OOM. Full stashes fail loudly
/// (`error.HintsFull`) so backpressure reaches the coordinator.
pub const default_max_hints_per_dest: usize = 1024;

fn hintKey(gpa: std.mem.Allocator, dest: NodeID, key: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, hint_prefix);
    var db: [8]u8 = undefined;
    std.mem.writeInt(u64, &db, dest, .little);
    try out.appendSlice(gpa, &db);
    try out.appendSlice(gpa, key);
    return out.toOwnedSlice(gpa);
}

fn destPrefix(gpa: std.mem.Allocator, dest: NodeID) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, hint_prefix);
    var db: [8]u8 = undefined;
    std.mem.writeInt(u64, &db, dest, .little);
    try out.appendSlice(gpa, &db);
    return out.toOwnedSlice(gpa);
}

const encoded_overhead: usize = 8 + 1; // epoch u64LE + tombstone u8

fn encodeHint(gpa: std.mem.Allocator, epoch: u64, value: ?[]const u8) ![]u8 {
    const body_len = if (value) |v| v.len else 0;
    const out = try gpa.alloc(u8, encoded_overhead + body_len);
    errdefer gpa.free(out);
    std.mem.writeInt(u64, out[0..8], epoch, .little);
    out[8] = if (value == null) 1 else 0;
    if (value) |v| @memcpy(out[9..], v);
    return out;
}

const DecodedHint = struct {
    epoch: u64,
    tombstone: bool,
    value: []const u8, // borrowed from the encoded buffer
};

fn decodeHint(buf: []const u8) !DecodedHint {
    if (buf.len < encoded_overhead) return error.Corruption;
    const epoch = std.mem.readInt(u64, buf[0..8], .little);
    if (epoch == 0) return error.Corruption;
    const tomb = buf[8];
    if (tomb != 0 and tomb != 1) return error.Corruption;
    if (tomb == 1 and buf.len != encoded_overhead) return error.Corruption;
    return .{ .epoch = epoch, .tombstone = tomb == 1, .value = buf[encoded_overhead..] };
}

/// Stash one hint for `dest`: the value written to a fallback replica
/// while `dest` was down (`value == null` records a delete). Overwrites
/// any earlier hint for the same key (last write wins, mirroring the
/// fallback). Rejects reserved keys (control state is never hinted),
/// zero dest/epoch (caller bugs), and full stashes (`error.HintsFull`).
pub fn stashHint(
    stash: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    key: []const u8,
    value: ?[]const u8,
    dest: NodeID,
    epoch: u64,
    max_per_dest: usize,
) !void {
    if (dest == 0) return error.BadNode;
    if (epoch == 0) return error.BadEpoch;
    if (key.len > 0 and key[0] == 0) return error.ReservedKey;
    if (max_per_dest == 0) return error.BadLimit;
    const prefix = try destPrefix(gpa, dest);
    defer gpa.free(prefix);
    const existing = try stash.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, existing);
    var already = false;
    for (existing) |*kv| {
        if (kv.key.len == prefix.len + key.len and
            std.mem.eql(u8, kv.key[prefix.len..], key))
        {
            already = true;
            break;
        }
    }
    if (!already and existing.len >= max_per_dest) return error.HintsFull;
    const hk = try hintKey(gpa, dest, key);
    defer gpa.free(hk);
    const hv = try encodeHint(gpa, epoch, value);
    defer gpa.free(hv);
    try stash.put(hk, hv);
}

/// Number of stashed hints for `dest`. Fallible like every other store
/// read: a counter that hides OOM would lie exactly when memory matters.
pub fn hintCount(stash: kv_mod.KvStore, gpa: std.mem.Allocator, dest: NodeID) !usize {
    if (dest == 0) return error.BadNode;
    const prefix = try destPrefix(gpa, dest);
    defer gpa.free(prefix);
    const existing = try stash.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, existing);
    return existing.len;
}

pub const HandbackStats = struct {
    applied: usize = 0,
    stale: usize = 0,
};

/// Replay up to `limit` hints for a recovered `dest` onto `dest_store`,
/// then delete exactly the applied ones. Only hints with
/// `epoch == expected_epoch` apply (pass the destination's adopted
/// generation); anything else stays stashed and counts as `stale` for the
/// operator to `discardHints`. Replaying is idempotent (same bytes twice),
/// so a crash between apply and delete converges on retry.
/// `limit == 0` is a caller bug.
pub fn handbackHints(
    dest_store: kv_mod.KvStore,
    stash: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    dest: NodeID,
    expected_epoch: u64,
    limit: usize,
) !HandbackStats {
    if (dest == 0) return error.BadNode;
    if (expected_epoch == 0) return error.BadEpoch;
    if (limit == 0) return error.BadLimit;
    const prefix = try destPrefix(gpa, dest);
    defer gpa.free(prefix);
    const all = try stash.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, all);
    var stats = HandbackStats{};
    var applied: std.ArrayList([]u8) = .empty; // hint keys to delete
    defer {
        for (applied.items) |k| gpa.free(k);
        applied.deinit(gpa);
    }
    const n = @min(limit, all.len);
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const kv = &all[i];
        const user_key = kv.key[prefix.len..];
        const dec = try decodeHint(kv.value);
        if (dec.epoch != expected_epoch) {
            stats.stale += 1;
            continue;
        }
        if (dec.tombstone) {
            try dest_store.del(user_key);
        } else {
            try dest_store.put(user_key, dec.value);
        }
        try applied.append(gpa, try gpa.dupe(u8, kv.key));
        stats.applied += 1;
    }
    // Delete exactly what applied, one atomic batch.
    const writes = try gpa.alloc(kv_mod.Write, applied.items.len);
    defer gpa.free(writes);
    for (applied.items, 0..) |k, j| {
        writes[j] = .{ .key = k, .value = null };
    }
    try stash.apply(writes);
    return stats;
}

/// Operator escape hatch: drop every hint for `dest` (e.g. after
/// resolving a stale-generation buildup by other means). Returns how many
/// were dropped. Refusing to auto-discard is deliberate: silent hint loss
/// is silent data loss.
pub fn discardHints(stash: kv_mod.KvStore, gpa: std.mem.Allocator, dest: NodeID) !usize {
    if (dest == 0) return error.BadNode;
    const prefix = try destPrefix(gpa, dest);
    defer gpa.free(prefix);
    const all = try stash.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, all);
    const writes = try gpa.alloc(kv_mod.Write, all.len);
    defer gpa.free(writes);
    for (all, 0..) |*kv, i| {
        writes[i] = .{ .key = kv.key, .value = null };
    }
    try stash.apply(writes);
    return all.len;
}

test "hint stash, handback, and stale generations" {
    const gpa = std.testing.allocator;
    var stash_mem = kv_mod.MemStore.init(gpa);
    defer stash_mem.deinit();
    var dest_mem = kv_mod.MemStore.init(gpa);
    defer dest_mem.deinit();
    const stash = stash_mem.store();
    const dest = dest_mem.store();
    // Stash two writes and a delete for node 2 under epoch 5.
    try stashHint(stash, gpa, "u/a", "va", 2, 5, default_max_hints_per_dest);
    try stashHint(stash, gpa, "u/b", "vb", 2, 5, default_max_hints_per_dest);
    try stashHint(stash, gpa, "u/c", null, 2, 5, default_max_hints_per_dest);
    try std.testing.expectEqual(@as(usize, 3), try hintCount(stash, gpa, 2));
    // Restash overwrites (last write wins), it does not duplicate.
    try stashHint(stash, gpa, "u/a", "va2", 2, 5, default_max_hints_per_dest);
    try std.testing.expectEqual(@as(usize, 3), try hintCount(stash, gpa, 2));
    // Handback with the matching generation applies and clears.
    const hb = try handbackHints(dest, stash, gpa, 2, 5, 100);
    try std.testing.expectEqual(@as(usize, 3), hb.applied);
    try std.testing.expectEqual(@as(usize, 0), hb.stale);
    try std.testing.expectEqual(@as(usize, 0), try hintCount(stash, gpa, 2));
    const va = (try dest.get(gpa, "u/a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("va2", va);
    try std.testing.expect(try dest.get(gpa, "u/c") == null);
    // Stale generation: left in place, counted, never applied.
    try stashHint(stash, gpa, "u/d", "vd", 2, 5, default_max_hints_per_dest);
    const hb2 = try handbackHints(dest, stash, gpa, 2, 7, 100);
    try std.testing.expectEqual(@as(usize, 0), hb2.applied);
    try std.testing.expectEqual(@as(usize, 1), hb2.stale);
    try std.testing.expectEqual(@as(usize, 1), try hintCount(stash, gpa, 2));
    try std.testing.expect(try dest.get(gpa, "u/d") == null);
    // Operator discard clears it loudly (with a count).
    try std.testing.expectEqual(@as(usize, 1), try discardHints(stash, gpa, 2));
    try std.testing.expectEqual(@as(usize, 0), try hintCount(stash, gpa, 2));
}

test "hint stash rejects hostile inputs and full stashes" {
    const gpa = std.testing.allocator;
    var stash_mem = kv_mod.MemStore.init(gpa);
    defer stash_mem.deinit();
    const stash = stash_mem.store();
    var dest_mem = kv_mod.MemStore.init(gpa);
    defer dest_mem.deinit();
    const dest = dest_mem.store();
    try std.testing.expectError(error.BadNode, stashHint(stash, gpa, "k", "v", 0, 1, 8));
    try std.testing.expectError(error.BadEpoch, stashHint(stash, gpa, "k", "v", 2, 0, 8));
    try std.testing.expectError(error.ReservedKey, stashHint(stash, gpa, "\x00__raft__/x", "v", 2, 1, 8));
    try std.testing.expectError(error.BadLimit, stashHint(stash, gpa, "k", "v", 2, 1, 0));
    try std.testing.expectError(error.BadNode, handbackHints(dest, stash, gpa, 0, 1, 8));
    try std.testing.expectError(error.BadEpoch, handbackHints(dest, stash, gpa, 2, 0, 8));
    try std.testing.expectError(error.BadLimit, handbackHints(dest, stash, gpa, 2, 1, 0));
    try std.testing.expectError(error.BadNode, discardHints(stash, gpa, 0));
    // Full stash: the (cap+1)-th DISTINCT key fails; restashing an
    // existing key still succeeds (it frees nothing new).
    try stashHint(stash, gpa, "k1", "v", 2, 1, 2);
    try stashHint(stash, gpa, "k2", "v", 2, 1, 2);
    try std.testing.expectError(error.HintsFull, stashHint(stash, gpa, "k3", "v", 2, 1, 2));
    try stashHint(stash, gpa, "k1", "v2", 2, 1, 2);
    // Corrupt hint payloads fail closed on handback.
    const hk = try hintKey(gpa, 2, "k9");
    defer gpa.free(hk);
    try stash.put(hk, "short");
    try std.testing.expectError(error.Corruption, handbackHints(dest, stash, gpa, 2, 1, 100));
}
