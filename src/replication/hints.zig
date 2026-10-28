//! 用于熔炉复制的耐用提示切换存储（riak_core's
//! “fallback + handback”，没有后台线程）。
//!
//! #为什么需要暗示切换
//!
//! 协商者把关键路由到偏好列表，但主拥有者宕机。写仍然要成功——
//! 落到一个最重要的后备副本上——并把*提示*（键、值或墓碑，
//! 目的地,代数)永久化stash。目的地恢复后,`handbackHints`把它的
//! 提示重放到身上，再删掉已应用的。这样“短暂停机机不丢写”，又不必要
//! 让每次写等全副本。
//!
//! # 比喻:邮局的暂存架
//!
//! 主邮局关门时，来信先放在邻近邮局的暂存架上，贴上“转交X局”标签；
//! X局开门后，把架上的信取回。标签（提示）记录代数，老标签（陈旧）
//! 不动——怕把旧信当新信送。
//!
//! 情况：协调器将密钥路由到其偏好列表，但是
//! 主要所有者已关闭。写入仍然进行 - 到现场
//! 后备副本 - 和一个*提示*（键、值或逻辑删除、目的地、
//! 一代）被持久地保存。当目的地恢复后，
//! `handbackHints` 重播其提示，然后删除应用的内容。
//!
//! 存储：提示位于保留前缀 (`0x00__ring__/hint/`) 下，
//! 所以它们是控制状态——从未通过环切换路径迁移
//! （跳过`0x00`键）并且对用户读取永远不可见。每一个提示
//! （目的地，关键）：隐藏两次覆盖（最后一次写入获胜）
//! 存储，就像它隐藏的后备副本一样）。
//!
//! # 物理布局:hint键与hint值
//!
//! 提示键（存储键）：
//!    +----------------+------------------+------------------+
//! | hint_prefix |目标 (u64 LE) |用户密钥|
//! | 15 字节 | 8 字节 | len(key) 字节 |
//! | “\x00__ring__/提示/” |                  |
//!    +----------------+------------------+------------------+
//! 0 15 23 23+长度
//!
//! 提示值（隐藏值）：
//!    +----------------+------------------+------------------+
//! |纪元 |墓碑旗|值 (任选) |
//! | u64 LE 8B | u8 (0=设置,1=删除) | len 字节 |
//!    +----------------+------------------+------------------+
//! 0 8 9 9+长度
//! epoch==0 或 flag 非 0/1 → 腐败；删除时值必须为空。
//!
//! 生成范围（诚实的部分）：提示包含生成它
//! 写在下面。回传仅应用匹配的提示
//! 目的地的收养代（`expected_epoch`，从
//! 目的地`repl_core.readEpoch`）；旧的提示是LEFT IN PLACE
//! 并被视为过时的——应用它们可以复活被取代的值
//! 超过较新的写入。过时的堆积以`max_hints_per_dest`为界
//! （新的存储会失败），`discardHints` 是显式运算符
//! 逃生舱口。这里没有什么是沉默的。
//!
//! 有效性假设（已记录，未检查 - 不可能）：提示是
//! 仅当目的地在关闭时未收到写入时才发出声音（当
//! “down”意味着无法到达，与其余部分相同的故障停止合约
//! 这棵树）。分区但提供服务的目的地不在模型范围内；
//! epoch fencing (`StaleEpoch`) 仍然是防止合并的后盾。
//!
//! 明确不做
//! - 不做后台回传线程（调用方显式handbackHints）；
//! - 不做提示自动丢弃（陈旧式留在原地，操作员显discardHints）；
//! - 不做提示迁移（控制键 \x00 远端，环切换跳过）；
//! - 不做目的地数自动推进（expected_epoch由调用方提供）。
//!
//! 不变量
//! - 一 (dest, key) 一提示, restart 覆盖不重复;
//! - handback 只应用 epoch == expected_epoch 的提示；
//! - 应用的提示才删除，崩溃后重试恢复；
//! - stash满时大声失败(HintsFull)，界面静默丢。

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");

/// Node 标识符（不透明 u64；0 永远不是有效的目的地）。
pub const NodeID = u64;

/// 保留提示前缀：`\x00` 在控制空间中保留提示（从不使用
/// 数据，从不迁移，从用户不可见）。
pub const hint_prefix: []const u8 = "\x00__ring__/hint/";

/// 默认的每个目的地存储范围：提示很小，但无限制
/// stash 将长时间中断变成OOM。完整的存储失败了
/// (`error.HintsFull`) 因此背压到达协调器。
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

const encoded_overhead: usize = 8 + 1; // 时代u64LE + 墓碑u8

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
    value: []const u8, // 从编码缓冲区借用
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

/// 为 `dest` 隐藏一个提示：写入后备副本的值
/// 而`dest` 已关闭（`value == null` 记录删除）。覆盖
/// 对于同一密钥的任何早期提示（最后一次写入获胜，镜像
/// 倒退）。拒绝保留键（控制状态从不暗示），
/// 零目标/纪元（调用者错误）和完整存储（`error.HintsFull`）。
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

/// `dest` 的隐藏提示数。像其他商店一样容易犯错
/// 读：当内存很重要时，隐藏OOM的计数器就会准确地撒谎。
pub fn hintCount(stash: kv_mod.KvStore, gpa: std.mem.Allocator, dest: NodeID) !usize {
    if (dest == 0) return error.BadNode;
    const prefix = try destPrefix(gpa, dest);
    defer gpa.free(prefix);
    const existing = try stash.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, existing);
    return existing.len;
}

/// 算作一次回传球。
pub const HandbackStats = struct {
    applied: usize = 0,
    stale: usize = 0,
};

/// 将已恢复的 `dest` 重播至 `limit` 提示到 `dest_store` 上，
/// 然后准确删除应用的。仅提示
/// `epoch == expected_epoch`apply（通过目的地采用的
/// 一代）;其他任何内容都会被隐藏并算作`stale`
/// 运算符`discardHints`。重放是幂等的（相同的字节两次），
/// 因此 apply 和删除之间的崩溃会在重试时收敛。
/// `limit == 0` 是一个调用者错误。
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
    var applied: std.ArrayList([]u8) = .empty; // 删除提示键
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
    // 准确删除应用的内容，一个原子批次。
    const writes = try gpa.alloc(kv_mod.Write, applied.items.len);
    defer gpa.free(writes);
    for (applied.items, 0..) |k, j| {
        writes[j] = .{ .key = k, .value = null };
    }
    try stash.apply(writes);
    return stats;
}

/// 操作员逃生舱口：放下`dest`（e.g后的所有提示）
/// 通过其他方式解决过时生成的问题）。返回多少个
/// 被丢弃。拒绝自动丢弃是故意的：无声提示丢失
/// 是无声的数据丢失。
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
    // 在 epoch 5 下存储 node 2 的两次写入和一次删除。
    try stashHint(stash, gpa, "u/a", "va", 2, 5, default_max_hints_per_dest);
    try stashHint(stash, gpa, "u/b", "vb", 2, 5, default_max_hints_per_dest);
    try stashHint(stash, gpa, "u/c", null, 2, 5, default_max_hints_per_dest);
    try std.testing.expectEqual(@as(usize, 3), try hintCount(stash, gpa, 2));
    // 重新刷新会覆盖（最后写入获胜），它不会重复。
    try stashHint(stash, gpa, "u/a", "va2", 2, 5, default_max_hints_per_dest);
    try std.testing.expectEqual(@as(usize, 3), try hintCount(stash, gpa, 2));
    // 与匹配代的回传应用并清除。
    const hb = try handbackHints(dest, stash, gpa, 2, 5, 100);
    try std.testing.expectEqual(@as(usize, 3), hb.applied);
    try std.testing.expectEqual(@as(usize, 0), hb.stale);
    try std.testing.expectEqual(@as(usize, 0), try hintCount(stash, gpa, 2));
    const va = (try dest.get(gpa, "u/a")).?;
    defer gpa.free(va);
    try std.testing.expectEqualStrings("va2", va);
    try std.testing.expect(try dest.get(gpa, "u/c") == null);
    // 过时的一代：留在原地，计数，从未应用。
    try stashHint(stash, gpa, "u/d", "vd", 2, 5, default_max_hints_per_dest);
    const hb2 = try handbackHints(dest, stash, gpa, 2, 7, 100);
    try std.testing.expectEqual(@as(usize, 0), hb2.applied);
    try std.testing.expectEqual(@as(usize, 1), hb2.stale);
    try std.testing.expectEqual(@as(usize, 1), try hintCount(stash, gpa, 2));
    try std.testing.expect(try dest.get(gpa, "u/d") == null);
    // 操作员丢弃大声清除它（带有计数）。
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
    // 完整存储：第 (cap+1) 个DISTINCT 密钥失败；重新整理
    // 现有的密钥仍然会成功（它不会释放任何新内容）。
    try stashHint(stash, gpa, "k1", "v", 2, 1, 2);
    try stashHint(stash, gpa, "k2", "v", 2, 1, 2);
    try std.testing.expectError(error.HintsFull, stashHint(stash, gpa, "k3", "v", 2, 1, 2));
    try stashHint(stash, gpa, "k1", "v2", 2, 1, 2);
    // 损坏的提示有效负载在回传时无法关闭。
    const hk = try hintKey(gpa, 2, "k9");
    defer gpa.free(hk);
    try stash.put(hk, "short");
    try std.testing.expectError(error.Corruption, handbackHints(dest, stash, gpa, 2, 1, 100));
}
