//! Raft durable state on top of furnacedb (toydb `raft/log.rs` storage half).
//! 比喻：persist 是 Raft 的“保险柜”——所有必须在崩溃后幸存的状态
//! (term/vote/log/commit/snapshot/成员表) 都锁在这里;保险柜的钥匙
//! (key 前缀) 与用户数据的抽屉物理隔离,谁也碰不到谁。
//!
//! # 为什么所有 Raft 内部键都挂在 `\x00__raft__/` 前缀下
//!
//! 用户键都是可打印字符串,而前缀以 NUL 开头,排序上排在所有用户键
//! 之前且永远不会被用户命令命中 (store 层也会拒绝写入该前缀)。
//! 这样 scan("") 能一次拿到全部内部键,而用户 scan 永远看不到它们;
//! 也避免了“用户写了一个叫 hs 的键就覆盖了任期”这类灾难。
//!
//! # 为什么每次写都直接 put/apply 而不是攒批
//!
//! Raft 的安全要求是“投票/任期一旦决定必须落盘才回复”。攒批会
//! 让崩溃窗口里出现“已回复但未落盘”的任期,破坏选举安全。
//! 因此 saveHardState 无条件 flush;log 条目用 apply 做原子批写,
//! commit/snapshot/voters 各自单键写 (各自已是原子单位)。
//!
//! # 明确不做
//!
//! * 不做 WAL 重放/恢复编排:恢复由 Node.open 读取这些键自行重建
//!   in-memory image;本模块只提供 load/save 原语。
//! * 不做并发控制:调用方 (Node reactor) 串行。
//! * 不做压缩/加密:原始字节直接落盘,与 DB 的压缩层无关 (Raft 状态
//!   很小,且必须字节稳定以便校验)。
//!
//! # 不变量
//!
//! * 键名固定 (`hs`/`commit`/`snap`/`voters`/`log/<20 位>`),不随版本变。
//! * 所有整数 little-endian;长度用 uvarint;魔数 0xFF 区分 conf 行。
//! * 任一损坏/截断/多余字节 => `error.Corruption`,绝不静默跳过。
//! * `log/<index>` 索引固定 20 位零填充,保证 scan 升序 = 数值升序。
//!
//! # 物理布局总览 (偏移/字节宽)
//!
//!    键空间 (前缀 `\x00__raft__/`):
//!      hs                       -> HardState (17 B)
//!      commit                   -> Commit (16 B)
//!      log/00000000000000000001 -> LogEntry (>= 8 B)
//!      ...
//!      snap                     -> Snapshot (>= 24 B + voter section)
//!      voters                   -> VotersState (>= 8 B)
//!      applied                  -> u64 (由 store.zig 管理,非本模块)
//!
//! # `hs` 物理布局 (17 字节)
//!
//!    +--------+--------+----------+
//!    | term   | voted  | voted_for|
//!    | 8 B LE | 1 B    | 8 B LE   |
//!    +--------+--------+----------+
//!    0        8        9          17 (EOF)
//!
//!    voted==0 时 voted_for 仍写 0 (固定宽度,便于原地覆盖)。
//!
//! # `commit` 物理布局 (16 字节)
//!
//!    +----------+----------+
//!    | index    | term     |
//!    | 8 B LE   | 8 B LE   |
//!    +----------+----------+
//!    0          8          16 (EOF)
//!
//! # `log/<20-digit index>` 物理布局
//!
//!    +----------+-----------------------------+
//!    | term     | payload                     |
//!    | 8 B LE   | 0 B (noop) / raw cmd /     |
//!    |          | 0xFF + conf payload         |
//!    +----------+-----------------------------+
//!    0          8                             EOF
//!
//!    payload 首字节 == 0xFF (conf_magic) 时,后续为 ConfChange 编码
//!    (op u8 + node u64 LE + addrlen uvarint + addr);否则整段 payload
//!    就是客户端命令字节 (可能为空 => noop)。
//!    key 中的 20 位 index 是该条目的逻辑 index。
//!
//! # `snap` 物理布局
//!
//!    +----------+----------+----------+----------+-------------+----------+
//!    | last_idx | last_trm | datalen  | data     | voters enc  | voters_i |
//!    | 8 B LE   | 8 B LE   | 8 B LE   | datalen  | uvarint...  | 8 B LE   |
//!    +----------+----------+----------+----------+-------------+----------+
//!    0          8          16         24         24+datalen   ...   EOF
//!
//!    voter section 在 data 之后可选 (旧镜像没有):count uvarint +
//!    per voter {id u64 LE, addrlen uvarint, addr};末尾 voters_index u64 LE。
//!    缺失时解码为 空 voters + voters_index=0 (向后兼容)。
//!
//! # `voters` 物理布局
//!
//!    +-------------+----------------+
//!    | voters_idx  | voter section  |
//!    | 8 B LE      | count + {id,addr}|
//!    +-------------+----------------+
//!    0             8                EOF
//!
//! The state machine's applied index and user data live alongside it but are
//! managed by `store.zig`, not here.

const std = @import("std");
const types = @import("raft_types.zig");
const kv_mod = @import("../kv/kv.zig");

/// Local uvarint helpers (this file stays dependency-free apart from the
/// KvStore seam and std).
fn encodeUvarint(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: usize) !void {
    var x = v;
    while (x >= 0x80) {
        try list.append(gpa, @as(u8, @truncate(x & 0x7f)) | 0x80);
        x >>= 7;
    }
    try list.append(gpa, @truncate(x));
}

fn decodeUvarintAt(buf: []const u8, pos: *usize) !usize {
    var out: usize = 0;
    var shift: u5 = 0;
    while (true) {
        if (pos.* >= buf.len) return error.Corruption;
        const b = buf[pos.*];
        pos.* += 1;
        out |= @as(usize, b & 0x7f) << shift;
        if (b < 0x80) return out;
        if (shift == 28) return error.Corruption;
        shift += 7;
    }
}

fn checkedSliceAt(buf: []const u8, pos: *usize, len: usize) ![]const u8 {
    if (pos.* > buf.len or len > buf.len - pos.*) return error.Corruption;
    const s = buf[pos.* .. pos.* + len];
    pos.* += len;
    return s;
}

const KvStore = kv_mod.KvStore;

pub const Term = types.Term;
pub const Index = types.Index;
pub const Entry = types.Entry;

/// Reserved key prefix isolating Raft internals from user data.
pub const prefix = "\x00__raft__/";

/// Snapshot metadata + opaque state bytes + membership as of last_index
/// (all owned). The voters ride along because a follower installing this
/// snapshot may have compacted away the conf entries that produced them —
/// without this it would keep a stale config forever (see Node install).
pub const Snapshot = struct {
    /// Last log index folded into this snapshot (compaction point).
    last_index: Index,
    /// Term of `last_index` (needed for AppendEntries prefix matching after
    /// the entries themselves are gone).
    last_term: Term,
    /// Opaque serialized state-machine image (owned).
    data: []u8,
    /// Voter set as of `last_index` (owned). Rides along because a follower
    /// installing this snapshot may have compacted away the conf entries.
    voters: []types.Voter = &.{},
    /// Log index that produced `voters` (0 = initial/static config).
    voters_index: Index = 0,

    /// Free owned data/voters and poison self.
    pub fn deinit(self: *Snapshot, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
        for (self.voters) |*v| v.deinit(allocator);
        allocator.free(self.voters);
        self.* = undefined;
    }
};

/// Hard state: current term plus this term's vote.
pub const HardState = struct {
    /// Current term (monotonic; persisted before any reply).
    term: Term = 0,
    /// Node voted for in `term` (null if none / term advanced).
    voted_for: ?types.NodeID = null,
};

fn metaKey(gpa: std.mem.Allocator, name: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, prefix);
    try out.appendSlice(gpa, name);
    return out.toOwnedSlice(gpa);
}

fn logKey(gpa: std.mem.Allocator, index: Index) ![]u8 {
    var buf: [64]u8 = undefined;
    const name = try std.fmt.bufPrint(&buf, "log/{d:0>20}", .{index});
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, prefix);
    try out.appendSlice(gpa, name);
    return out.toOwnedSlice(gpa);
}

fn parseLogIndex(key: []const u8) ?Index {
    const tail = "log/";
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    const rest = key[prefix.len..];
    if (!std.mem.startsWith(u8, rest, tail)) return null;
    const digits = rest[tail.len..];
    if (digits.len != 20) return null;
    return std.fmt.parseInt(Index, digits, 10) catch null;
}

/// Persist term + vote (always synced, mirroring toydb's unconditional flush).
pub fn saveHardState(store: KvStore, gpa: std.mem.Allocator, term: Term, voted_for: ?types.NodeID) !void {
    const k = try metaKey(gpa, "hs");
    defer gpa.free(k);
    var v: [17]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], term, .little);
    if (voted_for) |id| {
        v[8] = 1;
        std.mem.writeInt(u64, v[9..17], id, .little);
    } else {
        v[8] = 0;
        std.mem.writeInt(u64, v[9..17], 0, .little);
    }
    try store.put(k, &v);
}

/// Load hard state; absent keys read as a fresh `{0, null}`.
pub fn loadHardState(store: KvStore, gpa: std.mem.Allocator) !HardState {
    const k = try metaKey(gpa, "hs");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return .{};
    defer gpa.free(v);
    if (v.len != 17) return error.Corruption;
    const voted = v[8] == 1;
    return .{
        .term = std.mem.readInt(u64, v[0..8], .little),
        .voted_for = if (voted) std.mem.readInt(u64, v[9..17], .little) else null,
    };
}

/// First payload byte marking a membership-change log row. Valid op
/// commands never start with it (KV codecs emit leading kinds 0/1/2, and
/// raw client commands with this prefix are rejected at admission), so old
/// rows decode byte-identically and only conf rows take this path.
pub const conf_magic: u8 = 0xFF;

/// Encode one log value: term ++ payload, where payload is empty (noop),
/// raw command bytes (op, legacy layout), or magic ++ conf payload.
fn encodeLogValue(gpa: std.mem.Allocator, entry: *const Entry) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(gpa);
    var tb: [8]u8 = undefined;
    std.mem.writeInt(u64, &tb, entry.term, .little);
    try buf.appendSlice(gpa, &tb);
    if (entry.conf) |*cf| {
        if (entry.command != null) return error.Corruption;
        try buf.append(gpa, conf_magic);
        const payload = try cf.encode(gpa);
        defer gpa.free(payload);
        try buf.appendSlice(gpa, payload);
    } else if (entry.command) |c| {
        try buf.appendSlice(gpa, c);
    }
    return buf.toOwnedSlice(gpa);
}

/// Decode one log value into an owned entry (index supplied by the key).
fn decodeLogValue(gpa: std.mem.Allocator, index: Index, raw: []const u8) !Entry {
    if (raw.len < 8) return error.Corruption;
    const term = std.mem.readInt(u64, raw[0..8], .little);
    if (raw.len == 8) return .{ .index = index, .term = term, .command = null };
    if (raw[8] == conf_magic) {
        const cf = try types.ConfChange.decode(gpa, raw[9..]);
        errdefer {
            var m = cf;
            m.deinit(gpa);
        }
        return .{ .index = index, .term = term, .command = null, .conf = cf };
    }
    return .{ .index = index, .term = term, .command = try gpa.dupe(u8, raw[8..]) };
}

/// Persist one log entry (term + command; empty command = noop).
pub fn writeLogEntry(store: KvStore, gpa: std.mem.Allocator, entry: *const Entry) !void {
    const k = try logKey(gpa, entry.index);
    defer gpa.free(k);
    const buf = try encodeLogValue(gpa, entry);
    defer gpa.free(buf);
    try store.put(k, buf);
}

/// Atomically persist a contiguous entry range.
pub fn writeLogEntries(store: KvStore, gpa: std.mem.Allocator, entries: []const Entry) !void {
    if (entries.len == 0) return;
    // Borrowed slices: keys/bufs are owned temps freed after the atomic apply.
    var writes: std.ArrayList(kv_mod.Write) = .empty;
    defer writes.deinit(gpa);
    var keys: std.ArrayList([]u8) = .empty;
    defer {
        for (keys.items) |k| gpa.free(k);
        keys.deinit(gpa);
    }
    var vals: std.ArrayList([]u8) = .empty;
    defer {
        for (vals.items) |buf| gpa.free(buf);
        vals.deinit(gpa);
    }
    for (entries) |*e| {
        const k = try logKey(gpa, e.index);
        errdefer gpa.free(k);
        try keys.append(gpa, k);
        const buf = try encodeLogValue(gpa, e);
        errdefer gpa.free(buf);
        try vals.append(gpa, buf);
        try writes.append(gpa, .{ .key = k, .value = vals.items[vals.items.len - 1] });
    }
    try store.apply(writes.items);
}

/// Delete persisted log entries in [from_incl, to_incl] (no-op if empty).
pub fn deleteLogRange(store: KvStore, gpa: std.mem.Allocator, from_incl: Index, to_incl: Index) !void {
    if (to_incl < from_incl) return;
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    var writes: std.ArrayList(kv_mod.Write) = .empty;
    defer writes.deinit(gpa);
    for (kvs) |*kv| {
        // Strict: this prefix is our own namespace, so an unparseable key
        // can only mean corruption — skipping it would silently diverge the
        // log (delete the wrong range, load a shifted suffix).
        const idx = parseLogIndex(kv.key) orelse return error.Corruption;
        if (idx >= from_incl and idx <= to_incl) {
            try writes.append(gpa, .{ .key = kv.key, .value = null });
        }
    }
    if (writes.items.len > 0) try store.apply(writes.items);
}

/// Load persisted entries with index >= `from`, in ascending order
/// (`scan` already returns ascending order).
pub fn loadLogEntries(store: KvStore, allocator: std.mem.Allocator, from: Index) !std.ArrayList(Entry) {
    var out: std.ArrayList(Entry) = .empty;
    errdefer {
        for (out.items) |*e| e.deinit(allocator);
        out.deinit(allocator);
    }
    const log_prefix = try metaKey(allocator, "log/");
    defer allocator.free(log_prefix);
    const kvs = try store.scan(allocator, log_prefix);
    defer kv_mod.freeKVs(allocator, kvs);
    for (kvs) |*kv| {
        const idx = parseLogIndex(kv.key) orelse return error.Corruption;
        if (idx < from) continue;
        var e = try decodeLogValue(allocator, idx, kv.value);
        errdefer e.deinit(allocator);
        try out.append(allocator, e);
    }
    return out;
}

/// Highest persisted log index (0 when the log is empty).
/// Linear scan over the log prefix: Raft metadata is small (bounded log +
/// snapshots truncate it), so this stays cheap; the DB adapter could
/// seekToLast in O(log n), but the interface keeps one ascending-scan
/// primitive so fakes stay trivially correct.
pub fn loadLastIndex(store: KvStore, gpa: std.mem.Allocator) !Index {
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    if (kvs.len == 0) return 0;
    return parseLogIndex(kvs[kvs.len - 1].key) orelse return error.Corruption;
}

/// Persist the commit index + term (best-effort durable; recoverable via quorum).
pub fn saveCommit(store: KvStore, gpa: std.mem.Allocator, index: Index, term: Term) !void {
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    var v: [16]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], index, .little);
    std.mem.writeInt(u64, v[8..16], term, .little);
    try store.put(k, &v);
}

/// Load the commit point; absent reads as zero.
pub fn loadCommit(store: KvStore, gpa: std.mem.Allocator) !struct { index: Index, term: Term } {
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return .{ .index = 0, .term = 0 };
    defer gpa.free(v);
    if (v.len != 16) return error.Corruption;
    return .{
        .index = std.mem.readInt(u64, v[0..8], .little),
        .term = std.mem.readInt(u64, v[8..16], .little),
    };
}

/// Persist a snapshot (overwrites any previous one).
/// Encode a voter list (owned): count uvarint ++ per voter {id u64 LE,
/// addrlen uvarint, addr}. Shared by the voters key and snapshot images.
pub fn encodeVoters(gpa: std.mem.Allocator, voters: []const types.Voter) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try encodeUvarint(&out, gpa, voters.len);
    for (voters) |*v| {
        if (v.id == 0) return error.Corruption;
        if (v.addr.len > types.max_conf_addr) return error.Corruption;
        var ib: [8]u8 = undefined;
        std.mem.writeInt(u64, &ib, v.id, .little);
        try out.appendSlice(gpa, &ib);
        try encodeUvarint(&out, gpa, v.addr.len);
        try out.appendSlice(gpa, v.addr);
    }
    return out.toOwnedSlice(gpa);
}

/// Decode a voter list (owned) with full validation. `max_voters` bounds
/// allocation (membership sanity, not a protocol limit on honest peers).
pub fn decodeVoters(gpa: std.mem.Allocator, buf: []const u8, pos: *usize, max_voters: usize) ![]types.Voter {
    const n = try decodeUvarintAt(buf, pos);
    if (n > max_voters) return error.Corruption;
    var out: std.ArrayList(types.Voter) = .empty;
    errdefer {
        for (out.items) |*v| v.deinit(gpa);
        out.deinit(gpa);
    }
    var i: usize = 0;
    while (i < n) : (i += 1) {
        if (pos.* + 8 > buf.len) return error.Corruption;
        const id = std.mem.readInt(u64, buf[pos.*..][0..8], .little);
        pos.* += 8;
        if (id == 0) return error.Corruption;
        const al = try decodeUvarintAt(buf, pos);
        if (al > types.max_conf_addr) return error.Corruption;
        const ab = try checkedSliceAt(buf, pos, al);
        const addr = try gpa.dupe(u8, ab);
        errdefer gpa.free(addr);
        try out.append(gpa, .{ .id = id, .addr = addr });
    }
    return out.toOwnedSlice(gpa);
}

/// Free a voter slice produced by `decodeVoters`/`loadVoters`.
/// Why: decoded voters own their address bytes; centralizing release avoids
/// mismatched frees between persist and node helpers.
/// Contract: `voters` must be a persist-owned slice; after call invalid.
/// Never fails. Interaction: counterpart to `encodeVoters`/`decodeVoters`.
pub fn freeVoters(gpa: std.mem.Allocator, voters: []types.Voter) void {
    for (voters) |*v| v.deinit(gpa);
    gpa.free(voters);
}

/// Current voter set + the log index that produced it, persisted on every
/// conf apply (cheap: changes are rare). Absent = pre-membership cluster:
/// the opener falls back to its static peer argument.
pub const VotersState = struct {
    /// Log index that produced this voter set (0 = initial/static).
    voters_index: Index,
    /// Owned voter list including self.
    voters: []types.Voter,
};

/// Persist the voter set (overwrites). Atomic single-key write.
pub fn saveVoters(store: KvStore, gpa: std.mem.Allocator, voters_index: Index, voters: []const types.Voter) !void {
    const k = try metaKey(gpa, "voters");
    defer gpa.free(k);
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var hb: [8]u8 = undefined;
    std.mem.writeInt(u64, &hb, voters_index, .little);
    try buf.appendSlice(gpa, &hb);
    const enc = try encodeVoters(gpa, voters);
    defer gpa.free(enc);
    try buf.appendSlice(gpa, enc);
    try store.put(k, buf.items);
}

/// Load the voter set, or null when never persisted.
pub fn loadVoters(store: KvStore, gpa: std.mem.Allocator) !?VotersState {
    const k = try metaKey(gpa, "voters");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return null;
    defer gpa.free(v);
    if (v.len < 8) return error.Corruption;
    const voters_index = std.mem.readInt(u64, v[0..8], .little);
    var pos: usize = 8;
    const voters = try decodeVoters(gpa, v, &pos, 4096);
    errdefer freeVoters(gpa, voters);
    if (pos != v.len) return error.Corruption;
    return .{ .voters_index = voters_index, .voters = voters };
}

/// Persist a snapshot (last_index/term, data, voters, voters_index) under
/// the `snap` key, overwriting any prior snapshot.
/// Why: snapshots let a lagging follower catch up in one shot and bound log
/// growth; persisting atomically (single key) keeps crash recovery simple.
/// Contract: overwrites existing snapshot; returns error on store failure.
/// The data slice and voters are borrowed (not freed).
/// Interaction: counterpart to `loadSnapshot`; consumed by Node snapshot
/// install/serve paths and cluster restart recovery.
pub fn saveSnapshot(store: KvStore, gpa: std.mem.Allocator, snap: *const Snapshot) !void {
    const k = try metaKey(gpa, "snap");
    defer gpa.free(k);
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var hb: [24]u8 = undefined;
    std.mem.writeInt(u64, hb[0..8], snap.last_index, .little);
    std.mem.writeInt(u64, hb[8..16], snap.last_term, .little);
    std.mem.writeInt(u64, hb[16..24], @as(u64, snap.data.len), .little);
    try buf.appendSlice(gpa, &hb);
    try buf.appendSlice(gpa, snap.data);
    // Voter section rides last (absent in pre-membership images, which
    // decode with empty voters — backward compatible by construction,
    // same discipline as the old index-section rule).
    const venc = try encodeVoters(gpa, snap.voters);
    defer gpa.free(venc);
    try buf.appendSlice(gpa, venc);
    var vb: [8]u8 = undefined;
    std.mem.writeInt(u64, &vb, snap.voters_index, .little);
    try buf.appendSlice(gpa, &vb);
    try store.put(k, buf.items);
}

/// Load the snapshot, or null when none was taken.
pub fn loadSnapshot(store: KvStore, allocator: std.mem.Allocator) !?Snapshot {
    const gpa = allocator;
    const k = try metaKey(gpa, "snap");
    defer gpa.free(k);
    const v = (try store.get(gpa, k)) orelse return null;
    defer gpa.free(v);
    if (v.len < 24) return error.Corruption;
    const len: usize = @intCast(std.mem.readInt(u64, v[16..24], .little));
    if (v.len < 24 + len) return error.Corruption;
    var pos: usize = 24 + len;
    var voters: []types.Voter = &.{};
    var voters_index: Index = 0;
    if (pos < v.len) {
        voters = try decodeVoters(gpa, v, &pos, 4096);
        errdefer freeVoters(gpa, voters);
        if (pos + 8 > v.len) return error.Corruption;
        voters_index = std.mem.readInt(u64, v[pos..][0..8], .little);
        pos += 8;
    }
    if (pos != v.len) return error.Corruption;
    return .{
        .last_index = std.mem.readInt(u64, v[0..8], .little),
        .last_term = std.mem.readInt(u64, v[8..16], .little),
        .data = try gpa.dupe(u8, v[24 .. 24 + len]),
        .voters = voters,
        .voters_index = voters_index,
    };
}

test "hard state roundtrip" {
    // Memory fake: persistence logic needs no disk (the DB adapter path is
    // covered in kv.zig; cluster tests cover the integrated stack).
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    try std.testing.expectEqualDeep(HardState{}, try loadHardState(store, gpa));
    try saveHardState(store, gpa, 7, 3);
    try std.testing.expectEqualDeep(HardState{ .term = 7, .voted_for = 3 }, try loadHardState(store, gpa));
    try saveHardState(store, gpa, 8, null);
    try std.testing.expectEqualDeep(HardState{ .term = 8, .voted_for = null }, try loadHardState(store, gpa));
}

test "log entries roundtrip with truncation" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    var e1 = Entry{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "a") };
    defer e1.deinit(gpa);
    var e2 = Entry{ .index = 2, .term = 1, .command = null };
    defer e2.deinit(gpa);
    var e3 = Entry{ .index = 3, .term = 2, .command = try gpa.dupe(u8, "b") };
    defer e3.deinit(gpa);
    try writeLogEntries(store, gpa, &[_]Entry{ e1, e2, e3 });
    try std.testing.expectEqual(@as(Index, 3), try loadLastIndex(store, gpa));
    var loaded = try loadLogEntries(store, gpa, 2);
    defer {
        for (loaded.items) |*e| e.deinit(gpa);
        loaded.deinit(gpa);
    }
    try std.testing.expectEqual(@as(usize, 2), loaded.items.len);
    try std.testing.expect(loaded.items[0].command == null);
    try std.testing.expectEqualStrings("b", loaded.items[1].command.?);
    try deleteLogRange(store, gpa, 3, 3);
    try std.testing.expectEqual(@as(Index, 2), try loadLastIndex(store, gpa));
    try saveCommit(store, gpa, 2, 1);
    const c = try loadCommit(store, gpa);
    try std.testing.expectEqual(@as(Index, 2), c.index);
    var snap = Snapshot{ .last_index = 2, .last_term = 1, .data = try gpa.dupe(u8, "snapdata") };
    defer snap.deinit(gpa);
    try saveSnapshot(store, gpa, &snap);
    var loaded_snap = (try loadSnapshot(store, gpa)).?;
    defer loaded_snap.deinit(gpa);
    try std.testing.expectEqualStrings("snapdata", loaded_snap.data);
}

test "voters state roundtrips and snapshots carry membership" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    try std.testing.expect((try loadVoters(store, gpa)) == null);
    const voters = [_]types.Voter{
        .{ .id = 2, .addr = try gpa.dupe(u8, "10.0.0.2:9001") },
        .{ .id = 5, .addr = try gpa.dupe(u8, "") },
    };
    defer for (@constCast(&voters)) |*v| v.deinit(gpa);
    try saveVoters(store, gpa, 42, &voters);
    const loaded = (try loadVoters(store, gpa)).?;
    defer freeVoters(gpa, loaded.voters);
    try std.testing.expectEqual(@as(Index, 42), loaded.voters_index);
    try std.testing.expectEqual(@as(usize, 2), loaded.voters.len);
    try std.testing.expectEqual(@as(types.NodeID, 2), loaded.voters[0].id);
    try std.testing.expectEqualStrings("10.0.0.2:9001", loaded.voters[0].addr);
    try std.testing.expectEqual(@as(types.NodeID, 5), loaded.voters[1].id);
    try std.testing.expectEqualStrings("", loaded.voters[1].addr);
    // Snapshot images: voters ride after the state; legacy images without
    // the section still decode (empty list, index 0).
    var snap = Snapshot{ .last_index = 9, .last_term = 3, .data = try gpa.dupe(u8, "img") };
    defer snap.deinit(gpa);
    snap.voters = blk: {
        const arr = try gpa.alloc(types.Voter, voters.len);
        var filled: usize = 0;
        errdefer {
            for (arr[0..filled]) |*v| v.deinit(gpa);
            gpa.free(arr);
        }
        for (&voters, 0..) |*v, i| {
            arr[i] = .{ .id = v.id, .addr = try gpa.dupe(u8, v.addr) };
            filled = i + 1;
        }
        break :blk arr;
    };
    snap.voters_index = 7;
    try saveSnapshot(store, gpa, &snap);
    var back = (try loadSnapshot(store, gpa)).?;
    defer back.deinit(gpa);
    try std.testing.expectEqual(@as(Index, 9), back.last_index);
    try std.testing.expectEqual(@as(Index, 7), back.voters_index);
    try std.testing.expectEqual(@as(usize, 2), back.voters.len);
    try std.testing.expectEqualStrings("10.0.0.2:9001", back.voters[0].addr);
    // Legacy image (no voter section) decodes as empty.
    try store.put("\x00__raft__/snap", "\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00x");
    var legacy = (try loadSnapshot(store, gpa)).?;
    defer legacy.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), legacy.voters.len);
    try std.testing.expectEqual(@as(Index, 0), legacy.voters_index);
}

test "malformed log keys fail loudly, never silently skipped" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const store = mem.store();
    // A key under our own log prefix that doesn't parse: only corruption
    // (or version skew) can put it there.
    try store.put("\x00__raft__/log/not-an-index", "junk");
    try std.testing.expectError(error.Corruption, loadLogEntries(store, gpa, 0));
    try std.testing.expectError(error.Corruption, loadLastIndex(store, gpa));
    try std.testing.expectError(error.Corruption, deleteLogRange(store, gpa, 0, 99));
}
