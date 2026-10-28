//! Raft 基于 furnace DB 的持久化状态（toydb `raft/log.rs` 存储半边）。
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
//! HS -> HardState (17 B)
//! commit -> Commit (16 B)
//! log/00000000000000000001 -> LogEntry (>= 8 B)
//!      ...
//! 快照 -> Snapshot (>= 24 B + voter 部分)
//! 选民 -> VotersState (>= 8 B)
//!      applied                  -> u64 (由 store.zig 管理,非本模块)
//!
//! # `hs` 物理布局 (17 字节)
//!
//!    +--------+--------+----------+
//! | term |投票 | voted_for|
//! | 8 B LE | 1 乙 | 8 B LE |
//!    +--------+--------+----------+
//! 0 8 9 17 (EOF)
//!
//!    voted==0 时 voted_for 仍写 0 (固定宽度,便于原地覆盖)。
//!
//! # `commit` 物理布局 (16 字节)
//!
//!    +----------+----------+
//! | index | term |
//! | 8 B LE | 8 B LE |
//!    +----------+----------+
//! 0 8 16 (EOF)
//!
//! # `log/<20-digit index>` 物理布局
//!
//!    +----------+-----------------------------+
//! | term |有效载荷|
//! | 8 B LE | 0 B (noop) / 原始 cmd / |
//! |          | 0xFF + conf 有效负载 |
//!    +----------+-----------------------------+
//! 0 8 EOF
//!
//!    payload 首字节 == 0xFF (conf_magic) 时,后续为 ConfChange 编码
//!    (op u8 + node u64 LE + addrlen uvarint + addr);否则整段 payload
//!    就是客户端命令字节 (可能为空 => noop)。
//!    key 中的 20 位 index 是该条目的逻辑 index。
//!
//! # `snap` 物理布局
//!
//!    +----------+----------+----------+----------+-------------+----------+
//! | last_idx | last_trm |数据连接 |数据|选民 enc | voters_i |
//! | 8 B LE | 8 B LE | 8 B LE |数据连接 |乌瓦林特... | 8 B LE |
//!    +----------+----------+----------+----------+-------------+----------+
//! 0 8 16 24 24+datalen ... EOF
//!
//!    voter section 在 data 之后可选 (旧镜像没有):count uvarint +
//!    per voter {id u64 LE, addrlen uvarint, addr};末尾 voters_index u64 LE。
//!    缺失时解码为 空 voters + voters_index=0 (向后兼容)。
//!
//! # `voters` 物理布局
//!
//!    +-------------+----------------+
//! | voters_idx | voter 部分 |
//! | 8 B LE |计数 + {id,addr}|
//!    +-------------+----------------+
//! 0 8 EOF
//!
//! 状态机的 applied index 与用户数据同处,但
//! 由 `store.zig` 管理,而非本模块。

const std = @import("std");
const types = @import("raft_types.zig");
const kv_mod = @import("../kv/kv.zig");

/// 本地 uvarint 辅助（除 KvStore 接口与 std 外，本文件保持无依赖）。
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

/// 隔离 Raft 内部与用户数据的保留键前缀。
pub const prefix = "\x00__raft__/";

/// 快照元数据 + 不透明状态字节 + 截至 last_index 的成员表
/// （全部 owned）。voters 随行,因为安装此快照的 follower
/// 可能已压缩掉产生它们的 conf 条目——没有它就会永远保留
/// 陈旧配置（见 Node 安装路径）。
pub const Snapshot = struct {
    /// 折叠进此快照的最后日志 index（压缩点）。
    last_index: Index,
    /// `last_index` 的任期（条目本身消失后，AppendEntries 前缀匹配仍需要）。
    last_term: Term,
    /// 不透明的序列化状态机镜像（owned）。
    data: []u8,
    /// 截至 `last_index` 的 voter 集（owned）。随行,因为安装此
    /// 快照的 follower 可能已压缩掉 conf 条目。
    voters: []types.Voter = &.{},
    /// 产生 `voters` 的日志 index（0 = 初始/静态配置）。
    voters_index: Index = 0,

    /// 释放 owned data/voters 并 poison self。
    pub fn deinit(self: *Snapshot, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
        for (self.voters) |*v| v.deinit(allocator);
        allocator.free(self.voters);
        self.* = undefined;
    }
};

/// 硬状态：当前任期加上本轮投票。
pub const HardState = struct {
    /// 当前任期（单调；回复前必须持久化）。
    term: Term = 0,
    /// `term` 中投票给的节点（null 表示无/任期推进）。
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

/// 持久化任期 + 投票（总是同步，镜像 toydb 的无条件 flush）。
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

/// 加载硬状态；缺失键读作全新的 `{0, null}`。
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

/// 成员变更日志行的首 payload 字节魔数。合法 op 命令永远不以它开头
/// （KV codecs 发出的 leading kinds 为 0/1/2，且 raw 客户端命令在准入时
/// 被拒绝此前缀），因此旧行按字节原样解码，只有 conf 行走此路径。
pub const conf_magic: u8 = 0xFF;

/// 编码一条日志值：term ++ payload，payload 为 空（noop）、
/// 原始 command 字节（op，旧布局）或 magic ++ conf payload。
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

/// 把一条日志值解码为 owned 条目（index 由 key 提供）。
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

/// 持久化一条日志条目（term + command；空 command = noop）。
pub fn writeLogEntry(store: KvStore, gpa: std.mem.Allocator, entry: *const Entry) !void {
    const k = try logKey(gpa, entry.index);
    defer gpa.free(k);
    const buf = try encodeLogValue(gpa, entry);
    defer gpa.free(buf);
    try store.put(k, buf);
}

/// 原子地持久化一段连续条目范围。
pub fn writeLogEntries(store: KvStore, gpa: std.mem.Allocator, entries: []const Entry) !void {
    if (entries.len == 0) return;
    // 借用的 slices：keys/bufs 是 apply 后释放的 owned 临时值。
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

/// 删除持久化的日志条目 [from_incl, to_incl]（空范围 no-op）。
pub fn deleteLogRange(store: KvStore, gpa: std.mem.Allocator, from_incl: Index, to_incl: Index) !void {
    if (to_incl < from_incl) return;
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    var writes: std.ArrayList(kv_mod.Write) = .empty;
    defer writes.deinit(gpa);
    for (kvs) |*kv| {
        // 严格：此前缀是我们的命名空间，不可解析的 key 只能意味着 corruption ——
        // 跳过它会静默地让日志 diverge（删错范围、加载错位的后缀）。
        const idx = parseLogIndex(kv.key) orelse return error.Corruption;
        if (idx >= from_incl and idx <= to_incl) {
            try writes.append(gpa, .{ .key = kv.key, .value = null });
        }
    }
    if (writes.items.len > 0) try store.apply(writes.items);
}

/// 加载 index >= `from` 的持久化条目，升序（`scan` 已返回升序）。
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

/// 最高持久化日志 index（日志空时为 0）。
/// 对日志前缀线性扫描：Raft 元数据很小（bounded log +
/// 快照截断），因此保持便宜；DB adapter 可以
/// O(log n) seekToLast，但接口只保留一个升序扫描
/// 原语，以便 fake 也平凡正确。
pub fn loadLastIndex(store: KvStore, gpa: std.mem.Allocator) !Index {
    const log_prefix = try metaKey(gpa, "log/");
    defer gpa.free(log_prefix);
    const kvs = try store.scan(gpa, log_prefix);
    defer kv_mod.freeKVs(gpa, kvs);
    if (kvs.len == 0) return 0;
    return parseLogIndex(kvs[kvs.len - 1].key) orelse return error.Corruption;
}

/// 持久化 commit index + term（尽力 durable；可通过 quorum 恢复）。
pub fn saveCommit(store: KvStore, gpa: std.mem.Allocator, index: Index, term: Term) !void {
    const k = try metaKey(gpa, "commit");
    defer gpa.free(k);
    var v: [16]u8 = undefined;
    std.mem.writeInt(u64, v[0..8], index, .little);
    std.mem.writeInt(u64, v[8..16], term, .little);
    try store.put(k, &v);
}

/// 加载 commit 点；缺失读作 0。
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

/// 持久化快照（覆盖任意先前快照）。
/// 编码 voter 列表（owned）：count uvarint ++ per voter {id u64 LE,
/// addrlen uvarint, addr}。snapshot 镜像与 voters 键共享。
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

/// 解码 voter 列表（owned）并完整校验。`max_voters` 限制分配
/// （成员健全性，而非对诚实 peer 的协议限制）。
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

/// 释放 `decodeVoters`/`loadVoters` 产生的 voter slice。
/// 原因：解码出的 voters 拥有其地址字节；集中释放避免 persist
/// 与 node 辅助之间不匹配的 free。
/// 契约：`voters` 必须是 persist 拥有的 slice；调用后失效。
/// 永不失败。交互：`encodeVoters`/`decodeVoters` 的对应物。
pub fn freeVoters(gpa: std.mem.Allocator, voters: []types.Voter) void {
    for (voters) |*v| v.deinit(gpa);
    gpa.free(voters);
}

/// 当前 voter 集 + 产生它的日志 index，每次 conf apply 时持久化
/// （便宜：变更稀少）。缺失 = pre-membership 集群：
/// opener 回退到其静态 peer 参数。
pub const VotersState = struct {
    /// 产生此 voter 集的日志 index（0 = 初始/静态）。
    voters_index: Index,
    /// owned voter 列表，含 self。
    voters: []types.Voter,
};

/// 持久化 voter 集（覆盖）。原子单键写。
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

/// 加载 voter 集，从未持久化时为 null。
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

/// 持久化快照（last_index/term、data、voters、voters_index）到
/// `snap` 键，覆盖任意先前快照。
/// 原因：快照让落后 follower 一次追上并限制日志增长；
/// 原子持久化（单键）让崩溃恢复保持简单。
/// 契约：覆盖已有快照；store 失败时返回错误。
/// data slice 与 voters 为借用（不释放）。
/// 交互：`loadSnapshot` 的对应物；被 Node 快照
/// 安装/服务路径与集群重启恢复消费。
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
    // Voter section 排最后（pre-membership 镜像中不存在，
    // 解码为空 voters —— 构造上向后兼容，
    // 与旧 index-section 规则相同的纪律）。
    const venc = try encodeVoters(gpa, snap.voters);
    defer gpa.free(venc);
    try buf.appendSlice(gpa, venc);
    var vb: [8]u8 = undefined;
    std.mem.writeInt(u64, &vb, snap.voters_index, .little);
    try buf.appendSlice(gpa, &vb);
    try store.put(k, buf.items);
}

/// 加载快照，未取过则 null。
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
    // 内存 fake：持久化逻辑不需要磁盘（DB adapter 路径
    // 在 kv.zig 覆盖；集群测试覆盖集成栈）。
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
    // 快照镜像：voters 排在 state 之后；旧镜像无此 section 仍可解码（空列表，index 0）。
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
    // 旧镜像（无 voter section）解码为空。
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
    // 我们自己 log 前缀下的 key 无法解析：只有 corruption
    // （或版本偏差）才会把它放进去。
    try store.put("\x00__raft__/log/not-an-index", "junk");
    try std.testing.expectError(error.Corruption, loadLogEntries(store, gpa, 0));
    try std.testing.expectError(error.Corruption, loadLastIndex(store, gpa));
    try std.testing.expectError(error.Corruption, deleteLogRange(store, gpa, 0, 99));
}
