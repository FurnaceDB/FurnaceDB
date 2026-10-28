//! Raft core scalar types (toydb `raft` module analogue).
//! 比喻：这些类型是 Raft 的“字母表”——整套协议只认这几个编号,
//! 就像国际象棋只认王后/车/象,规则复杂但棋子种类极少。
//!
//! # 为什么把类型抽成一个叶子模块
//!
//! `raft_types` 不依赖任何其他 Raft 模块 (只依赖 std),所以消息、日志、
//! 持久化、状态机四者都能引用它而不会形成循环。把“编号/枚举/布局”
//! 集中在一处,是为了让 wire 编解码、持久化编解码、内存结构三处
//! 对“ConfChange 长什么样”有唯一真相来源;分散的话,任一处改动都会
//! 悄悄让另一处解码出垃圾。
//!
//! # 明确不做
//!
//! * 不包含任何运行时状态或 I/O——纯数据定义,可被任意层复用。
//! * 不做版本协商:版本断点 (v1->v2) 在 `raft_codec` 与持久化层处理,
//!   这里只定义当前版本的形状。
//! * 不校验“业务语义” (例如地址是否可拨号):只校验 consensus 必需的
//!   不变量 (非零 node、add 必须带地址、remove 必须不带地址)。
//!
//! # 不变量
//!
//! * NodeID 0 永远不是真实节点,只作 `reply_to` 的本地客户端哨兵。
//! * Term 0 表示“选举前”(pre-vote),真实任期从 1 开始。
//! * Index 0 表示“无条目 / null index”,真实日志位置从 1 开始。
//! * Entry 的三种载荷 (noop / command / conf) 互斥,由 `validate` 在
//!   append/decode 边界强制;运行时绝不允许 both-arms-set。
//! * ConfChange 单步 (etcd 风格):一次只改一个 voter,并发多数派
//!   才不会选出两个 leader。
//!
//! # ConfChange 物理布局 (偏移/字节宽, wire 与 persist 共用)
//!
//!    +--------+----------+-----------------+-----------------+
//!    | op     | node     | addrlen (varint)| addr (addrlen)  |
//!    | 1 B    | 8 B LE   | 1~10 B          | addrlen B       |
//!    +--------+----------+-----------------+-----------------+
//!    0        1          9                 9+varint  ... EOF
//!
//!    op: 1 = add, 2 = remove. add 要求 addr 非空且 <= 256 字节;
//!    remove 要求 addr 为空。node == 0 永远非法。
//!
//! # Entry 物理布局 (内存; wire/persist 各有 framing,见对应模块)
//!
//!    Entry { index: u64, term: u64, command: ?[]u8, conf: ?ConfChange }
//!    载荷三选一: command==null && conf==null => noop (leader 选举标记);
//!                command!=null            => 已复制的客户端 op;
//!                conf!=null               => 成员变更 (command 必为 null)。

const std = @import("std");

/// Address of a cluster member (`1..=cluster_size`).
pub const NodeID = u64;

/// Reserved pseudo-ID meaning "the local test client", used as `reply_to`
/// for client requests injected directly into a node.
pub const local_client: NodeID = 0;

/// Monotonic term number (`0` = pre-vote).
pub const Term = u64;

/// 1-based log position (`0` = "no entry / null index").
pub const Index = u64;

/// Read-index sequence number for linearizable reads.
pub const ReadSequence = u64;

/// Client request identifier assigned by the harness (toydb uses UUIDs;
/// a cluster-wide counter is enough for deterministic simulation).
pub const RequestID = u64;

/// Membership-change operation: exactly one voter per entry (etcd-style
/// single-step; overlapping changes are rejected at propose time because
/// concurrent majorities can elect two leaders).
pub const ConfOp = enum(u8) {
    add = 1,
    remove = 2,
};

/// Maximum address bytes in a conf change (operator-provided "ip:port"
/// text, opaque to consensus; the transport validates parseability).
/// Caps log bloat from a malicious/buggy leader stuffing addresses.
pub const max_conf_addr: usize = 256;

/// One membership change (owned addr). Serialized forms (wire has=2,
/// persist magic row) share this layout: op u8 ++ node u64 LE ++
/// addrlen uvarint ++ addr. Strict on both ends: add requires a non-empty
/// address, remove requires an empty one, node 0 is never valid.
pub const ConfChange = struct {
    op: ConfOp,
    node: NodeID,
    addr: []u8, // owned; meaningful (non-empty) only for add

    /// Free owned addr and poison self.
    pub fn deinit(self: *ConfChange, allocator: std.mem.Allocator) void {
        allocator.free(self.addr);
        self.* = undefined;
    }

    /// Deep copy (owned addr).
    pub fn clone(self: *const ConfChange, allocator: std.mem.Allocator) !ConfChange {
        return .{ .op = self.op, .node = self.node, .addr = try allocator.dupe(u8, self.addr) };
    }

    /// Owned encoded bytes (for wire/persist payloads).
    pub fn encode(self: *const ConfChange, allocator: std.mem.Allocator) ![]u8 {
        if (self.node == 0) return error.Corruption;
        if (self.addr.len > max_conf_addr) return error.Corruption;
        if (self.op == .add and self.addr.len == 0) return error.Corruption;
        if (self.op == .remove and self.addr.len != 0) return error.Corruption;
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        try out.append(allocator, @intFromEnum(self.op));
        var nb: [8]u8 = undefined;
        std.mem.writeInt(u64, &nb, self.node, .little);
        try out.appendSlice(allocator, &nb);
        // uvarint writer (no util import in this leaf module).
        var n = self.addr.len;
        while (n >= 0x80) {
            try out.append(allocator, @as(u8, @truncate(n & 0x7f)) | 0x80);
            n >>= 7;
        }
        try out.append(allocator, @truncate(n));
        try out.appendSlice(allocator, self.addr);
        return out.toOwnedSlice(allocator);
    }

    /// Decode + validate into an owned value.
    pub fn decode(allocator: std.mem.Allocator, buf: []const u8) !ConfChange {
        if (buf.len < 10) return error.Corruption;
        const op: ConfOp = std.enums.fromInt(ConfOp, buf[0]) orelse return error.Corruption;
        const node = std.mem.readInt(u64, buf[1..9], .little);
        if (node == 0) return error.Corruption;
        var pos: usize = 9;
        var alen: usize = 0;
        var shift: u5 = 0;
        while (true) {
            if (pos >= buf.len) return error.Corruption;
            const b = buf[pos];
            pos += 1;
            alen |= @as(usize, b & 0x7f) << shift;
            if (b < 0x80) break;
            if (shift == 28) return error.Corruption;
            shift += 7;
        }
        if (alen > max_conf_addr) return error.Corruption;
        if (pos + alen != buf.len) return error.Corruption;
        if (op == .add and alen == 0) return error.Corruption;
        if (op == .remove and alen != 0) return error.Corruption;
        return .{ .op = op, .node = node, .addr = try allocator.dupe(u8, buf[pos..]) };
    }
};

/// One voting member + its dial address (owned addr, opaque to consensus).
pub const Voter = struct {
    id: NodeID,
    addr: []u8, // owned; empty in the simulator (in-process delivery)

    /// Free owned addr and poison self.
    pub fn deinit(self: *Voter, allocator: std.mem.Allocator) void {
        allocator.free(self.addr);
        self.* = undefined;
    }
};

/// Reserved first byte for client-submitted commands. The persisted Raft
/// log uses this prefix for internal records (membership changes); a
/// client command starting with it would be misread after a restart, so
/// `Node.appendAndReplicate` rejects such commands loudly at admission.
/// Never valid in user traffic (the KV codecs emit leading kinds 0/1/2).
pub const reserved_cmd_byte: u8 = 0xFF;

/// One replicated log entry. Exactly one payload arm is set: noop (both
/// null), op (command), or membership change (conf). The `conf` default
/// keeps every existing constructor compiling; validation (`validate`)
/// runs at append/decode boundaries so no invalid combination travels.
pub const Entry = struct {
    index: Index,
    term: Term,
    command: ?[]u8, // owned; null = noop (when conf is also null)
    conf: ?ConfChange = null, // owned; set = membership change

    /// Both-arms-set is a bug (noop/op/conf are exclusive); runs at
    /// append/decode boundaries so no invalid combination travels.
    /// (Empty-but-present commands keep their legacy meaning: they flow
    /// to the state machine, which rejects them loudly.)
    pub fn validate(self: *const Entry) !void {
        if (self.command != null and self.conf != null) return error.Corruption;
    }

    /// Deep copy.
    pub fn clone(self: *const Entry, allocator: std.mem.Allocator) !Entry {
        return .{
            .index = self.index,
            .term = self.term,
            .command = if (self.command) |c| try allocator.dupe(u8, c) else null,
            .conf = if (self.conf) |*cf| try cf.clone(allocator) else null,
        };
    }

    /// Free owned command/conf and poison self.
    pub fn deinit(self: *Entry, allocator: std.mem.Allocator) void {
        if (self.command) |c| allocator.free(c);
        if (self.conf) |*cf| cf.deinit(allocator);
        self.* = undefined;
    }

    /// True for membership-change entries.
    pub fn isConf(self: *const Entry) bool {
        return self.conf != null;
    }
};

test "entry clone roundtrip" {
    const gpa = std.testing.allocator;
    var e = Entry{ .index = 7, .term = 3, .command = try gpa.dupe(u8, "op") };
    defer e.deinit(gpa);
    var c = try e.clone(gpa);
    defer c.deinit(gpa);
    try std.testing.expectEqual(@as(Index, 7), c.index);
    try std.testing.expectEqual(@as(Term, 3), c.term);
    try std.testing.expectEqualStrings("op", c.command.?);
    var n = Entry{ .index = 1, .term = 1, .command = null };
    defer n.deinit(gpa);
    var n2 = try n.clone(gpa);
    defer n2.deinit(gpa);
    try std.testing.expect(n2.command == null);
}

test "conf change codec roundtrips with validation" {
    const gpa = std.testing.allocator;
    var c = ConfChange{ .op = .add, .node = 4, .addr = try gpa.dupe(u8, "127.0.0.1:9004") };
    defer c.deinit(gpa);
    const enc = try c.encode(gpa);
    defer gpa.free(enc);
    var back = try ConfChange.decode(gpa, enc);
    defer back.deinit(gpa);
    try std.testing.expectEqual(ConfOp.add, back.op);
    try std.testing.expectEqual(@as(NodeID, 4), back.node);
    try std.testing.expectEqualStrings("127.0.0.1:9004", back.addr);
    // Empty addr on add, nonempty on remove, node 0: all corruption.
    var bad_add = ConfChange{ .op = .add, .node = 1, .addr = try gpa.dupe(u8, "") };
    defer bad_add.deinit(gpa);
    try std.testing.expectError(error.Corruption, bad_add.encode(gpa));
    for ([_][]const u8{ &.{}, &.{1}, &.{ 9, 1, 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0 } }) |t| {
        try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, t));
    }
    // Truncated address and trailing garbage both fail closed.
    const trunc = [_]u8{ 1, 2, 0, 0, 0, 0, 0, 0, 0, 5, 'a', 'b' };
    try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, &trunc));
    const trailing = try std.mem.concat(gpa, u8, &.{ enc, "zz" });
    defer gpa.free(trailing);
    try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, trailing));
    // Entry arms are exclusive.
    var both = Entry{ .index = 1, .term = 1, .command = try gpa.dupe(u8, "x"), .conf = .{ .op = .add, .node = 2, .addr = try gpa.dupe(u8, "a") } };
    defer both.deinit(gpa);
    try std.testing.expectError(error.Corruption, both.validate());
    var ok = Entry{ .index = 1, .term = 1, .command = null, .conf = .{ .op = .remove, .node = 2, .addr = try gpa.dupe(u8, "") } };
    defer ok.deinit(gpa);
    try ok.validate();
    var kc = try ok.clone(gpa);
    defer kc.deinit(gpa);
    try std.testing.expectEqual(ConfOp.remove, kc.conf.?.op);
}
