//! Raft 核心标量类型（toydb `raft` 模块对应物）。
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
//! |操作| node |地址长度（变体）|地址（地址长度）|
//! | 1 乙 | 8 B LE | 1~10乙 |地址长度 B |
//!    +--------+----------+-----------------+-----------------+
//! 0 1 9 9+varint ... EOF
//!
//!    op: 1 = add, 2 = remove. add 要求 addr 非空且 <= 256 字节;
//!    remove 要求 addr 为空。node == 0 永远非法。
//!
//! # Entry 物理布局 (内存; wire/persist 各有 framing,见对应模块)
//!
//! 条目 { index: u64, term: u64, 命令: ?[]u8, conf: ?ConfChange }
//!    载荷三选一: command==null && conf==null => noop (leader 选举标记);
//!                command!=null            => 已复制的客户端 op;
//!                conf!=null               => 成员变更 (command 必为 null)。

const std = @import("std");

/// 集群成员地址（`1..=cluster_size`）。
pub const NodeID = u64;

/// 保留的伪 ID，表示“本地测试客户端”，用作直接注入节点的客户端请求的 `reply_to`。
pub const local_client: NodeID = 0;

/// 单调递增的任期号（`0` = pre-vote）。
pub const Term = u64;

/// 1-based 日志位置（`0` = “无条目 / null index”）。
pub const Index = u64;

/// 线性化读取的读索引序列号。
pub const ReadSequence = u64;

/// 由 harness 分配的客户端请求标识符（toydb 使用 UUID；
/// 对确定性仿真而言，集群级计数器已足够）。
pub const RequestID = u64;

/// 成员变更操作：每个条目恰好一个 voter（etcd 风格
/// 单步；重叠变更在 propose 时被拒绝，因为
/// 并发多数派可能选出两个 leader）。
pub const ConfOp = enum(u8) {
    add = 1,
    remove = 2,
};

/// conf change 中地址的最大字节数（操作员提供的 "ip:port"
/// 文本，对 consensus 不透明；传输层校验可解析性）。
/// 限制恶意/有 bug 的 leader 塞地址导致的日志膨胀。
pub const max_conf_addr: usize = 256;

/// 一次成员变更（owned addr）。序列化形式（wire has=2，
/// persist magic row）共享此布局：op u8 ++ node u64 LE ++
/// addrlen uvarint ++ addr。两端严格：add 要求非空地址，
/// remove 要求空地址，node 0 永不合法。
pub const ConfChange = struct {
    op: ConfOp,
    node: NodeID,
    addr: []u8, // owned; 仅 add 时有意义（非空）

    /// 释放 owned addr 并 poison self。
    pub fn deinit(self: *ConfChange, allocator: std.mem.Allocator) void {
        allocator.free(self.addr);
        self.* = undefined;
    }

    /// 深拷贝（owned addr）。
    pub fn clone(self: *const ConfChange, allocator: std.mem.Allocator) !ConfChange {
        return .{ .op = self.op, .node = self.node, .addr = try allocator.dupe(u8, self.addr) };
    }

    /// owned 的编码字节（用于 wire/persist 载荷）。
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
        // uvarint writer（本叶子模块无 util 导入）。
        var n = self.addr.len;
        while (n >= 0x80) {
            try out.append(allocator, @as(u8, @truncate(n & 0x7f)) | 0x80);
            n >>= 7;
        }
        try out.append(allocator, @truncate(n));
        try out.appendSlice(allocator, self.addr);
        return out.toOwnedSlice(allocator);
    }

    /// 解码 + 校验为 owned 值。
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

/// 一个投票成员及其拨号地址（owned addr，对 consensus 不透明）。
pub const Voter = struct {
    id: NodeID,
    addr: []u8, // owned; 模拟器中为空（进程内投递）

    /// 释放 owned addr 并 poison self。
    pub fn deinit(self: *Voter, allocator: std.mem.Allocator) void {
        allocator.free(self.addr);
        self.* = undefined;
    }
};

/// 客户端提交命令保留的首字节。持久化的 Raft
/// 日志用此前缀表示内部记录（成员变更）；若客户端命令
/// 以此前缀开头，重启后会被误读，因此 `Node.appendAndReplicate`
/// 在准入时大声拒绝此类命令。
/// 用户流量中永远不合法（KV codecs 发出的 leading kinds 为 0/1/2）。
pub const reserved_cmd_byte: u8 = 0xFF;

/// 一条复制日志条目。恰好一个载荷分支被设置：noop（两者
/// 皆 null）、op（command）或成员变更（conf）。`conf` 默认值
/// 使所有现有构造器都能编译；校验（`validate`）
/// 在 append/decode 边界运行，因此不会有非法组合传播。
pub const Entry = struct {
    index: Index,
    term: Term,
    command: ?[]u8, // owned; null = noop（conf 也为 null 时）
    conf: ?ConfChange = null, // owned; 设置 = 成员变更

    /// both-arms-set 是 bug（noop/op/conf 互斥）；在
    /// append/decode 边界运行，因此不会有非法组合传播。
    /// （空但存在的 command 保留其旧语义：它们流向
    /// 状态机，状态机大声拒绝它们。）
    pub fn validate(self: *const Entry) !void {
        if (self.command != null and self.conf != null) return error.Corruption;
    }

    /// 深拷贝。
    pub fn clone(self: *const Entry, allocator: std.mem.Allocator) !Entry {
        return .{
            .index = self.index,
            .term = self.term,
            .command = if (self.command) |c| try allocator.dupe(u8, c) else null,
            .conf = if (self.conf) |*cf| try cf.clone(allocator) else null,
        };
    }

    /// 释放 owned command/conf 并 poison self。
    pub fn deinit(self: *Entry, allocator: std.mem.Allocator) void {
        if (self.command) |c| allocator.free(c);
        if (self.conf) |*cf| cf.deinit(allocator);
        self.* = undefined;
    }

    /// 是否为成员变更条目。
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
    // add 时空地址、remove 时非空地址、node 0：全部 corruption。
    var bad_add = ConfChange{ .op = .add, .node = 1, .addr = try gpa.dupe(u8, "") };
    defer bad_add.deinit(gpa);
    try std.testing.expectError(error.Corruption, bad_add.encode(gpa));
    for ([_][]const u8{ &.{}, &.{1}, &.{ 9, 1, 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0 } }) |t| {
        try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, t));
    }
    // 截断的地址与尾部垃圾都会 fail closed。
    const trunc = [_]u8{ 1, 2, 0, 0, 0, 0, 0, 0, 0, 5, 'a', 'b' };
    try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, &trunc));
    const trailing = try std.mem.concat(gpa, u8, &.{ enc, "zz" });
    defer gpa.free(trailing);
    try std.testing.expectError(error.Corruption, ConfChange.decode(gpa, trailing));
    // Entry 的各分支互斥。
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
