//! Furnace-backed Raft 状态机（toydb `raft/state.rs` KV 测试状态机，
//! 本端口为生产级）：把复制来的 KV op 应用到 furnace DB。
//! 比喻：FurnaceStateMachine 是 Raft 与 furnace DB 之间的“翻译官”——
//! 把复制来的命令翻译成 KV 操作落盘,再把读请求翻译成查询; applied_index
//! 是它的“书签”,崩溃后按书签续读,永远不重复、不跳过。
//!
//! # 为什么状态机只认 KV op 而不是任意命令
//!
//! Raft 本身不关心命令语义,但本端口的生产状态机就是 furnace KV。
//! 把命令编码成极小的 KV op (set/del/get),让“复制什么”与“如何应用”
//! 解耦:同一套 Raft 可以承载别的状态机,只需换 apply/read 实现。
//! 空命令字节 = leader 选举 noop,因为 op 编码总是 >=1 字节,所以
//! “空”在 Raft 层有唯一含义,避免了“空命令是 delete 空键”这类歧义。
//!
//! # 为什么 applied_index 与 op 原子写
//!
//! 崩溃恢复时按 applied_index 重放;如果 applied_index 与数据写入
//! 不原子,恢复后可能出现“数据已写但书签未更新”(重复应用,幂等尚可)
//! 或“书签已更新但数据未写”(数据丢失)。把 applied_index 作为同一
//! apply 批的额外写,借助 DB 的原子批,保证两者同时落盘或同时不在。
//!
//! # 明确不做
//!
//! * 不做事务/多语句原子:每条命令是一次 apply;复杂事务由上层 (sql)
//!   拆成多条 Raft 命令或走 MVCC。
//! * 不做读快照隔离:读走 readCommand 直读当前存储,线性化由 Raft
//!   read-index 保证。
//! * 不做 raft 内部键的用户访问:以 persist.prefix 开头的键对客户端
//!   不可见/不可写 (apply 拒绝, read 返回 not-found)。
//!
//! # 不变量
//!
//! * applied_index 单调不减,且 <= commit_index (由 Node 保证)。
//! * 同一 index 的命令只应用一次 (幂等,崩溃重放安全)。
//! * raft 前缀键永远不出现在快照镜像 (takeSnapshot 过滤)。
//! * installSnapshot 校验通过才动存储 (先 parse,再 delete+install 原子批)。
//!
//! # Op 编码物理布局 (偏移/字节宽)
//!
//! 设置：+------+----------+-----+----------+-----+
//! |善良|凯伦 |关键|瓦伦 |值|
//! | 1 乙 |乌瓦林特 | ... |乌瓦林特 | ... |
//!          +------+----------+-----+----------+-----+
//! 种类 = 1
//!
//! 删除：+-----+----------+-----+
//! |善良|凯伦 |关键|
//! | 1 乙 |乌瓦林特 | ... |
//!          +------+----------+-----+
//! 种类 = 2
//!
//! 得到：+--------+----------+-----+
//! |善良|凯伦 |关键|
//! | 1 乙 |乌瓦林特 | ... |
//!          +------+----------+-----+
//!          kind = 0 (仅客户端读,从不复制)
//!
//! # Write result 物理布局 (8 字节)
//!
//! 应用index u64 LE
//!
//! # Read result 物理布局
//!
//!    +--------+----------------+
//! |发现 | [瓦伦+值] |
//! | 1 乙 | uvarint + ... |
//!    +--------+----------------+
//!    found==0 时无后续字节。
//!
//! # Snapshot 镜像物理布局
//!
//!    +-----------+---------+----------+---------------------------+
//! |应用 |计数|记录| (EOF) |
//! | 8 B LE | 4 B LE |计数 * |
//!    +-----------+---------+----------+---------------------------+
//! 记录 = keylen uvarint + key + vallen uvarint + 值
//!    仅包含非 raft 前缀的用户键;raft 内部键 (hs/commit/log/...) 由
//!    persist 模块单独恢复,不入快照。
//!
//! # applied 键物理布局 (raft 前缀下, 8 字节)
//!
//!    +----------+
//! |应用|
//! | 8 B LE |
//!    +----------+
//! 0 8 (EOF)
//!
//! Op 编码（总是 >= 1 字节,因此空命令字节无歧义地表示
//! leader 选举 noop）：
//! * 写入：kind u8 (`1`=set, `2`=del) + key_len uvarint + key + [val_len + value]
//! * 读取：kind u8 (`0`=get) + key_len uvarint + key
//! * 写入结果：应用indexu64LE；读取结果：找到u8 + [val]。
//! applied index 在每个 apply 批中原子地持久化在 raft 前缀下,
//! 因此崩溃后的重放幂等且安全。

const std = @import("std");
const types = @import("raft_types.zig");
const node_mod = @import("raft_node.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const util = @import("../kv/util.zig");

pub const Index = types.Index;

pub const OpKind = enum(u8) {
    get = 0,
    set = 1,
    del = 2,
    _,
};

/// 编码 point write op（owned）。
pub fn encodeSet(allocator: std.mem.Allocator, key: []const u8, value: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.set));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    try util.encodeUvarint(&out, allocator, value.len);
    try out.appendSlice(allocator, value);
    return out.toOwnedSlice(allocator);
}

/// 编码 point delete op（owned）。
pub fn encodeDel(allocator: std.mem.Allocator, key: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.del));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    return out.toOwnedSlice(allocator);
}

/// 编码 point read command（owned）。
pub fn encodeGet(allocator: std.mem.Allocator, key: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.append(allocator, @intFromEnum(OpKind.get));
    try util.encodeUvarint(&out, allocator, key.len);
    try out.appendSlice(allocator, key);
    return out.toOwnedSlice(allocator);
}

const DecodedOp = struct {
    kind: OpKind,
    key: []const u8, // 借来的
    value: []const u8, // 借用（del 为空）
};

fn decodeOp(cmd: []const u8) !DecodedOp {
    if (cmd.len < 1) return error.Corruption;
    const kind = std.enums.fromInt(OpKind, cmd[0]) orelse return error.Corruption;
    var pos: usize = 1;
    const kl = try util.decodeUvarint(cmd[pos..]);
    pos += kl.len;
    const key = try util.checkedSlice(cmd, pos, kl.value);
    pos += key.len;
    var value: []const u8 = &.{};
    if (kind == .set) {
        const vl = try util.decodeUvarint(cmd[pos..]);
        pos += vl.len;
        value = try util.checkedSlice(cmd, pos, vl.value);
        pos += value.len;
        if (pos != cmd.len) return error.Corruption;
    } else if (pos != cmd.len) {
        return error.Corruption;
    }
    return .{ .kind = kind, .key = key, .value = value };
}

/// raft 前缀下的 applied-index 键。
fn appliedKey(gpa: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, persist.prefix);
    try out.appendSlice(gpa, "applied");
    return out.toOwnedSlice(gpa);
}

/// 状态机：把复制的 op 应用到借用的 key-value store。
/// 接受 `KvStore` 接口（而非 `*db.DB`）：生产环境传
/// `kv.fromDb(db)`，单元测试传 `MemStore`。
/// 所有句柄均为借用；cluster 拥有 backend 与 store。
pub const FurnaceStateMachine = struct {
    /// 拥有返回给调用方的 snapshot 缓冲区。
    allocator: std.mem.Allocator,
    /// 借用的 KV backend（生产：kv.fromDb；测试：MemStore）。
    store: kv_mod.KvStore,
    /// 最高已应用日志 index（打开时恢复）。
    applied_index: Index,

    /// 对已有 store 打开，恢复 applied index。
    pub fn open(allocator: std.mem.Allocator, store: kv_mod.KvStore) !*FurnaceStateMachine {
        const self = try allocator.create(FurnaceStateMachine);
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .store = store, .applied_index = 0 };
        const k = try appliedKey(allocator);
        defer allocator.free(k);
        if (try store.get(allocator, k)) |v| {
            defer allocator.free(v);
            if (v.len != 8) return error.Corruption;
            self.applied_index = std.mem.readInt(u64, v[0..8], .little);
        }
        return self;
    }

    /// 销毁 self（不关闭借用的 store）。
    pub fn close(self: *FurnaceStateMachine) void {
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    /// 适配 Node 使用的通用 StateMachine vtable。
    pub fn stateMachine(self: *FurnaceStateMachine) node_mod.StateMachine {
        return .{
            .ctx = self,
            .getAppliedIndex = struct {
                fn f(ctx: ?*anyopaque) Index {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applied_index;
                }
            }.f,
            .apply = struct {
                fn f(ctx: ?*anyopaque, entry: *const types.Entry) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.applyEntry(entry);
                }
            }.f,
            .read = struct {
                fn f(ctx: ?*anyopaque, command: []const u8) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.readCommand(command);
                }
            }.f,
            .takeSnapshot = struct {
                fn f(ctx: ?*anyopaque, gpa: std.mem.Allocator) anyerror![]u8 {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.takeSnapshot(gpa);
                }
            }.f,
            .installSnapshot = struct {
                fn f(ctx: ?*anyopaque, data: []const u8) anyerror!void {
                    const s: *FurnaceStateMachine = @ptrCast(@alignCast(ctx.?));
                    return s.installSnapshot(data);
                }
            }.f,
        };
    }

    fn applyEntry(self: *FurnaceStateMachine, entry: *const types.Entry) ![]u8 {
        // Noop（leader 选举标记）：仅推进。
        if (entry.command == null) {
            try self.setApplied(entry.index);
            return try self.allocator.alloc(u8, 0);
        }
        const op = try decodeOp(entry.command.?);
        // Raft 自身的保留键永远不是合法用户数据：复制的写入
        // 针对它们会破坏硬状态、日志或快照。
        if (std.mem.startsWith(u8, op.key, persist.prefix)) return error.Corruption;
        // 与 op 原子：崩溃重放幂等地重新应用。
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, entry.index, .little);
        switch (op.kind) {
            .set => try self.store.apply(&.{ .{ .key = op.key, .value = op.value }, .{ .key = ak, .value = &ab } }),
            .del => try self.store.apply(&.{ .{ .key = op.key, .value = null }, .{ .key = ak, .value = &ab } }),
            .get => return error.Corruption, // 读取绝不能复制
            _ => return error.Corruption,
        }
        self.applied_index = entry.index;
        var out: [8]u8 = undefined;
        std.mem.writeInt(u64, &out, entry.index, .little);
        return try self.allocator.dupe(u8, &out);
    }

    fn setApplied(self: *FurnaceStateMachine, index: Index) !void {
        const ak = try appliedKey(self.allocator);
        defer self.allocator.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, index, .little);
        try self.store.put(ak, &ab);
        self.applied_index = index;
    }

    fn readCommand(self: *FurnaceStateMachine, command: []const u8) ![]u8 {
        const op = try decodeOp(command);
        if (op.kind != .get) return error.Corruption;
        // 保留键对客户端读不可见（见 applyEntry）。
        if (std.mem.startsWith(u8, op.key, persist.prefix)) {
            var out: [1]u8 = .{0};
            return try self.allocator.dupe(u8, &out);
        }
        const v = try self.store.get(self.allocator, op.key);
        defer if (v) |x| self.allocator.free(x);
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(self.allocator);
        if (v) |val| {
            try out.append(self.allocator, 1);
            try util.encodeUvarint(&out, self.allocator, val.len);
            try out.appendSlice(self.allocator, val);
        } else {
            try out.append(self.allocator, 0);
        }
        return out.toOwnedSlice(self.allocator);
    }

    /// 快照镜像：applied u64LE + count u32LE + klen/key/vlen/value 记录。
    /// 仅包含非 raft 前缀的用户键。
    fn takeSnapshot(self: *FurnaceStateMachine, gpa: std.mem.Allocator) ![]u8 {
        const kvs = try self.store.scan(gpa, "");
        defer kv_mod.freeKVs(gpa, kvs);
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        var hb: [12]u8 = undefined;
        std.mem.writeInt(u64, hb[0..8], self.applied_index, .little);
        // 先计数：保留键被过滤出镜像。
        var n: u32 = 0;
        for (kvs) |*kv| {
            if (!std.mem.startsWith(u8, kv.key, persist.prefix)) n += 1;
        }
        std.mem.writeInt(u32, hb[8..12], n, .little);
        try out.appendSlice(gpa, &hb);
        for (kvs) |*kv| {
            if (std.mem.startsWith(u8, kv.key, persist.prefix)) continue;
            try util.encodeUvarint(&out, gpa, kv.key.len);
            try out.appendSlice(gpa, kv.key);
            try util.encodeUvarint(&out, gpa, kv.value.len);
            try out.appendSlice(gpa, kv.value);
        }
        return out.toOwnedSlice(gpa);
    }

    fn installSnapshot(self: *FurnaceStateMachine, data: []const u8) !void {
        if (data.len < 12) return error.Corruption;
        const applied = std.mem.readInt(u64, data[0..8], .little);
        const n = std.mem.readInt(u32, data[8..12], .little);
        // 在触碰存储之前校验镜像：损坏输入必须在任何 scan/apply 工作开始前失败，
        // 而不是中途失败（与旧 batch 路径相同的原子性，但错误按 parse 顺序 surfaced）。
        var pos: usize = 12;
        var i: u32 = 0;
        while (i < n) : (i += 1) {
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            _ = try util.checkedSlice(data, pos, kl.value);
            pos += kl.value;
            const vl = try util.decodeUvarint(data[pos..]);
            pos += vl.len;
            _ = try util.checkedSlice(data, pos, vl.value);
            pos += vl.value;
        }
        if (pos != data.len) return error.Corruption;
        // 先删除所有当前用户键，然后安装镜像，
        // 与 applied index 原子。
        const gpa = self.allocator;
        const cur = try self.store.scan(gpa, "");
        defer kv_mod.freeKVs(gpa, cur);
        var writes: std.ArrayList(kv_mod.Write) = .empty;
        defer writes.deinit(gpa);
        for (cur) |*kv| {
            if (!std.mem.startsWith(u8, kv.key, persist.prefix)) {
                try writes.append(gpa, .{ .key = kv.key, .value = null });
            }
        }
        pos = 12;
        i = 0;
        while (i < n) : (i += 1) {
            const kl = try util.decodeUvarint(data[pos..]);
            pos += kl.len;
            const k = try util.checkedSlice(data, pos, kl.value);
            pos += k.len;
            const vl = try util.decodeUvarint(data[pos..]);
            pos += vl.len;
            const v = try util.checkedSlice(data, pos, vl.value);
            pos += v.len;
            try writes.append(gpa, .{ .key = k, .value = v });
        }
        const ak = try appliedKey(gpa);
        defer gpa.free(ak);
        var ab: [8]u8 = undefined;
        std.mem.writeInt(u64, &ab, applied, .little);
        try writes.append(gpa, .{ .key = ak, .value = &ab });
        try self.store.apply(writes.items);
        self.applied_index = applied;
    }
};

test "store apply/read roundtrip" {
    // 内存 fake：状态机逻辑不需要磁盘（adapter 对等性
    // 在 kv.zig 覆盖；集群测试覆盖集成栈）。
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
    defer store.close();
    var sm = store.stateMachine();
    try std.testing.expectEqual(@as(Index, 0), sm.getAppliedIndex(sm.ctx));
    const op = try encodeSet(gpa, "k", "v");
    defer gpa.free(op);
    const res = try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op });
    defer gpa.free(res);
    try std.testing.expectEqual(@as(Index, 1), sm.getAppliedIndex(sm.ctx));
    const q = try encodeGet(gpa, "k");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    // Noop 推进但不触碰数据。
    const noop = try sm.apply(sm.ctx, &.{ .index = 2, .term = 1, .command = null });
    defer gpa.free(noop);
    try std.testing.expectEqual(@as(Index, 2), sm.getAppliedIndex(sm.ctx));
}

test "store snapshot install roundtrip" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
    defer store.close();
    var sm = store.stateMachine();
    const op1 = try encodeSet(gpa, "a", "1");
    defer gpa.free(op1);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op1 }));
    const op2 = try encodeSet(gpa, "b", "2");
    defer gpa.free(op2);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 2, .term = 1, .command = op2 }));
    const snap = try sm.takeSnapshot(sm.ctx, gpa);
    defer gpa.free(snap);
    // 发散，然后恢复。
    const op3 = try encodeSet(gpa, "c", "3");
    defer gpa.free(op3);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 3, .term = 1, .command = op3 }));
    try sm.installSnapshot(sm.ctx, snap);
    try std.testing.expectEqual(@as(Index, 2), sm.getAppliedIndex(sm.ctx));
    const q = try encodeGet(gpa, "c");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0); // 恢复后 "c" 消失
}

test "store rejects reserved prefix writes" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    const kvstore = mem.store();
    var store = try FurnaceStateMachine.open(gpa, kvstore);
    defer store.close();
    var sm = store.stateMachine();
    const evil = try encodeSet(gpa, "\x00__raft__/hs", "evil");
    defer gpa.free(evil);
    try std.testing.expectError(error.Corruption, sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = evil }));
    try std.testing.expectEqual(@as(Index, 0), sm.getAppliedIndex(sm.ctx));
    // Hard state 未动。
    try std.testing.expectEqualDeep(persist.HardState{}, try persist.loadHardState(kvstore, gpa));
    // 保留键对客户端读不可见。
    const q = try encodeGet(gpa, "\x00__raft__/hs");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0);
}

test "store rejects corrupt snapshot images without mutating data" {
    const gpa = std.testing.allocator;
    var mem = kv_mod.MemStore.init(gpa);
    defer mem.deinit();
    var store = try FurnaceStateMachine.open(gpa, mem.store());
    defer store.close();
    var sm = store.stateMachine();
    const op1 = try encodeSet(gpa, "a", "1");
    defer gpa.free(op1);
    _ = gpa.free(try sm.apply(sm.ctx, &.{ .index = 1, .term = 1, .command = op1 }));
    // 截断的镜像（header 声称 1 条记录，body 为空）失败...
    var bad: std.ArrayList(u8) = .empty;
    defer bad.deinit(gpa);
    var hb: [12]u8 = undefined;
    std.mem.writeInt(u64, hb[0..8], 1, .little);
    std.mem.writeInt(u32, hb[8..12], 1, .little);
    try bad.appendSlice(gpa, &hb);
    try std.testing.expectError(error.Truncated, sm.installSnapshot(sm.ctx, bad.items));
    // ...尾部垃圾也失败...
    const snap = try sm.takeSnapshot(sm.ctx, gpa);
    defer gpa.free(snap);
    var evil: std.ArrayList(u8) = .empty;
    defer evil.deinit(gpa);
    try evil.appendSlice(gpa, snap);
    try evil.append(gpa, 0xFF);
    try std.testing.expectError(error.Corruption, sm.installSnapshot(sm.ctx, evil.items));
    // ...两种情况下好数据仍在那里。
    const q = try encodeGet(gpa, "a");
    defer gpa.free(q);
    const got = try sm.read(sm.ctx, q);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqual(@as(Index, 1), sm.getAppliedIndex(sm.ctx));
}
