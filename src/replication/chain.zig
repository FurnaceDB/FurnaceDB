//! 熔炉 DBs 上的链复制（van Renesse & Schneider，OSDI '04）。
//!
//! # 为什么选链式复制
//!
//! 把“写入顺序”与“读取位置”拆开:只写走一条链(head→...→tail),读去
//! 尾 (线性化,因为尾拥有所有已 ack 的写); 便宜节点本地读 stale。
//! 链的代价是写延迟随节点数线性增长,换来的是读强一致与简单的故障
//! 语义——链上任一节点掉线,写就阻塞,而不是偷偷分叉。
//!
//! # 比喻:工厂流水线
//!
//! 每个节点是一道工序;产品 (写) 从头道开始,一道一道往下传,只有尾
//! 道产出才算"完成"。任一工序停机,整条线停机 (宁可停,不可半成品)。
//!
//! 拓扑：有序链头 -> ... -> 尾部。在头部写入 Enter
//! 并按顺序传播；只有在 TAIL 应用写入后才会确认写入。
//! 读取到尾部（可线性化：尾部包含每个已确认的写入）。
//! 更便宜的节点在本地提供过时的读取服务。
//!
//! # 物理布局：链与应用索引
//!
//! 头部 (node 1) ──apply──► node 2 ──apply──► ... ──apply──► 尾部 (node N)
//! Applied[1] >= Applied[2] >= ... >= Applied[N] （前缀不变量）
//! Applied[N] == 日志尾部 (全员新生儿时)
//!
//! 每个节点store中的`\x00__repl__/applied`是它“抄到第几页”的书签；
//! Journal 是所有节点占用的总账本 ( 内存, DB 只是影子)。
//!
//! 核心不变量（在测试中断言）：node 状态是它们的前缀
//! 前任的 — `applied[i] <= applied[i-1]` 沿着链条，以及
//! 每当所有成员都启动时，tail's Applied ==journal tail。
//!
//! 故障模型：故障停止。向下成员BLOCKS 写入 (`error.NodeDown`)
//! 直到`reconfigure`删除它或者`rejoin`在尾部重放它。
//! 写入预检查全链活跃度 BEFORE 应用到任何地方，所以
//! 失败永远不会留下半走的链条（头部应用，尾部不应用）。
//! 重新加入需要静止（无并发写入）：单线程
//! 马具通过构造提供了这一点；产量将落后于期刊。
//!
//! 明确不做
//! - 不做网络分区击剑（Raft的事）；
//! - 不做后台追赶线程（重新加入显式回放）；
//! - 不做自动成员变更（重新配置/故障转移是操作员显式调用）；
//! - 不做部分链写（全链活跃度预检，或者全走、或者不走）。
//!
//! 不变量
//! - Applied[i] <= Applied[i-1] 沿链非增；
//! - 全员上班时tail.applied == 日志尾部；
//! - 只写入在journal先append、再全链apply成功后ack;
//! - 重新配置的new_epoch必须严格大于当前代(EpochRegression)。

const std = @import("std");
const core = @import("repl_core.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

/// Node 标识符（core.NodeID 的别名）。
pub const NodeID = core.NodeID;
/// 操作序列（core.Seq 的别名）。
pub const Seq = core.Seq;

/// 写收据：通过尾部端到端应用。
pub const Receipt = struct {
    seq: Seq,
    tail: NodeID,
};

/// 炉背复制品链。拥有DBs、目录和日志。
pub const ChainCluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // 拥有的
    order: std.ArrayList(NodeID), // 头 -> 尾，仅限实时会员
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    journal: core.Journal,

    /// 在`base_dir`下打开`n`副本（`1..=n`，head=1，tail=n）。
    pub fn open(allocator: std.mem.Allocator, io: std.Io, base_dir: []const u8, n: usize) !*ChainCluster {
        std.debug.assert(n >= 1);
        const self = try allocator.create(ChainCluster);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = try allocator.dupe(u8, base_dir),
            .order = .empty,
            .dbs = .empty,
            .dirs = .empty,
            .down = .empty,
            .journal = core.Journal.init(allocator),
        };
        errdefer {
            self.closeParts();
            allocator.free(self.base_dir);
            allocator.destroy(self);
        }
        const dir = std.Io.Dir.cwd();
        dir.createDirPath(io, base_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        var id: NodeID = 1;
        while (id <= n) : (id += 1) {
            try self.addNode(id);
            try self.order.append(allocator, id);
        }
        return self;
    }

    fn nodeDirName(self: *ChainCluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    fn addNode(self: *ChainCluster, id: NodeID) !void {
        const gpa = self.allocator;
        const dir = std.Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        errdefer _ = self.dirs.fetchRemove(id);
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
    }

    fn closeParts(self: *ChainCluster) void {
        var it = self.dbs.valueIterator();
        while (it.next()) |dp| dp.*.close();
        self.dbs.deinit(self.allocator);
        var dit = self.dirs.valueIterator();
        while (dit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.order.deinit(self.allocator);
        self.down.deinit(self.allocator);
        self.journal.deinit();
    }

    /// 关闭所有DBs并释放拥有的内存（调用一次）。
    pub fn close(self: *ChainCluster) void {
        const alloc = self.allocator;
        self.closeParts();
        alloc.free(self.base_dir);
        alloc.destroy(self);
    }

    /// 当前头（第一个活动成员），如果为空则为 null。
    pub fn head(self: *ChainCluster) ?NodeID {
        return if (self.order.items.len > 0) self.order.items[0] else null;
    }

    /// 当前尾部（最后一个活动成员），如果为空则为 null。
    pub fn tail(self: *ChainCluster) ?NodeID {
        if (self.order.items.len == 0) return null;
        return self.order.items[self.order.items.len - 1];
    }

    /// `id`现在是活链成员吗？
    pub fn isMember(self: *ChainCluster, id: NodeID) bool {
        if (self.down.contains(id)) return false;
        return self.dbs.contains(id);
    }

    /// 应用 1 node 的 seq（当关闭/未知时为 0）。
    pub fn appliedIndex(self: *ChainCluster, id: NodeID) Seq {
        const db = self.dbs.get(id) orelse return 0;
        if (self.down.contains(id)) return 0;
        return core.readApplied(kv_mod.fromDb(db), self.allocator) catch 0;
    }

    /// 全链活跃门。调用BEFORE日记所以失败
    /// 写不留痕迹：日志只保存完全传播的内容
    /// ops，因此实时成员永远看不到序列间隙（`applyOp` 会
    /// 大声拒绝而不是默默地分歧）。
    fn checkLive(self: *ChainCluster) !void {
        if (self.order.items.len == 0) return error.EmptyChain;
        for (self.order.items) |id| {
            if (!self.isMember(id)) return error.NodeDown;
        }
    }

    /// 沿着整个链走一个操作（活动性由
    /// 呼叫者;单线程，所以它不能在行走过程中改变）。
    fn propagate(self: *ChainCluster, op: *const core.Op) !void {
        for (self.order.items) |id| {
            try core.applyOp(kv_mod.fromDb(self.dbs.get(id).?), op, self.allocator);
        }
    }

    /// 通过头部书写；尾部应用后确认。
    pub fn write(self: *ChainCluster, key: []const u8, value: []const u8) !Receipt {
        try self.checkLive();
        const op = try self.journal.appendSet(key, value);
        try self.propagate(op);
        return .{ .seq = op.seq, .tail = self.tail().? };
    }

    /// 通过头部删除（墓碑像任何操作一样沿着链走）。
    pub fn delete(self: *ChainCluster, key: []const u8) !Receipt {
        try self.checkLive();
        const op = try self.journal.appendDel(key);
        try self.propagate(op);
        return .{ .seq = op.seq, .tail = self.tail().? };
    }

    /// 从尾部线性化读取（查看每个已确认的写入）。
    pub fn read(self: *ChainCluster, key: []const u8) !?[]u8 {
        const t = self.tail() orelse return error.EmptyChain;
        if (!self.isMember(t)) return error.NodeDown;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(t).?), self.allocator, key);
    }

    /// 从任何在线成员处读取的内容可能已过时。
    pub fn readStale(self: *ChainCluster, id: NodeID, key: []const u8) !?[]u8 {
        if (!self.isMember(id)) return error.UnknownNode;
        return core.readLocal(kv_mod.fromDb(self.dbs.get(id).?), self.allocator, key);
    }

    /// 使成员崩溃（磁盘保留为`rejoin`）。阻止写入直到
    /// `reconfigure`或`rejoin`。
    pub fn kill(self: *ChainCluster, id: NodeID) !void {
        const kv = self.dbs.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// 从链条上切除成员（头/尾根据需要移动）。
    /// 确认的写入被保留：每个幸存者都已经应用了它们
    /// （收据需要全链申请）。
    ///
    /// `new_epoch` MUST 超过期刊当前一代
    /// （`core.Journal.bumpEpoch` 强制执行）：它隔离了被切除成员的
    /// 未来写入——它们仍然传播的任何相同序列不同的操作是
    /// 被拒绝为 `StaleEpoch` 而不是分叉幸存者。挑选
    /// 纪元是操作员决定（在故障转移中它必须是唯一的；
    /// 时间戳或单调递增的生成计数器两者
    /// 工作——该杂志只要求严格增加）。
    pub fn reconfigure(self: *ChainCluster, new_epoch: u64) !void {
        try self.journal.bumpEpoch(new_epoch);
        // 预先隔离实时成员（成员之间的原子性是 NOT
        // 必需：具有旧纪元的成员应用旧代操作
        // 很好，第一次接触就采用新的——单调性是
        // 重要的是，这里的每条路都只会向前推进）。
        var it = self.dbs.iterator();
        while (it.next()) |kv| {
            if (self.down.contains(kv.key_ptr.*)) continue;
            const kvstore = kv_mod.fromDb(kv.value_ptr.*);
            try core.writeEpoch(kvstore, self.allocator, new_epoch);
        }
        var i: usize = 0;
        while (i < self.order.items.len) {
            if (self.down.contains(self.order.items[i])) {
                _ = self.order.orderedRemove(i);
            } else i += 1;
        }
        if (self.order.items.len == 0) return error.EmptyChain;
    }

    /// 在尾部重新加入已杀死的node：重新打开其DB并重播
    /// 按顺序错过了期刊后缀。来自NEWER一代的node
    /// 比日志（在集群之间移动磁盘 - 操作员错误）是
    /// 用 `EpochRegression` 拒绝，而不是默默地合并。
    /// 这里没有明确采用：遗漏的后缀可能会跨越几代人
    /// （首先是故障转移前操作），以及 `applyOp` 中每个操作的单调采用
    /// 使其按顺序收敛。预设日志纪元会拒绝
    /// 那些合法的老一代行动。需要静止（无
    /// 并发写入）——由单线程线束保证。
    pub fn rejoin(self: *ChainCluster, id: NodeID) !void {
        if (self.dbs.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const gpa = self.allocator;
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const kvstore = kv_mod.fromDb(db);
        const from = try core.readApplied(kvstore, gpa);
        const stored_epoch = try core.readEpoch(kvstore, gpa);
        if (stored_epoch > self.journal.epoch) return error.EpochRegression;
        try core.replay(kvstore, &self.journal, from, gpa);
        try self.order.append(gpa, id);
    }
};

fn openTestChain(gpa: std.mem.Allocator, io: std.Io, base: []const u8, n: usize) !*ChainCluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    return ChainCluster.open(gpa, io, base, n);
}

test "chain basic: head writes, tail reads, prefix invariant" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-basic-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    try std.testing.expectEqual(@as(?NodeID, 1), c.head());
    try std.testing.expectEqual(@as(?NodeID, 3), c.tail());
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{i});
        const v = try std.fmt.bufPrint(&vb, "cv{d}", .{i});
        const rcpt = try c.write(k, v);
        try std.testing.expectEqual(@as(Seq, i + 1), rcpt.seq);
        try std.testing.expectEqual(@as(NodeID, 3), rcpt.tail);
        // 每次写入后前缀不变：应用非递增
        // head -> tail（这里都是相等的，因为行走是同步的）。
        var prev: Seq = std.math.maxInt(Seq);
        for (c.order.items) |id| {
            const a = c.appliedIndex(id);
            try std.testing.expect(a <= prev);
            prev = a;
        }
        const got = try c.read(k);
        defer if (got) |x| gpa.free(x);
        try std.testing.expectEqualStrings(v, got.?);
    }
    _ = try c.delete("ck000");
    const gone = try c.read("ck000");
    defer if (gone) |x| gpa.free(x);
    try std.testing.expect(gone == null);
}

test "chain down member blocks writes until reconfigure" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-reconf-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    // 杀掉中间：没有什么可以半途而废。
    try c.kill(2);
    try std.testing.expectError(error.NodeDown, c.write("k", "v2"));
    // 头部没有应用任何新内容：仍然是 v1 无处不在。
    const h = try c.readStale(1, "k");
    defer if (h) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v1", h.?);
    try std.testing.expect(!c.isMember(2));
    // Excise node 2：链是[1,3]，写入简历，确认数据完好无损。
    try c.reconfigure(2);
    try std.testing.expectEqual(@as(usize, 2), c.order.items.len);
    _ = try c.write("k", "v2");
    const got = try c.read("k");
    defer if (got) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", got.?);
    // 被切除的node在尾部重新加入并通过重放汇聚。
    try c.rejoin(2);
    try std.testing.expectEqual(@as(?NodeID, 2), c.tail());
    const back = try c.readStale(2, "k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
}

test "chain head and tail failover" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-failover-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("a", "1");
    _ = try c.write("b", "2");
    // 杀掉头：重新配置提升node 2，acked写入完好。
    try c.kill(1);
    try c.reconfigure(2);
    try std.testing.expectEqual(@as(?NodeID, 2), c.head());
    const a = try c.read("a");
    defer if (a) |x| gpa.free(x);
    try std.testing.expectEqualStrings("1", a.?);
    _ = try c.write("c", "3");
    // 杀死尾部：读取移动到具有完整历史记录的新尾部。
    // 第二次故障转移需要 HIGHER 生成（同一纪元重复是
    // 操作员错误，被bumpEpoch拒绝）。
    try c.kill(3);
    try c.reconfigure(3);
    try std.testing.expectEqual(@as(?NodeID, 2), c.tail());
    const cc = try c.read("c");
    defer if (cc) |x| gpa.free(x);
    try std.testing.expectEqualStrings("3", cc.?);
    // 重新加入两者：在尾部完全收敛（[2,1,3]）。
    try c.rejoin(1);
    try c.rejoin(3);
    try std.testing.expectEqual(@as(usize, 3), c.order.items.len);
    const b = try c.readStale(3, "b");
    defer if (b) |x| gpa.free(x);
    try std.testing.expectEqualStrings("2", b.?);
}

test "chain rejoin converges across generations" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-epoch-001";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(3);
    // 故障转移围栏向前推进：幸存者采用第 2 代。
    try c.reconfigure(2);
    _ = try c.write("k", "v2");
    // 跨代边界重新加入重播（epoch-1 前缀 +
    // epoch-2 后缀）并采用当前一代。
    try c.rejoin(3);
    const back = try c.readStale(3, "k");
    defer if (back) |x| gpa.free(x);
    try std.testing.expectEqualStrings("v2", back.?);
    const db3 = c.dbs.get(3).?;
    try std.testing.expectEqual(@as(u64, 2), try core.readEpoch(kv_mod.fromDb(db3), gpa));
    try std.testing.expectEqual(@as(u64, 2), c.journal.epoch);
    // 回归生成是一个操作员错误：大声。
    try std.testing.expectError(error.EpochRegression, c.reconfigure(2));
    try std.testing.expectError(error.EpochRegression, c.reconfigure(1));
}

test "chain rejoin rejects future-generation disks" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-chain-epoch-002";
    var c = try openTestChain(gpa, io, base, 3);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.write("k", "v1");
    try c.kill(3);
    // 模拟移动磁盘/操作员错误：死亡node的商店声明
    // 来自未来的一代人。
    const dirname = try c.nodeDirName(3);
    defer gpa.free(dirname);
    {
        var db = try db_mod.DB.open(gpa, io, dirname, db_mod.Options.forTests());
        defer db.close();
        try core.writeEpoch(kv_mod.fromDb(db), gpa, 99);
    }
    try std.testing.expectError(error.EpochRegression, c.rejoin(3));
}
