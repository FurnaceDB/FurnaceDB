//! 确定性 Raft 集群模拟器（toydb `testscripts/node` 模拟）。
//!
//! 拥有 N 个节点，每个节点都有自己的熔炉 DB + 状态机 + Raft node。
//! 明确的 `tick` 轮时间推进（收件箱耗尽、计时器、投递），
//! 链接可以删除或隔离节点，节点可以被杀死/重新启动
//! 他们的磁盘状态。没有线程，没有插座，没有挂钟：每个
//! 下面的场景测试是完全确定性的。
//!
//! # 为什么需要一个确定性模拟器
//!
//! Raft的难点不在单节点逻辑，而在多节点交互 + 崩溃 + 分区的网络
//! 组合爆炸。直接用真实socket测试，相互现非确定，bug无法复、无法
//! 缩小。集群把N个Node一个进程，用显式`tick`推进逻辑
//! 时钟，所有消息经`deliver()`受`down`/`isolated`控制，相同种子
//! 接下来的场景可以无限重放、逐步调试。它既是测试oracle，也是生产程序的场景：
//! `tick_ms`与Node.now_ms走同一条代码路径，生产泵保证间隔
//! `<= tick_ms`，活性才不会损伤（安全永远不会受泵速影响）。
//!
//! # 比喻
//!
//! 像一个"沙盘推演室"：所有节点是棋子，时钟是发令枪，链路开关是闸门。
//! 想要复现某次脑裂，只需记下种子与操作序列重新跑一遍，就能把现场
//! 从头到尾重演。真实网络只是同一套规则的"慢速版"。
//!
//! # 明确不做
//!
//! - 不做矩阵/多线程：所有节点链tick，无数据竞争；线程安全问题
//! 由`raft_net`单独承受。
//! - 不模拟网络延迟/乱序：消息在同一个tick内最大化投递延迟；延迟由超时引起
//! 自然覆盖，乱序不模拟（Raft只要求最多一次+缺失耐受）。
//! - 不做成员变更的网络引导：`joinNode` 要求调用方先`saveVoters`，
//! Cluster 只编排节点的打开/关闭。
//! - 不拥有`base_dir` 外部的清理：测试自己`deleteTree`。
//! - 不在集群内写业务oracle外部的逻辑：它只提供推进与落地。
//!
//! # 不变量
//!
//! - ids 固定为`1..size`；成员关系静态全连接（`down` 不移除槽位，
//! `restart`复用原目录）。
//! - `now_ms`单调递增，每次`tick()`正好`+tick_ms`。
//! - 消息只在`tick()` 的投递阶段跨节点；Node 本身从不直接互调。
//! - `down` 节点的发件箱被丢弃；`isolated` 丢弃。
//! - `leader()`正好有一个活节点自认为leader时返回一些，避免
//! 把裂脑误报为单leader。
//! - `waitApplied` 以leader 的当前 voter 集合同类，已移除/加入 节点
//! 不参与quorum计数。
//!
//! # 布局 (ASCII)
//!
//! 簇
//!    +------------------+----------------------------------+
//! |分配器/io | base_dir（拥有）|
//! |配置/种子|尺寸（1..尺寸）|
//! | now_ms |逻辑时钟（毫秒）|
//! |节点 | HashMap<NodeID，*Node> |
//! |商店/数据库| HashMap<NodeID, *...>            |
//! |目录 | HashMap<NodeID，[]u8> |
//! |下/隔离| HashMap<NodeID，无效> |
//! | next_req_id |客户端请求 ID 计数器 |
//!    +------------------+----------------------------------+
//!
//! tick() 脉冲：
//! now_ms += tick_ms
//! 对于活动节点：node.tick(now_ms) // 清空收件箱 + 计时器
//! 对于每个node：takeOutbox -> Deliver() // 如果关闭/隔离则丢弃
//!
//! 杀死/重新启动：关闭句柄但保留目录；重新启动从磁盘恢复。

const std = @import("std");
const types = @import("raft_types.zig");
const message = @import("raft_message.zig");
const node_mod = @import("raft_node.zig");
const store_mod = @import("raft_store.zig");
const persist = @import("raft_persist.zig");
const kv_mod = @import("../kv/kv.zig");
const db_mod = @import("../kv/db.zig");
const util = @import("../kv/util.zig");

pub const NodeID = types.NodeID;
pub const Index = types.Index;
pub const Node = node_mod.Node;
pub const Config = node_mod.Config;

/// 确定性进程内Raft集群：一个逻辑时钟上有N个节点，
/// 具有终止/重新启动/隔离/治愈控制。测试oracle+定时镜像。
pub const Cluster = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    base_dir: []u8, // 拥有的
    seed: u64,
    config: Config,
    size: usize, // 固定集群成员计数（ids 1..=大小）
    nodes: std.AutoHashMapUnmanaged(NodeID, *Node),
    stores: std.AutoHashMapUnmanaged(NodeID, *store_mod.FurnaceStateMachine),
    dbs: std.AutoHashMapUnmanaged(NodeID, *db_mod.DB),
    dirs: std.AutoHashMapUnmanaged(NodeID, []u8),
    down: std.AutoHashMapUnmanaged(NodeID, void),
    isolated: std.AutoHashMapUnmanaged(NodeID, void),
    next_req_id: u64,
    /// 确定性逻辑时钟（毫秒）：每个`tick()` 都实时推进
    /// 节点恰好是`config.tick_ms`。与 wall time 相同的代码路径
    /// TCP — 模拟器 IS 用于生产的计时预言机。
    now_ms: i64 = 0,

    /// 在`base_dir`下创建具有相同配置的`n`节点(`1..=n`)。
    pub fn open(
        allocator: std.mem.Allocator,
        io: std.Io,
        base_dir: []const u8,
        n: usize,
        config: Config,
        seed: u64,
    ) !*Cluster {
        std.debug.assert(n >= 1);
        // 在创建之前拥有每个分配，因此只有一个清理点
        // 就足够了：这里两个重叠的 errdefers 用于双重销毁
        // 开放失败（潜伏直到开放失败测试存在）。
        const base = try allocator.dupe(u8, base_dir);
        const self = allocator.create(Cluster) catch |e| {
            allocator.free(base);
            return e;
        };
        self.* = .{
            .allocator = allocator,
            .io = io,
            .base_dir = base,
            .seed = seed,
            .config = config,
            .size = n,
            .nodes = .empty,
            .stores = .empty,
            .dbs = .empty,
            .dirs = .empty,
            .down = .empty,
            .isolated = .empty,
            .next_req_id = 1,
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
        }
        return self;
    }

    fn nodeDirName(self: *Cluster, id: NodeID) ![]u8 {
        var fb: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&fb, "n{d}", .{id});
        return util.joinPath(self.allocator, self.base_dir, name);
    }

    /// 静态成员资格：每个 node 节点都具有除自身之外的所有 id，
    /// 无论活跃度如何（关闭/重新启动的节点保留其插槽）。
    fn peerList(self: *Cluster, id: NodeID) ![]NodeID {
        var out: std.ArrayList(NodeID) = .empty;
        errdefer out.deinit(self.allocator);
        var pid: NodeID = 1;
        while (pid <= self.size) : (pid += 1) {
            if (pid != id) try out.append(self.allocator, pid);
        }
        return out.toOwnedSlice(self.allocator);
    }

    fn addNode(self: *Cluster, id: NodeID) !void {
        const gpa = self.allocator;
        const dir = std.Io.Dir.cwd();
        const dirname = try self.nodeDirName(id);
        errdefer gpa.free(dirname);
        dir.createDirPath(self.io, dirname) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => |e| return e,
        };
        try self.dirs.put(gpa, id, dirname);
        // 与上面的 `free(dirname)` errdefer 配对：首先取消链接，
        // 然后外部 errdefer 释放缓冲区一次（它运行
        // 在每个失败路径上，无论 put 是否成功）。
        errdefer _ = self.dirs.fetchRemove(id);
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    fn closeParts(self: *Cluster) void {
        var nit = self.nodes.valueIterator();
        while (nit.next()) |np| np.*.close();
        self.nodes.deinit(self.allocator);
        var sit = self.stores.valueIterator();
        while (sit.next()) |sp| sp.*.close();
        self.stores.deinit(self.allocator);
        var dit = self.dbs.valueIterator();
        while (dit.next()) |dp| dp.*.close();
        self.dbs.deinit(self.allocator);
        var rit = self.dirs.valueIterator();
        while (rit.next()) |dp| self.allocator.free(dp.*);
        self.dirs.deinit(self.allocator);
        self.down.deinit(self.allocator);
        self.isolated.deinit(self.allocator);
    }

    /// 释放集群拥有的每个node/store/directory并释放
    /// 集群对象本身。
    /// 原因：close 是唯一的所有者释放路径；泄漏它泄漏每个
    /// node 句柄及其磁盘目录。由测试和调用
    /// NetNode拆解；目录本身留给调用者
    /// 删除（集群从不拥有 base_dir 之外的清理）。
    /// 契约：关闭后`self`中毒（`undefined`）并且不得
    /// 被感动；没有错误（尽力而为，节点已关闭）。
    /// 交互：关闭每个`raft_node.Node`，释放stores/dbs/dirs和
    /// 分配者拥有的base_dir。
    pub fn close(self: *Cluster) void {
        self.closeParts();
        self.allocator.free(self.base_dir);
        const alloc = self.allocator;
        self.* = undefined;
        alloc.destroy(self);
    }

    fn isUp(self: *Cluster, id: NodeID) bool {
        return self.nodes.contains(id) and !self.down.contains(id);
    }

    /// 一轮确定性回合：推进逻辑时钟，勾选每个直播
    /// node 在新时间，然后递送所有发件箱
    /// 向下/孤立的滴。
    pub fn tick(self: *Cluster) !void {
        self.now_ms += @as(i64, self.config.tick_ms);
        var it = self.nodes.iterator();
        while (it.next()) |*kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            try kv.value_ptr.*.tick(self.now_ms);
        }
        var it2 = self.nodes.iterator();
        while (it2.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) {
                var dropped = kv.value_ptr.*.takeOutbox();
                for (dropped.items) |*e| e.deinit(self.allocator);
                dropped.deinit(self.allocator);
                continue;
            }
            var out = kv.value_ptr.*.takeOutbox();
            defer out.deinit(self.allocator);
            for (out.items) |*e| {
                // 将所有权转移到 Deliver() 中；它要么路由，要么释放。
                var env = e.*;
                e.* = undefined;
                try self.deliver(&env);
            }
        }
    }

    /// 将确定性集群精确推进 `n` 轮。
    /// 原因：测试工具方便；语义上的 n 次调用
    /// `tick()`，保留时钟增量和交付顺序，所以
    /// 场景可以表示为“运行 N 轮”，无需手动循环。
    /// 合约：n == 0 是无操作；任何刻度错误都会立即传播。
    /// 互动：通过`raft_node.Node.tick`驱动每个实时node和
    /// 通过与 `tick` 相同的向下/隔离过滤器发送发件箱。
    pub fn tickN(self: *Cluster, n: usize) !void {
        var i: usize = 0;
        while (i < n) : (i += 1) try self.tick();
    }

    fn deliver(self: *Cluster, env: *message.Envelope) !void {
        const drop = !self.isUp(env.from) or !self.isUp(env.to) or
            self.isolated.contains(env.from) or self.isolated.contains(env.to);
        if (drop) {
            env.deinit(self.allocator);
            return;
        }
        const target = self.nodes.get(env.to) orelse {
            env.deinit(self.allocator);
            return;
        };
        const owned = env.*;
        env.* = undefined;
        target.receive(owned) catch |err| {
            var m = owned;
            m.deinit(self.allocator);
            return err;
        };
    }

    /// 实时leader id，如果恰好有一个node 认为自己是leader。
    pub fn leader(self: *Cluster) ?NodeID {
        var found: ?NodeID = null;
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            if (!kv.value_ptr.*.isLeader()) continue;
            if (found != null) return null; // 脑裂：没有一个leader
            found = kv.key_ptr.*;
        }
        return found;
    }

    /// 对活动节点上的 Raft 计数器进行求和（被杀死的节点占据其份额
    /// 和他们在一起；在断言中使用下限，而不是精确值）。
    pub fn raftMetrics(self: *Cluster) node_mod.RaftMetrics {
        var acc = node_mod.RaftMetrics{};
        var it = self.nodes.iterator();
        while (it.next()) |kv| {
            if (!self.isUp(kv.key_ptr.*)) continue;
            kv.value_ptr.*.metrics.addInto(&acc);
        }
        return acc;
    }

    /// 勾选直到出现单个leader（有界；确定性）。
    pub fn runUntilLeader(self: *Cluster, max_rounds: usize) !NodeID {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            if (self.leader()) |id| return id;
            try self.tick();
        }
        return error.NoLeader;
    }

    /// 建议对当前leader 执行写入命令。
    pub fn propose(self: *Cluster, command: []const u8) !struct { leader: NodeID, index: Index, id: u64 } {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = node.propose(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx, .id = id };
    }

    /// 成员资格提案的结果（名为：匿名结构返回为
    /// 不同的类型并且不能跨包装器统一）。
    pub const ConfResult = struct { leader: NodeID, index: Index };

    /// 提议在当前leader上添加单步voter（链接新的
    /// node 的传输优先 - 请参阅`joinNode`）。
    pub fn proposeConfAdd(self: *Cluster, node: NodeID, addr: []const u8) !ConfResult {
        return self.proposeConf(.add, node, addr);
    }

    /// 建议对当前leader进行单步voter删除。
    pub fn proposeConfRemove(self: *Cluster, node: NodeID) !ConfResult {
        return self.proposeConf(.remove, node, "");
    }

    fn proposeConf(self: *Cluster, op: types.ConfOp, node: NodeID, addr: []const u8) !ConfResult {
        const lid = self.leader() orelse return error.NoLeader;
        const ldr = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        const idx = ldr.proposeConfChange(op, node, addr, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        return .{ .leader = lid, .index = idx };
    }

    /// 将 node 添加到集群传输作为 NON-VOTER，持久化
    /// `initial_voters`（当前成员资格）作为其配置：如下
    /// log 被动地——从不竞选——直到conf 做出承诺的改变
    /// 补充道。这反映了生产连接语义（新鲜的node
    /// 不得为尚未承认的集群发明自投票）。
    pub fn joinNode(self: *Cluster, id: NodeID, initial_voters: []const types.Voter) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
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
        // 首先在磁盘上为 voter 表播种：Node.open 更喜欢持久化
        // 选民对其参数进行投票，因此node 开启WITHOUT 自我投票。
        {
            const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
            defer db.close();
            try persist.saveVoters(kv_mod.fromDb(db), gpa, 0, initial_voters);
        }
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    /// 当前leader 的voter 列表的Snapshot（拥有；已排序）。
    pub fn currentVoters(self: *Cluster, gpa: std.mem.Allocator) ![]types.Voter {
        const lid = self.leader() orelse return error.NoLeader;
        return self.nodes.get(lid).?.voters(gpa);
    }

    /// 勾选直到某些node 已提交`index`。
    pub fn waitCommitted(self: *Cluster, index: Index, max_rounds: usize) !void {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                if (kv.value_ptr.*.log.commit_index >= index) return;
            }
            try self.tick();
        }
        return error.Timeout;
    }

    /// 勾选直到应用leader的CURRENT配置的每个voter
    /// `index`（有界）。
    ///
    /// 有意的成员意识：在conf更改后，删除节点否
    /// 不再接收条目（他们的 applied_index 冻结）并加入
    /// 节点仍在追赶，所以“每个直播node”也是如此
    /// 严格（删除落后者超时）和太宽松（加入
    /// 非voter可以满足quorum计数）。 leader 是
    /// 已提交配置的权限； IT 中的 quorum 必须已申请。
    pub fn waitApplied(self: *Cluster, index: Index, max_rounds: usize) !void {
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            const lid = self.leader();
            if (lid) |leader_id| {
                const ldr = self.nodes.get(leader_id).?;
                const quorum = ldr.clusterSize() / 2 + 1;
                var checked: usize = 0;
                var done = true;
                var it = self.nodes.iterator();
                while (it.next()) |kv| {
                    const id = kv.key_ptr.*;
                    if (!self.isUp(id)) continue;
                    if (self.isolated.contains(id)) continue;
                    if (!ldr.voter_addrs.contains(id)) continue;
                    checked += 1;
                    if (kv.value_ptr.*.applied_index < index) done = false;
                }
                if (checked >= quorum and done) return;
            }
            try self.tick();
        }
        return error.Timeout;
    }

    /// 从当前leader（有界）进行完全线性化读取。
    pub fn readOnLeader(self: *Cluster, command: []const u8, max_rounds: usize) ![]u8 {
        const lid = self.leader() orelse return error.NoLeader;
        const node = self.nodes.get(lid).?;
        const id = self.next_req_id;
        self.next_req_id += 1;
        node.clientRead(command, types.local_client, id) catch |err| switch (err) {
            error.NotLeader => return error.NoLeader,
            else => |e| return e,
        };
        const Outcome = enum { pending, ok, aborted, unexpected };
        var i: usize = 0;
        while (i < max_rounds) : (i += 1) {
            try self.tick();
            var outcome: Outcome = .pending;
            var out: []u8 = &.{};
            var it = self.nodes.iterator();
            while (it.next()) |kv| {
                if (!self.isUp(kv.key_ptr.*)) continue;
                var resps = kv.value_ptr.*.takeResponses();
                defer resps.deinit(self.allocator);
                // 每个耗尽的响应都被消耗一次。
                for (resps.items) |*r| {
                    defer r.deinit(self.allocator);
                    if (outcome != .pending or r.id != id) continue;
                    switch (r.response) {
                        .read => |b| {
                            out = self.allocator.dupe(u8, b) catch {
                                outcome = .aborted;
                                continue;
                            };
                            outcome = .ok;
                        },
                        .err => outcome = .aborted,
                        else => outcome = .unexpected,
                    }
                }
            }
            switch (outcome) {
                .pending => {},
                .ok => return out,
                .aborted => return error.Aborted,
                .unexpected => return error.UnexpectedResponse,
            }
        }
        return error.Timeout;
    }

    /// 崩溃node：关闭句柄，保留其目录以供重新启动。
    pub fn kill(self: *Cluster, id: NodeID) !void {
        const kv = self.nodes.fetchRemove(id) orelse return error.UnknownNode;
        kv.value.close();
        const skv = self.stores.fetchRemove(id).?;
        skv.value.close();
        const dkv = self.dbs.fetchRemove(id).?;
        dkv.value.close();
        try self.down.put(self.allocator, id, {});
    }

    /// 从磁盘状态重新启动被杀死的node。
    pub fn restart(self: *Cluster, id: NodeID) !void {
        if (self.nodes.contains(id)) return error.AlreadyUp;
        _ = self.down.fetchRemove(id);
        const dirname = self.dirs.get(id) orelse return error.UnknownNode;
        const gpa = self.allocator;
        const db = try db_mod.DB.open(gpa, self.io, dirname, db_mod.Options.forTests());
        errdefer db.close();
        try self.dbs.put(gpa, id, db);
        errdefer _ = self.dbs.fetchRemove(id);
        const store = try store_mod.FurnaceStateMachine.open(gpa, kv_mod.fromDb(db));
        errdefer store.close();
        try self.stores.put(gpa, id, store);
        errdefer _ = self.stores.fetchRemove(id);
        const peers = try self.peerList(id);
        defer gpa.free(peers);
        const node = try Node.open(gpa, id, peers, self.config, store.stateMachine(), kv_mod.fromDb(db), self.seed + id, self.now_ms);
        errdefer node.close();
        try self.nodes.put(gpa, id, node);
    }

    /// 对称地将一个node分开（两个方向都丢弃）。
    pub fn isolate(self: *Cluster, id: NodeID) !void {
        try self.isolated.put(self.allocator, id, {});
    }

    /// 通过将之前隔离的 node 从
    /// 孤立的集合。
    /// 为什么：heal 是`isolate` 的倒数；一旦移除，两个方向
    /// message 流在下一个 `tick`/`deliver` 上恢复。
    /// 契约：如果`id`从未被隔离，则无操作；永不失败；不
    /// 复活被杀死的node（使用`restart`）。
    /// 交互：仅改变`isolated`地图； node 活跃度 (`down`)
    /// 未受影响。
    pub fn heal(self: *Cluster, id: NodeID) void {
        _ = self.isolated.fetchRemove(id);
    }

    /// 耗尽一个node已完成的客户端响应（调用者释放列表外壳；
    /// 条目被移出并且必须由调用者定义）。
    pub fn takeResponses(self: *Cluster, id: NodeID) std.ArrayList(message.ClientResponse) {
        const node = self.nodes.get(id) orelse return .empty;
        return node.takeResponses();
    }

    /// 从一个node 的状态机直接（可能是过时的）读取。
    pub fn readLocal(self: *Cluster, id: NodeID, command: []const u8) ![]u8 {
        const store = self.stores.get(id) orelse return error.UnknownNode;
        var sm = store.stateMachine();
        return sm.read(sm.ctx, command);
    }
};

// 环回快速定时（NOT 生产）：与挂钟行为相同
// 旧的 10/20/4-tick 配置约为 2ms 泵。 Config 中的生产默认值
// 保持WAN-理智；无论哪种方式，模拟器都是与时间无关的。
const test_config: Config = .{
    .election_timeout_min_ms = 40,
    .election_timeout_max_ms = 80,
    .heartbeat_interval_ms = 10,
    .max_append_entries = 100,
    .snapshot_threshold = 0, // 除非测试选择加入，否则禁用
    // Snapshot 重新发送需要在测试截止日期内完成（生产
    // 默认是几十秒）；这里是逻辑时钟，所以 200ms = 20 个时钟周期。
    .snapshot_retry_ms = 200,
};

fn openTestCluster(gpa: std.mem.Allocator, io: std.Io, base_dir: []const u8, n: usize, seed: u64) !*Cluster {
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base_dir) catch {};
    return Cluster.open(gpa, io, base_dir, n, test_config, seed);
}

fn writeKeys(c: *Cluster, gpa: std.mem.Allocator, start: usize, count: usize) !void {
    var i: usize = 0;
    while (i < count) : (i += 1) {
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "k{d:0>3}", .{start + i});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{start + i});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
    }
}

fn readKey(c: *Cluster, gpa: std.mem.Allocator, id: NodeID, key: []const u8) !?[]u8 {
    const q = try store_mod.encodeGet(gpa, key);
    defer gpa.free(q);
    const raw = try c.readLocal(id, q);
    defer gpa.free(raw);
    if (raw.len < 1 or raw[0] == 0) return null;
    const vl = try util.decodeUvarint(raw[1..]);
    const vs = try util.checkedSlice(raw, 1 + vl.len, vl.value);
    return try gpa.dupe(u8, vs);
}

test "cluster single node elects and serves" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c1-001";
    var c = try openTestCluster(gpa, io, base, 1, 11);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(60);
    try std.testing.expectEqual(@as(NodeID, 1), lid);
    const op = try store_mod.encodeSet(gpa, "hello", "world");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 100);
    try c.waitApplied(p.index, 100);
    const q = try store_mod.encodeGet(gpa, "hello");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 100);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqualStrings("world", got[2..]);
    // 来自leader 的状态。
    const node = c.nodes.get(lid).?;
    try node.clientStatus(types.local_client, 999);
    try c.tickN(5);
    var resps = c.takeResponses(lid);
    defer {
        for (resps.items) |*r| r.deinit(gpa);
        resps.deinit(gpa);
    }
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expect(resps.items[0].response == .status);
    try std.testing.expectEqual(lid, resps.items[0].response.status.leader);
    // 指标观察到同样的故事：一次选举获胜，条目被应用，
    // 一读完，心跳就流淌（单node仍然在打勾）。
    const m = c.raftMetrics();
    try std.testing.expectEqual(@as(u64, 1), m.elections_won);
    try std.testing.expect(m.elections_started >= 1);
    try std.testing.expect(m.entries_applied >= 2); // noop + 写
    try std.testing.expectEqual(@as(u64, 1), m.reads_served);
}

test "cluster three nodes elect one leader" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c3-001";
    var c = try openTestCluster(gpa, io, base, 3, 22);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    // 恰好是一个leader，所有条款都一致。
    var leaders: usize = 0;
    var term: u64 = 0;
    var it = c.nodes.iterator();
    while (it.next()) |kv| {
        if (kv.value_ptr.*.isLeader()) leaders += 1;
        if (term == 0) {
            term = kv.value_ptr.*.term;
        } else {
            try std.testing.expectEqual(term, kv.value_ptr.*.term);
        }
    }
    try std.testing.expectEqual(@as(usize, 1), leaders);
    _ = lid;
    // 追随者在心跳后知道leader。
    try c.tickN(8);
    var it2 = c.nodes.iterator();
    while (it2.next()) |kv| {
        if (kv.value_ptr.*.isLeader()) continue;
        try std.testing.expectEqual(c.leader(), kv.value_ptr.*.leaderId());
    }
}

test "cluster replicates to all nodes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c3repl-001";
    var c = try openTestCluster(gpa, io, base, 3, 33);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 10);
    // 每个node（包括关注者，直接阅读）汇聚。
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k007")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v7", v);
    }
}

test "cluster forwards follower client requests" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cfwd-001";
    var c = try openTestCluster(gpa, io, base, 3, 44);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try c.tickN(8); // 让关注者了解leader
    // 选择一个follower并注入客户端请求envelope作为线束。
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const follower = c.nodes.get(fid).?;
    try std.testing.expect(follower.leaderId() != null);
    const op = try store_mod.encodeSet(gpa, "fw", "1");
    defer gpa.free(op);
    try follower.receive(.{
        .from = types.local_client,
        .to = fid,
        .term = follower.term,
        .message = .{ .client_request = .{ .reply_to = types.local_client, .id = 4242, .request = .{ .write = try gpa.dupe(u8, op) } } },
    });
    // 运行直到follower完成转发的写入。
    var done = false;
    var i: usize = 0;
    while (i < 200 and !done) : (i += 1) {
        try c.tick();
        var resps = c.takeResponses(fid);
        defer resps.deinit(gpa);
        for (resps.items) |*r| {
            if (r.id == 4242) {
                try std.testing.expect(r.response == .write);
                r.deinit(gpa);
                done = true;
            } else {
                r.deinit(gpa);
            }
        }
    }
    try std.testing.expect(done);
    const v = (try readKey(c, gpa, lid, "fw")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("1", v);
}

test "cluster re-elects after leader kill and heals on restart" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-ckill-001";
    var c = try openTestCluster(gpa, io, base, 3, 55);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid1 = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 5);
    try c.kill(lid1);
    const lid2 = try c.runUntilLeader(150);
    try std.testing.expect(lid2 != lid1);
    try writeKeys(c, gpa, 5, 5);
    // 重新启动旧的leader；它必须赶上而不偏离。
    try c.restart(lid1);
    try c.tickN(120);
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k009")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v9", v);
    }
    // 又是一个leader。
    try std.testing.expect(c.leader() != null);
}

test "cluster minority stalls while majority proceeds" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cpart-001";
    var c = try openTestCluster(gpa, io, base, 3, 66);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    // 隔离follower：majority 不断提交。
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    try c.isolate(fid);
    try writeKeys(c, gpa, 3, 4);
    // 孤立的node 已经过时了。
    const stale = try readKey(c, gpa, fid, "k006");
    try std.testing.expect(stale == null);
    if (stale) |s| gpa.free(s);
    // 治愈：陈旧的node收敛（条款首先解决）。
    c.heal(fid);
    try c.tickN(150);
    const v = (try readKey(c, gpa, fid, "k006")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v6", v);
    try std.testing.expect(c.leader() != null);
}

test "cluster snapshot transfers to lagging follower" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-csnap-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 8;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 77);
    defer c.close();
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 5);
    // 隔离follower，然后推进majority过去的快照。
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    try c.isolate(fid);
    try writeKeys(c, gpa, 5, 40);
    // Leader通过快照压缩了它的log。
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.base_index > 0);
    c.heal(fid);
    // 滞后follower 收敛（snapshot 安装 + 追赶）。
    try c.tickN(300);
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "k044")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v44", v);
    }
    const healed = c.nodes.get(fid).?;
    try std.testing.expect(healed.log.base_index > 0);
    // 终止+重新启动leader：snapshot 状态必须在重新启动后继续存在。
    const lid3 = c.leader().?;
    try c.kill(lid3);
    try c.restart(lid3);
    try c.tickN(200);
    try std.testing.expect(c.leader() != null);
    const rebooted = c.nodes.get(lid3).?;
    try std.testing.expect(rebooted.log.base_index > 0);
    var jd: NodeID = 1;
    while (jd <= 3) : (jd += 1) {
        const v = (try readKey(c, gpa, jd, "k044")).?;
        defer gpa.free(v);
        try std.testing.expectEqualStrings("v44", v);
    }
}

test "cluster conf change adds a voter end-to-end" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cadd-001";
    var c = try openTestCluster(gpa, io, base, 3, 31);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    // 加入node以NON-voter开始，并以实时配置为种子：
    // 被动地跟随并且从不为它不属于的集群活动。
    const voters = try c.currentVoters(gpa);
    defer Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const joined = c.nodes.get(4).?;
    try std.testing.expect(!joined.isVoter());
    // 单步添加提交并在各处激活。
    const add = try c.proposeConfAdd(4, "10.0.0.4:9004");
    try c.waitCommitted(add.index, 300);
    try c.waitApplied(add.index, 300);
    // waitApplied 可能会在node 4 拥有该条目之前返回OLD 配置
    // （leader 仅在应用添加本身后才开始复制）：
    // 勾选直到新的voter 申请了自己的许可。
    var spins: usize = 0;
    while (!joined.isVoter() and spins < 300) : (spins += 1) try c.tick();
    try std.testing.expect(joined.isVoter());
    try std.testing.expectEqual(@as(usize, 4), c.nodes.get(c.leader().?).?.clusterSize());
    // 新的voter复制并提供读取服务。
    try writeKeys(c, gpa, 3, 3);
    const v = (try readKey(c, gpa, 4, "k005")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v5", v);
    // 成员资格（带有conf地址）在重新启动后仍然存在：持久的选民
    // 赢得启动时对等参数。
    try c.kill(4);
    try c.restart(4);
    try c.tickN(60);
    const rebooted = c.nodes.get(4).?;
    try std.testing.expect(rebooted.isVoter());
    const v2 = (try readKey(c, gpa, 4, "k005")).?;
    defer gpa.free(v2);
    try std.testing.expectEqualStrings("v5", v2);
}

test "cluster conf change removes a follower and it stays out" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-crm-001";
    var c = try openTestCluster(gpa, io, base, 3, 41);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const rm = try c.proposeConfRemove(fid);
    try c.waitCommitted(rm.index, 300);
    try c.waitApplied(rm.index, 300);
    try std.testing.expectEqual(@as(usize, 2), c.nodes.get(lid).?.clusterSize());
    try std.testing.expect(!c.nodes.get(lid).?.voter_addrs.contains(fid));
    // 一旦删除提交，被删除的 node 就会停止接收
    // leader（commit信息仅流向当前选民），因此可能
    // 永远不会了解它自己的删除 - 标准 Raft 让它继续运行
    // 但没有牙齿：最新规则否认它的每一次投票（任何
    // 提交删除的 voter 具有更长的 log)，因此它只能
    // 撞条款，永远赢不了。运营商将其退役；在这里做。
    try c.kill(fid);
    try c.tickN(120);
    try std.testing.expect(c.leader() != null);
    // 幸存的两人仍然承诺。
    try writeKeys(c, gpa, 3, 2);
}

test "cluster leader removing itself hands off to the survivors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cself-001";
    var c = try openTestCluster(gpa, io, base, 3, 51);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    const rm = try c.proposeConfRemove(lid);
    try c.waitCommitted(rm.index, 300);
    // 它在 apply 上下降（客户端中止可见）；幸存者选举。
    try c.tickN(120);
    const old = c.nodes.get(lid).?;
    try std.testing.expect(!old.isLeader());
    try std.testing.expect(!old.isVoter());
    const lid2 = try c.runUntilLeader(300);
    try std.testing.expect(lid2 != lid);
    try std.testing.expectEqual(@as(usize, 2), c.nodes.get(lid2).?.clusterSize());
    try writeKeys(c, gpa, 3, 2);
}

test "cluster snapshot install carries membership to a new voter" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-csnapmem-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 8;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 61);
    defer c.close();
    _ = try c.runUntilLeader(100);
    try writeKeys(c, gpa, 0, 3);
    const voters = try c.currentVoters(gpa);
    defer Node.freeVoters(gpa, voters);
    try c.joinNode(4, voters);
    const add = try c.proposeConfAdd(4, "10.0.0.4:9004");
    try c.waitCommitted(add.index, 300);
    try c.waitApplied(add.index, 300);
    // 当majority压缩超过其位置时，杀死新的voter。
    try c.kill(4);
    try writeKeys(c, gpa, 3, 40);
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.base_index > add.index);
    try c.restart(4);
    try c.tickN(600);
    const joiner = c.nodes.get(4).?;
    try std.testing.expect(joiner.isVoter());
    const v = (try readKey(c, gpa, 4, "k042")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("v42", v);
}

test "cluster dedups retried client writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cdedup-001";
    var c = try openTestCluster(gpa, io, base, 3, 71);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const leader = c.nodes.get(lid).?;
    const op = try store_mod.encodeSet(gpa, "dk", "dv");
    defer gpa.free(op);
    const idx = try leader.propose(op, types.local_client, 9001);
    // 飞行中重试：大声拒绝，不附加。
    try std.testing.expectError(error.RequestInFlight, leader.propose(op, types.local_client, 9001));
    try c.waitCommitted(idx, 200);
    try c.waitApplied(idx, 200);
    // 丢弃答案（模拟丢失/丢失的客户端响应）。
    {
        var lost = leader.takeResponses();
        defer lost.deinit(gpa);
        for (lost.items) |*r| r.deinit(gpa);
    }
    // 使用 SAME id 重试，但 DIFFERENT 命令会重播缓存的内容
    // 结果：相同index，零新log 条目，没有重新应用。
    const op2 = try store_mod.encodeSet(gpa, "dk2", "nope");
    defer gpa.free(op2);
    const last_before = leader.log.lastIndex();
    const idx2 = try leader.propose(op2, types.local_client, 9001);
    try std.testing.expectEqual(idx, idx2);
    try std.testing.expectEqual(last_before, leader.log.lastIndex());
    var resps = leader.takeResponses();
    defer resps.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expectEqual(@as(u64, 9001), resps.items[0].id);
    try std.testing.expect(resps.items[0].response == .write);
    for (resps.items) |*r| r.deinit(gpa);
    try std.testing.expect(leader.metrics.requests_deduped >= 2);
}

test "cluster dedups retried forwarded requests" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cfwd-001";
    var c = try openTestCluster(gpa, io, base, 3, 81);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    var fid: NodeID = 1;
    while (fid <= 3) : (fid += 1) {
        if (fid != lid) break;
    }
    const follower = c.nodes.get(fid).?;
    const leader = c.nodes.get(lid).?;
    const last_before = leader.log.lastIndex();
    // 在任何刻度之前注入相同的客户端请求两次：follower
    // 转发一次（假定在飞行中进行窗口内重试）并且
    // leader 的重复数据删除可阻止任何重复 — 一个 log 条目，一个答案。
    var copies: usize = 0;
    while (copies < 2) : (copies += 1) {
        const env = message.Envelope{
            .from = types.local_client,
            .to = fid,
            .term = follower.term,
            .message = .{ .client_request = .{
                .reply_to = types.local_client,
                .id = 777,
                .request = .{ .write = try store_mod.encodeSet(gpa, "fk", "fv") },
            } },
        };
        try follower.receive(env);
    }
    try c.tickN(300);
    try std.testing.expectEqual(last_before + 1, leader.log.lastIndex());
    var resps = follower.takeResponses();
    defer resps.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), resps.items.len);
    try std.testing.expectEqual(@as(u64, 777), resps.items[0].id);
    for (resps.items) |*r| r.deinit(gpa);
    // leader 删除了正在运行的重复项（follower 也可能
    // 已经压制了）。至少有一个node看到了重复的内容。
    try std.testing.expect(leader.metrics.requests_deduped + follower.metrics.requests_deduped >= 1);
    const v = (try readKey(c, gpa, fid, "fk")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("fv", v);
}

test "cluster linearizable reads see committed writes" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cread-001";
    var c = try openTestCluster(gpa, io, base, 3, 88);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "rk", "rv");
    defer gpa.free(op);
    const p = try c.propose(op);
    try c.waitCommitted(p.index, 200);
    const q = try store_mod.encodeGet(gpa, "rk");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 200);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 1);
    try std.testing.expectEqualStrings("rv", got[2..]);
}

test "cluster uncommitted write is lost on leader failover" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cquorum-001";
    var c = try openTestCluster(gpa, io, base, 3, 101);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "q", "1");
    defer gpa.free(op);
    const p = try c.propose(op);
    // 在任何复制轮运行之前杀死leader：写入已达到
    // 只有一个node，因此新的majority 必须NOT 将其视为已提交。
    try c.kill(lid);
    const lid2 = try c.runUntilLeader(150);
    try std.testing.expect(lid2 != lid);
    const q = try store_mod.encodeGet(gpa, "q");
    defer gpa.free(q);
    const got = try c.readOnLeader(q, 200);
    defer gpa.free(got);
    try std.testing.expect(got[0] == 0); // 缺席：从未承诺
    _ = p;
}

test "cluster two nodes commit only with both" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-c2quorum-002";
    var c = try openTestCluster(gpa, io, base, 2, 102);
    defer {
        c.close();
        std.Io.Dir.cwd().deleteTree(io, base) catch {};
    }
    const lid = try c.runUntilLeader(100);
    const op = try store_mod.encodeSet(gpa, "q", "1");
    defer gpa.free(op);
    const p = try c.propose(op);
    // 当 follower 可达时，写入会正常提交。
    try c.waitCommitted(p.index, 200);
    try c.waitApplied(p.index, 200);
    const other: NodeID = if (lid == 1) 2 else 1;
    const v = (try readKey(c, gpa, other, "q")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("1", v);
    // 隔离 follower 会拖延进一步的提交（上中位数会
    // 仅在 leader 上错误地commit）。
    try c.isolate(other);
    const op2 = try store_mod.encodeSet(gpa, "q", "2");
    defer gpa.free(op2);
    const p2 = try c.propose(op2);
    var i: usize = 0;
    while (i < 30) : (i += 1) try c.tick();
    const leader = c.nodes.get(c.leader().?).?;
    try std.testing.expect(leader.log.commit_index < p2.index);
    c.heal(other);
    try c.waitCommitted(p2.index, 200);
}

// 确定性混沌：种子故障（终止/重新启动/分区）交错
// 进行写入，然后完全收敛+指标断言。故障有
// 有界（最多向下一个node），因此majority总是存在于某处；每一个
// 容易出错的步骤有一个圆帽，因此测试无法悬挂。
test "cluster chaos converges with metrics" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-cchaos-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.snapshot_threshold = 16;
    // 种子扫描：FURNACE_SEED=0 保持烘焙场景位相同。
    const seed = util.testSeed(io, gpa);
    var c = try Cluster.open(gpa, io, base, 3, cfg, if (seed == 0) 20240 else seed);
    defer c.close();

    const Prng = struct {
        s: u64,
        fn below(self: *@This(), n: usize) usize {
            var x = self.s;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.s = x;
            return @as(usize, @intCast((x *% 2685821657736338717) % @as(u64, @intCast(n))));
        }
    };
    var rng = Prng{ .s = if (seed == 0) 0xC0FFEE else seed *% 0x9e3779b97f4a7c15 };
    // Acked 写入每个 node 最终必须显示（键 -> 拥有的值）。
    var expected: std.StringHashMapUnmanaged([]u8) = .empty;
    defer {
        var it = expected.iterator();
        while (it.next()) |kv| {
            gpa.free(kv.key_ptr.*);
            gpa.free(kv.value_ptr.*);
        }
        expected.deinit(gpa);
    }
    // 曾经提出的每个密钥（已确认或未确认）：仅用于跨node
    // 收敛，绝不是为了精确值。超时的写入可能仍然有
    // 后来达到了majority和commit，所以对未确认的确切断言
    // 写入不健全；节点间的一致才是真正的不变量。
    var touched: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var it2 = touched.iterator();
        while (it2.next()) |kv| gpa.free(kv.key_ptr.*);
        touched.deinit(gpa);
    }
    const noteTouched = struct {
        fn f(
            gpa2: std.mem.Allocator,
            touched2: *std.StringHashMapUnmanaged(void),
            key: []const u8,
        ) !void {
            if (touched2.contains(key)) return;
            try touched2.put(gpa2, try gpa2.dupe(u8, key), {});
        }
    }.f;
    var down: [3]bool = .{ false, false, false };
    var down_count: usize = 0;
    var isolated: [3]bool = .{ false, false, false };
    var ver: usize = 0;

    // 第 1 阶段：选举，然后 10 次确认写入。
    _ = try c.runUntilLeader(200);
    var kidx: usize = 0;
    while (kidx < 10) : (kidx += 1) {
        ver += 1;
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{kidx});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        try noteTouched(gpa, &touched, k);
    }

    // 第 2 阶段：DISJOINT 键范围内的 120 轮种子混沌
    // (ck100+): 超时写入可能会commit 稍后，所以混乱的键得到
    // 仅收敛断言——从不精确那些可能发生冲突的断言
    // 带 1/3 相固定键。
    var round: usize = 0;
    var key_cursor: usize = 100;
    const nkeys = 20;
    while (round < 120) : (round += 1) {
        // 确定性leader在混乱中杀死一次，以强制重新选举。
        if (round == 60) {
            if (c.leader()) |lid| {
                if (down_count == 0) {
                    try c.kill(lid);
                    down[lid - 1] = true;
                    down_count += 1;
                }
            }
        }
        const r = rng.below(100);
        if (r < 30) {
            // 写（短暂地等待；总是接触，从不准确：
            // 超时写入稍后仍可能commit）。
            const k = 100 + (key_cursor % nkeys);
            key_cursor += 1;
            ver += 1;
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const ks = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{k});
            const vs = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
            const op = try store_mod.encodeSet(gpa, ks, vs);
            defer gpa.free(op);
            const p = c.propose(op) catch {
                try noteTouched(gpa, &touched, ks);
                try c.tickN(2);
                continue;
            };
            // 无论结果如何都感动；仅在确认时才记录准确值
            // （超时写入稍后仍可能commit - 请参阅上面的注释）。
            try noteTouched(gpa, &touched, ks);
            c.waitApplied(p.index, 25) catch {
                try c.tickN(2);
                continue;
            };
            // 已确认：替换任何先前的期望（仅限拥有的副本；
            // 堆栈缓冲区`ks`/`vs` 永远不会进入映射）。
            if (expected.fetchRemove(ks)) |old| {
                gpa.free(old.key);
                gpa.free(old.value);
            }
            try expected.put(gpa, try gpa.dupe(u8, ks), try gpa.dupe(u8, vs));
            try c.tickN(2);
        } else if (r < 40) {
            // 杀死（一次最多击倒一个）。
            if (down_count > 0) {
                try c.tickN(2);
                continue;
            }
            const id: NodeID = @intCast(rng.below(3) + 1);
            if (!c.nodes.contains(id)) {
                try c.tickN(2);
                continue;
            }
            c.kill(id) catch {
                try c.tickN(2);
                continue;
            };
            down[id - 1] = true;
            down_count += 1;
            try c.tickN(3);
        } else if (r < 50) {
            // 重新启动node。
            var id: ?NodeID = null;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (down[i]) {
                    id = @intCast(i + 1);
                    break;
                }
            }
            if (id) |nid| {
                c.restart(nid) catch {};
                down[nid - 1] = false;
                down_count -= 1;
            }
            try c.tickN(3);
        } else if (r < 60) {
            // 隔离一个随机向上的、非隔离的node。
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                const nid: NodeID = @intCast(i + 1);
                if (!down[i] and !isolated[i] and c.nodes.contains(nid)) {
                    cands[nc] = nid;
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.isolate(pick) catch {};
                isolated[pick - 1] = true;
            }
            try c.tickN(3);
        } else if (r < 70) {
            // 治愈一个随机孤立的node。
            var cands: [3]NodeID = .{ 0, 0, 0 };
            var nc: usize = 0;
            var i: usize = 0;
            while (i < 3) : (i += 1) {
                if (isolated[i]) {
                    cands[nc] = @intCast(i + 1);
                    nc += 1;
                }
            }
            if (nc > 0) {
                const pick = cands[rng.below(nc)];
                c.heal(pick);
                isolated[pick - 1] = false;
            }
            try c.tickN(5);
        } else {
            try c.tickN(3);
        }
    }

    // 第三阶段：治愈+重新开始一切，选择，解决，验证。
    {
        var i: usize = 0;
        while (i < 3) : (i += 1) {
            const nid: NodeID = @intCast(i + 1);
            if (isolated[i]) {
                c.heal(nid);
                isolated[i] = false;
            }
            if (down[i]) {
                c.restart(nid) catch {};
                down[i] = false;
                down_count -= 1;
            }
        }
    }
    _ = try c.runUntilLeader(300);
    // 阶段 2.5：确定性 snapshot 演练。隔离一个follower
    // 30 次确认写入（> snapshot 阈值 16），然后修复它：其
    // next_index最终位于leader的压实底座后面，迫使
    // 真正的snapshot 追赶转移。没有这个，快速的时机就能治愈
    // 通过 AppendEntries 和下面的 snapshot 计数器保持的每个滞后
    // 零——演习保留了“混沌练习快照”的证据
    // 确定性的而不是时机幸运的。
    {
        // 前提条件（由上面第 3 阶段建立）：所有节点均已启动，
        // 一个真正的quorum支持的leader。隔离 follower 30 个确认
        // 当另外两个人继续写的时候，就继续写。
        const lid = c.leader() orelse return error.NoLeader;
        var lagger: NodeID = 0;
        var id: NodeID = 1;
        while (id <= 3) : (id += 1) {
            if (id != lid) {
                lagger = id;
                break;
            }
        }
        try std.testing.expect(lagger != 0);
        try c.isolate(lagger);
        isolated[lagger - 1] = true;
        var w: usize = 0;
        while (w < 30) : (w += 1) {
            ver += 1;
            var kb: [32]u8 = undefined;
            var vb: [32]u8 = undefined;
            const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{200 + w});
            const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
            const op = try store_mod.encodeSet(gpa, k, v);
            defer gpa.free(op);
            try noteTouched(gpa, &touched, k);
            const p = try c.propose(op);
            try c.waitCommitted(p.index, 300);
            try c.waitApplied(p.index, 300);
            if (expected.fetchRemove(k)) |old| {
                gpa.free(old.key);
                gpa.free(old.value);
            }
            try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        }
        c.heal(lagger);
        isolated[lagger - 1] = false;
        try c.tickN(5);
    }
    var f: usize = 0;
    while (f < 5) : (f += 1) {
        ver += 1;
        var kb: [32]u8 = undefined;
        var vb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "ck{d:0>3}", .{30 + f});
        const v = try std.fmt.bufPrint(&vb, "v{d}", .{ver});
        const op = try store_mod.encodeSet(gpa, k, v);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 200);
        try c.waitApplied(p.index, 200);
        try expected.put(gpa, try gpa.dupe(u8, k), try gpa.dupe(u8, v));
        try noteTouched(gpa, &touched, k);
    }
    // 一次线性化读取（也证明 reads_served 移动）。
    {
        const q = try store_mod.encodeGet(gpa, "ck000");
        defer gpa.free(q);
        const got = try c.readOnLeader(q, 200);
        defer gpa.free(got);
        try std.testing.expect(got[0] == 1);
    }
    // 停顿：每个node都会应用任何人应用的所有内容。
    {
        var max_applied: u64 = 0;
        var it = c.nodes.iterator();
        while (it.next()) |kv| {
            max_applied = @max(max_applied, kv.value_ptr.*.applied_index);
        }
        try c.waitApplied(max_applied, 300);
    }
    // 解决：“all >= max”就NOT足够了——leader可以apply超出max
    // 当追随者追赶上来时，在该窗口中获取的阅读内容出现分歧
    // 一个健康的集群。等到应用的索引完全停止移动。
    {
        var quiet: usize = 0;
        var rounds: usize = 0;
        var prev = [_]u64{ 0, 0, 0 };
        var first = true;
        while (quiet < 3 and rounds < 200) : (rounds += 1) {
            try c.tickN(10);
            var cur = [_]u64{ 0, 0, 0 };
            var it = c.nodes.iterator();
            while (it.next()) |kv| {
                const i = kv.key_ptr.* - 1;
                if (i < 3) cur[i] = kv.value_ptr.*.applied_index;
            }
            if (!first and std.mem.eql(u64, &prev, &cur)) {
                quiet += 1;
            } else {
                quiet = 0;
            }
            prev = cur;
            first = false;
        }
        try std.testing.expect(quiet == 3);
    }
    // 每个触摸键的完全收敛：AUDIT所有不匹配
    // 首先（确定性取证记录），然后断言。
    {
        var mismatches: usize = 0;
        var tit = touched.iterator();
        while (tit.next()) |kv| {
            const vals = [_]?[]u8{
                if (readKey(c, gpa, 1, kv.key_ptr.*)) |v| v else |_| null,
                if (readKey(c, gpa, 2, kv.key_ptr.*)) |v| v else |_| null,
                if (readKey(c, gpa, 3, kv.key_ptr.*)) |v| v else |_| null,
            };
            defer for (vals) |v| if (v) |x| gpa.free(x);
            const s0: ?[]const u8 = vals[0];
            const s1: ?[]const u8 = vals[1];
            const s2: ?[]const u8 = vals[2];
            const eq01 = if (s0 == null and s1 == null) true else if (s0 != null and s1 != null) std.mem.eql(u8, s0.?, s1.?) else false;
            const eq02 = if (s0 == null and s2 == null) true else if (s0 != null and s2 != null) std.mem.eql(u8, s0.?, s2.?) else false;
            if (!eq01 or !eq02) {
                mismatches += 1;
                std.debug.print("MISMATCH key={s} n1={?s} n2={?s} n3={?s} applied={d},{d},{d}\n", .{
                    kv.key_ptr.*,
                    s0,
                    s1,
                    s2,
                    c.nodes.get(1).?.applied_index,
                    c.nodes.get(2).?.applied_index,
                    c.nodes.get(3).?.applied_index,
                });
            }
        }
        try std.testing.expectEqual(@as(usize, 0), mismatches);
    }
    // 精确值仅适用于已确认的写入。
    {
        var eit = expected.iterator();
        while (eit.next()) |kv| {
            const got = try readKey(c, gpa, 1, kv.key_ptr.*);
            defer if (got) |x| gpa.free(x);

            try std.testing.expect(got != null);
            try std.testing.expectEqualStrings(kv.value_ptr.*, got.?);
        }
    }
    // 指标在每个轴上移动。
    {
        const m = c.raftMetrics();
        try std.testing.expect(m.elections_won >= 2); // 初始+杀后
        try std.testing.expect(m.elections_started >= m.elections_won);
        try std.testing.expect(m.heartbeats_sent > 0);
        try std.testing.expect(m.appends_sent > 0);
        try std.testing.expect(m.entries_applied >= 15);
        try std.testing.expect(m.reads_served >= 1);
        try std.testing.expect(m.snapshots_sent + m.snapshots_installed >= 1);
    }
}

test "cluster splits batches by byte budget and converges" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-splitsend-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.max_append_entries = 100; // 计数上限永远不会绑定在这里......
    cfg.max_command_bytes = 256; // ...单个 ~209B 命令适合...
    cfg.max_append_bytes = 300; // ...但两个永远不适合（每个预计 273B）
    var c = try Cluster.open(gpa, io, base, 3, cfg, 92);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    // 十个~209B命令：每个复制轮只携带一个，所以
    // 收敛需要几轮——所有轮次都必须按顺序到达。
    var i: usize = 0;
    while (i < 10) : (i += 1) {
        var kb: [32]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "bk{d:0>3}", .{i});
        var vb: [200]u8 = undefined;
        @memset(&vb, @truncate('a' + i));
        const op = try store_mod.encodeSet(gpa, k, &vb);
        defer gpa.free(op);
        const p = try c.propose(op);
        try c.waitCommitted(p.index, 500);
        try c.waitApplied(p.index, 500);
    }
    var id: NodeID = 1;
    while (id <= 3) : (id += 1) {
        const v = (try readKey(c, gpa, id, "bk009")).?;
        defer gpa.free(v);
        try std.testing.expectEqual(@as(usize, 200), v.len);
    }
}

test "node open rejects incoherent size config" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-badcfg-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    defer dir.deleteTree(io, base) catch {};
    var cfg = test_config;
    cfg.max_command_bytes = 1 << 20;
    cfg.max_append_bytes = 1 << 10; // 预算<上限：永远无法取得进展
    try std.testing.expectError(error.InvalidConfig, Cluster.open(gpa, io, base, 1, cfg, 93));
}

test "cluster rejects oversized and reserved commands at admission" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-admit-001";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    // 小自定义上限：拒绝路径不需要兆字节来证明。
    var cfg = test_config;
    cfg.max_command_bytes = 1024;
    var c = try Cluster.open(gpa, io, base, 3, cfg, 91);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    // 超大：没有附加任何内容，log 未受影响，大声错误。
    const big = try gpa.alloc(u8, 1025);
    defer gpa.free(big);
    @memset(big, 'x');
    try std.testing.expectError(error.CommandTooLarge, c.propose(big));
    // 保留的第一个字节（持久魔法防护）：大声，从不附加。
    const forged = [_]u8{ types.reserved_cmd_byte, 1, 2, 3 };
    try std.testing.expectError(error.ReservedCommand, c.propose(&forged));
    // 之后集群健康：正常写入流程。
    try writeKeys(c, gpa, 0, 3);
}

test "cluster admits exactly-at-cap commands with default config" {
    // 真实 8MB 默认值的边界证明，在单个 node 上（一份副本
    // 在内存中而不是三个 - 相同的准入代码路径）。命令
    // 是 VALID KV 写入大小正好等于上限：encodeSet 框架是
    // 1 (kind) + 1 + key + L + value 其中 L = uvarint 值的长度
    // 长度，所以value_len = cap - 3 - key.len - L。故意NOT原始
    // bytes：这些将在状态机中失败并log警告，并且
    // 根据运行程序策略，警告级别输出失败`zig build test`。
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const base = "test-raft-admit-002";
    const dir = std.Io.Dir.cwd();
    dir.deleteTree(io, base) catch {};
    var c = try Cluster.open(gpa, io, base, 1, test_config, 94);
    defer {
        c.close();
        dir.deleteTree(io, base) catch {};
    }
    _ = try c.runUntilLeader(100);
    const cap = test_config.max_command_bytes;
    const key = "edge";
    const value_len = cap - 2 - key.len - 4; // 1 kind + 1 keylen + key + L(==4) + value == cap
    const val = try gpa.alloc(u8, value_len);
    defer gpa.free(val);
    @memset(val, 'y');
    const op = try store_mod.encodeSet(gpa, key, val);
    defer gpa.free(op);
    try std.testing.expectEqual(cap, op.len);
    const lid = c.leader().?;
    const idx = try c.nodes.get(lid).?.propose(op, types.local_client, 9001);
    try c.waitCommitted(idx, 200);
    try c.waitApplied(idx, 200);
    const back = (try readKey(c, gpa, 1, key)).?;
    defer gpa.free(back);
    try std.testing.expectEqual(value_len, back.len);
}
