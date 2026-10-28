//! 用于熔炉复制的 riak_core 式放置：一致哈希
//! 环、vnode 所有权、偏好列表、quorum 算术、覆盖范围
//! 订单和所有权移交迁移助手。
//!
//! #为什么需要“环”（一致哈希环）
//!
//! "哪个节点拥有哪个 key"必须是确定性函数,不能靠八卦/查表——否则
//! 节点视图有不同就会把相同的key写到两处。环把key的哈希到分区，
//! partition 固定拥有者;成员变更时只移动出行的partition,不是全量
//! 重分。Raft拥有成员(谁是voter);环只消费已提交的voter集,派生
//! 放置——共识与放置分离,各管各的。
//!
//! # 比喻:图书馆的分区目录
//!
//! 每个分区是书架分区，每个所有者是管理员。目录 (环) 决定"书
//! 应该放哪个分​​区、由谁管”；书（数据）本身不动，搬书是显式的交接。
//! 管理员 (voter) 变更时只重排目录，不搬书——搬书另走流程。
//!
//! 这是什么：“哪个node拥有哪个密钥”的*控制平面*。
//! Raft 拥有会员资格（voter）；戒指消耗确认
//! voter 设置 — 通过 `buildFromVoters`/`syncMembership` — 并导出
//! 确定性的放置。每个键都散列到一个分区
//! (`partitionForKey`);每个分区只有一个所有者 vnode；这
//! 从该分区向前走的前 N ​​个不同所有者形成
//! 偏好列表（`preflist` riak_core 协调员使用）。
//!
//! # 物理布局：环与handoff
//!
//! 分区 0..P-1，owners[p] = 分区 p 的所有者 vnode
//! partitionForKey(key) = Wyhash(key) % P
//! preferenceList(key) = 前N个不同所有者，从partitionForKey起顺时针
//!
//! Move {partition, from, to }：单位切换，from != to
//! HandoffBatch {keys: []KV, stats }keys 为new_owner应收的key集
//! PagedBatch { batch, next:?[]u8 } next = 最后TAKEN key (光标只前进)
//!
//! 保留控制键 (\x00 出口) 永不迁移, 计入 skipped_reserved
//!
//! 数据移动是显式的两阶段复制/验证/删除
//! 调用者选择的键命名空间（`collectHandoffKeys`、`applyHandoffKeys`、
//! `verifyHandoffKeys`、`deleteHandoffKeys`)，或逐页流式传输
//! (`collectHandoffKeysPaged`, `migrateHandoffPaged`) 带有键+字节预算
//! 并恢复光标。不存在跨商店原子移动——API 力量
//! 安全秩序而不是假装。
//! 保留的控制键（`0x00`前缀：Raft/复制元数据）是
//! 从未迁移过；他们被计数（`skipped_reserved`），从不默默无闻
//! 跳过了。
//!
//! 这是什么NOT：八卦、后台反熵线程、向量
//! 时钟，或新的存储引擎。 Quorum这里表示参数检查
//! 加上 ack 计数加上活动预列表（`Quorum`、`acksMet`、
//! `requireAliveTargets`);价值协调保持在现有水平
//! 期刊和Raft。向下标记是明确的 (`markDown`/`markUp`)：
//! 未知节点大声失败，`syncMembership` 修剪标记
//! 离开的成员，因此没有陈旧的“下降”在重新配置中幸存下来。
//!
//! 故障模型：故障停止加上显式下降标记。活体检测
//! 本身（谁宕机了）是调用者的工作——与其余部分相同的分配
//! 这棵树，其中 Raft 拥有分区，并且这些协议假设
//! 稳定、明确更新的成员资格视图。
//!
//! # Quorum 算术 (riak_core N/R/W)
//!
//! Quorum { n, r, w } r + w > n (构造时强制，否则WeakQuorum)
//! acksMet(acks, need) = acks >= need (need==0 视为未满足)
//!
//! 明确不做
//! - 不做闲话/后台反熵线程/闹时钟；
//!   - 不做新存储引擎 (只做放置控制面);
//! - 不做跨存储原子移动（API 强制复制→验证→删除顺序）；
//! - 不做活跃度推断（向下标记显式，未知节点大声失败）；
//! - 不要做超出claimOwners的扩缩容的自动数据平衡。
//!
//! 不变量
//! - owners.len == 分区，每个分区恰好有一个所有者；
//! - 将只列从 != 移动到 的分区；
//! - preferenceList 返回不同的所有者，顺时针；
//! - syncMembership/commitPlan只在舞台上通过后才改现场环；
//! - 向下标记只保留仍为所有者的成员(commitPlan修剪);
//! - 光标只前进，分页必终止。

const std = @import("std");
const kv_mod = @import("../kv/kv.zig");
const raft_types = @import("../raft/raft_types.zig");

/// Node 标识符（不透明 u64；0 永远不是有效成员）。
pub const NodeID = u64;
/// 环分区index (0..partitions-1)。
pub const Partition = u32;

/// 环形分区的上限：保留`owners`（每个分区一个ID）
/// 和交接计划有限。 riak_core 默认为 64； 4096 叶充足
/// 预留空间，不会因为拼写错误而分配千兆字节。
/// 环分区的硬上限（边界所有者/切换计划）。
pub const max_partitions: u32 = 4096;
/// 默认分区计数（riak_core-ish）。
pub const default_partitions: u32 = 64;
/// 默认副本数 N。
pub const default_replicas: u8 = 3;
/// Quorum 算术仅包含参数； cap N 预列表缓冲区所在的位置
/// 小而quorum数学仍然有意义。
pub const max_replicas: u8 = 32;

fn sortIds(ids: []NodeID) void {
    std.mem.sort(NodeID, ids, {}, struct {
        fn lt(_: void, a: NodeID, b: NodeID) bool {
            return a < b;
        }
    }.lt);
}

/// 在 voter 集成为放置真理之前验证它：空、零、
/// 重复的 id 都是操作员/配置错误，大声拒绝。
/// 返回确定性分配所拥有的、升序排序的 id。
fn sortedVoters(gpa: std.mem.Allocator, voters: []const NodeID) ![]NodeID {
    if (voters.len == 0) return error.EmptyMembership;
    const out = try gpa.dupe(NodeID, voters);
    errdefer gpa.free(out);
    for (out) |id| {
        if (id == 0) return error.BadNodeID;
    }
    sortIds(out);
    var i: usize = 1;
    while (i < out.len) : (i += 1) {
        if (out[i] == out[i - 1]) return error.DuplicateNode;
    }
    return out;
}

fn checkVoters(gpa: std.mem.Allocator, voters: []const NodeID) !void {
    const sorted = try sortedVoters(gpa, voters);
    gpa.free(sorted);
}

fn hashPartition(p: Partition) u64 {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, p, .little);
    return std.hash.Wyhash.hash(0, &b);
}

/// 键的分区：以环大小为模的稳定哈希。空键哈希
/// 很好（它们仍然落在确定性的地方）；安置从不拒绝
/// 密钥 - 验证位于membership/quorum 层。
pub fn partitionForKey(key: []const u8, partitions: u32) Partition {
    std.debug.assert(partitions > 0);
    const h = std.hash.Wyhash.hash(0, key);
    return @intCast(h % @as(u64, partitions));
}

/// A（分区、旧所有者、新所有者）三元组：所有权的单位
/// 不可触摸。 `from == to` 永远不会出现——该计划只列出了移动。
pub const Move = struct {
    partition: Partition,
    from: NodeID,
    to: NodeID,
};

/// 提议的所有者表及其暗示的移动，无需计算
/// 触摸带电环。请参阅`Ring.stageMembership`/`commitPlan`。
pub const StagedPlan = struct {
    partitions: u32,
    owners: []NodeID, // len == 暂存后的分区（commit后为空）
    moves: []Move, // 升序分区（commit后为空）

    /// 免费分阶段所有者/移动（commit后无操作）。
    pub fn deinit(self: *StagedPlan, gpa: std.mem.Allocator) void {
        // 长度守卫：承诺的计划包含 `&.{} 静态空，
        // 永远不能被释放。
        if (self.owners.len > 0) gpa.free(self.owners);
        if (self.moves.len > 0) gpa.free(self.moves);
        self.* = undefined;
    }
};

/// 戒指：放置真相加上明确的活性标记。 `owners` 有
/// 正好`partitions`条目； `down` 保存明确标记的成员。
pub const Ring = struct {
    allocator: std.mem.Allocator,
    partitions: u32,
    owners: []NodeID,
    down: std.AutoHashMapUnmanaged(NodeID, void),

    /// 构建一个新的环：每个分区都属于确定的所有者
    /// 从排序的 voter 集合派生。确定性的，而不是最小移动：
    /// 成员资格变更重建并`planHandoff`列出所有差异
    /// （完整性胜过聪明；切换路径使移动安全）。
    pub fn build(gpa: std.mem.Allocator, partitions: u32, voters: []const NodeID) !Ring {
        if (partitions == 0 or partitions > max_partitions) return error.BadPartitionCount;
        try checkVoters(gpa, voters);
        const owners = try gpa.alloc(NodeID, partitions);
        errdefer gpa.free(owners);
        const sorted = try gpa.dupe(NodeID, voters);
        defer gpa.free(sorted);
        sortIds(sorted);
        const n: u64 = sorted.len;
        for (owners, 0..) |*slot, p| {
            const h = hashPartition(@intCast(p));
            slot.* = sorted[@as(usize, @intCast(h % n))];
        }
        return .{
            .allocator = gpa,
            .partitions = partitions,
            .owners = owners,
            .down = .empty,
        };
    }

    /// 直接从 Raft 确认的选民构建（地址对于
    /// 放置，完全按照共识放置）。这是预期的
    /// Raft -> 环缝：在conf条目后传递`Node.voters()`输出
    /// 提交，绝不是推测性的同行列表。
    pub fn buildFromVoters(
        gpa: std.mem.Allocator,
        partitions: u32,
        voters: []const raft_types.Voter,
    ) !Ring {
        const ids = try gpa.alloc(NodeID, voters.len);
        defer gpa.free(ids);
        for (voters, 0..) |*v, i| {
            if (v.id == 0) return error.BadNodeID;
            ids[i] = v.id;
        }
        return Ring.build(gpa, partitions, ids);
    }

    /// 免费业主和下图。
    pub fn deinit(self: *Ring) void {
        self.allocator.free(self.owners);
        self.down.deinit(self.allocator);
        self.* = undefined;
    }

    /// 替换 voter 集（Raft-成员资格入口点）：稳定
    /// 索赔让每个仍然是会员的所有者都成为孤儿
    /// 分区到负载最小的成员，然后重新平衡
    /// 规范平衡； down-marks for departed members are pruned.
    /// 返回切换路径必须执行的所有权移动。
    /// 当失败时，`self` 保持不变（`stage` 然后`commit`）。
    pub fn syncMembership(self: *Ring, gpa: std.mem.Allocator, voters: []const NodeID) ![]Move {
        var staged = try self.stageMembership(gpa, voters);
        errdefer staged.deinit(gpa);
        return self.commitPlan(&staged);
    }

    /// 预览会员变更 WITHOUT 触摸直播环 (riak
    /// “集群计划”）：提议的所有者表及其暗示的移动，
    /// 两者都归调用者所有。检查，然后`commitPlan`——或者放弃它。
    pub fn stageMembership(self: *const Ring, gpa: std.mem.Allocator, voters: []const NodeID) !StagedPlan {
        const members = try sortedVoters(gpa, voters);
        defer gpa.free(members);
        const owners = try claimOwners(gpa, self.partitions, self.owners, members);
        errdefer gpa.free(owners);
        var moves: std.ArrayList(Move) = .empty;
        errdefer moves.deinit(gpa);
        for (self.owners, 0..) |from, p| {
            const to = owners[p];
            if (from != to) try moves.append(gpa, .{
                .partition = @intCast(p),
                .from = from,
                .to = to,
            });
        }
        return .{
            .partitions = self.partitions,
            .owners = owners,
            .moves = try moves.toOwnedSlice(gpa),
        };
    }

    /// 采用分阶段计划（riak“集群commit”）：现场环采取
    /// 提议的所有者、已离职成员的降分被修剪，并且
    /// 计划的动作将被传递给呼叫者以进行切换路径。计划
    /// 被消耗（之后`deinit`是安全的——它不会释放任何东西两次）。
    /// 不能失败：采用只是指针交换加上映射删除。
    pub fn commitPlan(self: *Ring, plan: *StagedPlan) []Move {
        std.debug.assert(plan.partitions == self.partitions);
        std.debug.assert(plan.owners.len == self.partitions);
        self.allocator.free(self.owners);
        self.owners = plan.owners;
        plan.owners = &.{};
        // 修剪已故成员的活力标记：陈旧的“下降”
        // node 不再存在将会毒害每一个未来
        // 与其重叠的活动预列表。删除后重新启动保留
        // 迭代有效（无分配，无失败）。
        var clean = false;
        while (!clean) {
            clean = true;
            var it = self.down.keyIterator();
            while (it.next()) |id| {
                if (!self.containsOwner(id.*)) {
                    _ = self.down.remove(id.*);
                    clean = false;
                    break;
                }
            }
        }
        const moves = plan.moves;
        plan.moves = &.{};
        return moves;
    }

    /// 正确，当且仅当`id` 拥有至少一个分区。
    pub fn containsOwner(self: *const Ring, id: NodeID) bool {
        for (self.owners) |o| {
            if (o == id) return true;
        }
        return false;
    }

    /// 分区`p` 的所有者（边界检查）。
    pub fn owner(self: *const Ring, p: Partition) !NodeID {
        if (p >= self.partitions) return error.BadPartition;
        return self.owners[p];
    }

    /// `key` 的所有者 vnode（未分配）。
    pub fn ownerForKey(self: *const Ring, key: []const u8) NodeID {
        return self.owners[partitionForKey(key, self.partitions)];
    }

    /// 不同的所有者，升序：戒指的实时voter设置为放置
    /// 看到它（包括打分——活跃度是调用者的过滤器）。
    pub fn distinctOwners(self: *const Ring, gpa: std.mem.Allocator) ![]NodeID {
        var out: std.ArrayList(NodeID) = .empty;
        errdefer out.deinit(gpa);
        for (self.owners) |o| {
            if (std.mem.indexOfScalar(NodeID, out.items, o) == null) {
                try out.append(gpa, o);
            }
        }
        sortIds(out.items);
        return out.toOwnedSlice(gpa);
    }

    /// 当前由 `id`（升序）拥有的分区。未知所有者失败
    /// 大声地而不是返回一个看起来像“拥有”的空列表
    /// 没有什么”。
    pub fn partitionsOwnedBy(self: *const Ring, gpa: std.mem.Allocator, id: NodeID) ![]Partition {
        if (!self.containsOwner(id)) return error.UnknownOwner;
        var out: std.ArrayList(Partition) = .empty;
        errdefer out.deinit(gpa);
        for (self.owners, 0..) |o, p| {
            if (o == id) try out.append(gpa, @intCast(p));
        }
        return out.toOwnedSlice(gpa);
    }

    /// `key`的偏好列表：第一个`out.len`不同所有者
    /// 从钥匙的分区向前走（包装）。返回方式
    /// 写了很多；少于要求的数量意味着戒指只是有
    /// 更少的不同所有者——调用者决定这是否是致命的
    /// (`requirePreferenceList`) 或降级后备集。
    pub fn preferenceList(self: *const Ring, key: []const u8, out: []NodeID) !usize {
        if (out.len == 0) return error.EmptyPreference;
        const start = partitionForKey(key, self.partitions);
        var count: usize = 0;
        var p = start;
        var steps: u32 = 0;
        while (steps < self.partitions and count < out.len) : ({
            p += 1;
            if (p >= self.partitions) p = 0;
            steps += 1;
        }) {
            const o = self.owners[p];
            if (std.mem.indexOfScalar(NodeID, out[0..count], o) == null) {
                out[count] = o;
                count += 1;
            }
        }
        return count;
    }

    /// 优先列表跳过明确向下的成员 (riak_core
    /// “后备”副本）：协调器的读/写集
    /// 主要所有者不可用。
    pub fn alivePreferenceList(self: *const Ring, key: []const u8, out: []NodeID) !usize {
        if (out.len == 0) return error.EmptyPreference;
        const start = partitionForKey(key, self.partitions);
        var count: usize = 0;
        var p = start;
        var steps: u32 = 0;
        while (steps < self.partitions and count < out.len) : ({
            p += 1;
            if (p >= self.partitions) p = 0;
            steps += 1;
        }) {
            const o = self.owners[p];
            if (self.down.contains(o)) continue;
            if (std.mem.indexOfScalar(NodeID, out[0..count], o) == null) {
                out[count] = o;
                count += 1;
            }
        }
        return count;
    }

    /// 完全`n`不同所有者的严格偏好列表，或者响亮的
    /// 错误。用于协调者的N集合；使用宽松的形式
    /// 显式处理短列表的降级/后备路径。
    pub fn requirePreferenceList(self: *const Ring, key: []const u8, n: usize, out: []NodeID) ![]NodeID {
        if (n == 0) return error.BadQuorum;
        if (out.len < n) return error.SmallBuffer;
        const got = try self.preferenceList(key, out[0..n]);
        if (got < n) return error.NotEnoughOwners;
        return out[0..n];
    }

    /// `n` ALIVE 所有者的严格偏好列表。
    pub fn requireAliveTargets(self: *const Ring, key: []const u8, n: usize, out: []NodeID) ![]NodeID {
        if (n == 0) return error.BadQuorum;
        if (out.len < n) return error.SmallBuffer;
        const got = try self.alivePreferenceList(key, out[0..n]);
        if (got < n) return error.NotEnoughReplicas;
        return out[0..n];
    }

    /// 标记一个成员（显式的活跃度输入，此处从未推断）。
    /// 未知的 ID 会严重失败：拼写错误不得造成幻象中断。
    pub fn markDown(self: *Ring, id: NodeID) !void {
        if (!self.containsOwner(id)) return error.UnknownNode;
        try self.down.put(self.allocator, id, {});
    }

    /// 清除向下标记。由于同样的原因，未知的 ID 会失败：
    /// “治愈一切”的调用者应该明确地迭代成员。
    pub fn markUp(self: *Ring, id: NodeID) !void {
        if (!self.containsOwner(id)) return error.UnknownNode;
        _ = self.down.remove(id);
    }

    /// 正确，当且仅当 `id` 是所有者且未标记。
    pub fn isUp(self: *const Ring, id: NodeID) bool {
        return self.containsOwner(id) and !self.down.contains(id);
    }

    /// 从`start`开始的全环扫描顺序（覆盖查询、修复
    /// 扫描）：每个分区恰好一次，环绕。程序员错误
    /// 输入断言；运行时输入通过经过验证的构造函数。
    pub const Coverage = struct {
        partitions: u32,
        cursor: u32,
        remaining: u32,

        /// 在`start` 处开始全环扫描。
        pub fn init(partitions: u32, start: u32) Coverage {
            std.debug.assert(partitions > 0);
            std.debug.assert(start < partitions);
            return .{ .partitions = partitions, .cursor = start, .remaining = partitions };
        }

        /// 按覆盖顺序排列的下一个分区（完成后为空）。
        pub fn next(self: *Coverage) ?Partition {
            if (self.remaining == 0) return null;
            const p = self.cursor;
            self.cursor += 1;
            if (self.cursor >= self.partitions) self.cursor = 0;
            self.remaining -= 1;
            return p;
        }
    };
};

/// 所有权在两个形状相同的环之间移动：每个分区
/// 所有者按升序分区顺序仅不同一次。不同的
/// 形状明显失败——调整戒指的大小是一个独特的、明确的
/// 操作时，不会出现比较不匹配环的意外情况。
pub fn planHandoff(gpa: std.mem.Allocator, old: *const Ring, new: *const Ring) ![]Move {
    if (old.partitions != new.partitions) return error.RingMismatch;
    var out: std.ArrayList(Move) = .empty;
    errdefer out.deinit(gpa);
    for (old.owners, 0..) |from, p| {
        const to = new.owners[p];
        if (from != to) try out.append(gpa, .{
            .partition = @intCast(p),
            .from = from,
            .to = to,
        });
    }
    return out.toOwnedSlice(gpa);
}

/// 会员资格变更的稳定主张：保留每个仍然是会员的所有者
/// 成员，将孤立分区（其所有者离开）手动分配给负载最少的分区
/// 成员，然后重新平衡到规范平衡（首先
/// `P % n`会员可额外持有一张）。每次抢七都具有确定性
/// （成员 id 升序，分区升序），因此所有节点都计算
/// 来自相同voter组的相同桌子——不需要八卦。
///
/// 精确意义上的最小移动：没有​​所有者仍然是的分区
/// 除非平衡需要，否则成员易手。每个重新平衡步骤
/// 将一个分区从超出目标的成员移动到低于目标的成员，
/// 将总偏差精确缩小 2，因此循环终止。
fn claimOwners(
    gpa: std.mem.Allocator,
    partitions: u32,
    old_owners: []const NodeID,
    members: []const NodeID, // 已排序、已验证、非空
) ![]NodeID {
    std.debug.assert(members.len > 0);
    std.debug.assert(old_owners.len == partitions);
    const n = members.len;
    const np: usize = partitions;
    const owners = try gpa.dupe(NodeID, old_owners);
    errdefer gpa.free(owners);
    // 所有者离开的孤立分区（0 永远不是有效的 NodeID，因此它
    // 仅在此函数内是一个安全的“无人认领”哨兵）。
    for (owners) |*o| {
        if (std.mem.indexOfScalar(NodeID, members, o.*) == null) o.* = 0;
    }
    const base: usize = np / n;
    const rem: usize = np % n;
    const counts = try gpa.alloc(usize, n);
    defer gpa.free(counts);
    @memset(counts, 0);
    const targets = try gpa.alloc(usize, n);
    defer gpa.free(targets);
    for (0..n) |i| targets[i] = base + (if (i < rem) @as(usize, 1) else 0);
    for (owners) |o| {
        if (o == 0) continue;
        counts[std.mem.indexOfScalar(NodeID, members, o).?] += 1;
    }
    // 孤儿，升序分区，到负载最少的目标
    // 成员（并列：最低成员）。孤儿意味着完全赤字，所以
    // 接收者总是存在的。
    for (owners) |*o| {
        if (o.* != 0) continue;
        var best: ?usize = null;
        for (members, 0..) |_, j| {
            if (counts[j] >= targets[j]) continue;
            if (best == null or counts[j] < counts[best.?]) best = j;
        }
        const j = best orelse unreachable; // 存在赤字：见上文
        o.* = members[j];
        counts[j] += 1;
    }
    // 将超出目标的捐助者重新平衡为低于目标的接受者。捐助者和
    // 每一步都会重新挑选收件人（计算移动次数），领带转到
    // 最低的成员 ID，移动的分区始终是捐赠者的
    // 编号最小的一个。
    while (true) {
        var donor: ?usize = null;
        var recip: ?usize = null;
        for (members, 0..) |_, j| {
            if (counts[j] > targets[j] and (donor == null or counts[j] > counts[donor.?])) donor = j;
            if (counts[j] < targets[j] and (recip == null or counts[j] < counts[recip.?])) recip = j;
        }
        const d = donor orelse break;
        const r = recip orelse break;
        var q: u32 = 0;
        while (owners[q] != members[d]) : (q += 1) {}
        owners[q] = members[r];
        counts[d] -= 1;
        counts[r] += 1;
    }
    return owners;
}

/// Quorum参数（riak_core N/R/W）：N个副本坐标，W acks
/// 完成一次写入，R 匹配的读取完成一次读取。 `r + w > n` 是
/// 必需的，以便每次读取 quorum 与每次写入 quorum 重叠
/// （读你写的）；较弱的设置在施工时会严重失败，永远不会
/// 作为生产中令人惊讶的陈旧读物。
pub const Quorum = struct {
    n: u8,
    r: u8,
    w: u8,

    /// 验证 N/R/W（需要 r+w>n）。
    pub fn init(n: u8, r: u8, w: u8) !Quorum {
        if (n == 0 or n > max_replicas) return error.BadQuorum;
        if (r == 0 or r > n or w == 0 or w > n) return error.BadQuorum;
        if (@as(u16, r) + @as(u16, w) <= @as(u16, n)) return error.WeakQuorum;
        return .{ .n = n, .r = r, .w = w };
    }
};

/// 协调器回合的确认计数：`need == 0` 是调用者错误，并且
/// 算作未满足（上面的构造函数从不产生它）。
pub fn acksMet(acks: usize, need: usize) bool {
    if (need == 0) return false;
    return acks >= need;
}

/// 每个命名空间 quorum 覆盖（riak 存储桶属性想法，减去
/// 存储桶）：热键获得强设置，冷数据更便宜。抬头
/// 是最长前缀匹配，回退到`default`。前缀是拥有的；
/// 空前缀将被拒绝（拼写为`default`）。
pub const QuorumPolicy = struct {
    allocator: std.mem.Allocator,
    default: Quorum,
    overrides: std.ArrayList(QuorumOverride),

    /// 一个前缀覆盖（拥有的前缀）。
    pub const QuorumOverride = struct {
        prefix: []u8, // 拥有的
        quorum: Quorum,
    };

    /// 带有 `default` 的空策略。
    pub fn init(allocator: std.mem.Allocator, default: Quorum) QuorumPolicy {
        return .{ .allocator = allocator, .default = default, .overrides = .empty };
    }

    /// 免费拥有的前缀。
    pub fn deinit(self: *QuorumPolicy) void {
        for (self.overrides.items) |*o| self.allocator.free(o.prefix);
        self.overrides.deinit(self.allocator);
        self.* = undefined;
    }

    /// 将quorum 设置（或替换）为`prefix`。 `Quorum` 值到达
    /// 预先验证（`Quorum.init` 是唯一的构造函数），所以这
    /// 不能意外安装弱设置。
    pub fn set(self: *QuorumPolicy, prefix: []const u8, quorum: Quorum) !void {
        if (prefix.len == 0) return error.BadPrefix;
        for (self.overrides.items) |*o| {
            if (std.mem.eql(u8, o.prefix, prefix)) {
                o.quorum = quorum;
                return;
            }
        }
        const owned = try self.allocator.dupe(u8, prefix);
        errdefer self.allocator.free(owned);
        try self.overrides.append(self.allocator, .{ .prefix = owned, .quorum = quorum });
    }

    /// 最长前缀匹配，否则`default`。平局不可能发生（确切地说
    /// 前缀键在列表中是唯一的）。
    pub fn forKey(self: *const QuorumPolicy, key: []const u8) Quorum {
        var best: ?Quorum = null;
        var best_len: usize = 0;
        for (self.overrides.items) |*o| {
            if (o.prefix.len > best_len and std.mem.startsWith(u8, key, o.prefix)) {
                best = o.quorum;
                best_len = o.prefix.len;
            }
        }
        return best orelse self.default;
    }
};

/// 按覆盖顺序折叠整个环（地图缩小，无需
/// 框架）：`f` 只看到每个 `(partition, owner)` 一次，线程
/// 一个累加器。调用者拥有回调所需的任何内容（e.g.a
/// 业主地图 -> 商店）；该功能仅保证访问
/// 合同。无论完成什么前缀，错误都会大声中止折叠。
pub fn foldRing(
    comptime Ctx: type,
    ring: *const Ring,
    start: Partition,
    ctx: Ctx,
    f: *const fn (Ctx, Partition, NodeID) anyerror!Ctx,
) !Ctx {
    if (start >= ring.partitions) return error.BadPartition;
    var cov = Ring.Coverage.init(ring.partitions, start);
    var acc = ctx;
    while (cov.next()) |p| {
        acc = try f(acc, p, try ring.owner(p));
    }
    return acc;
}

/// 命名空间上的全环指纹：每个分区摘要的XOR。
/// 在每个分区之前进行廉价的不平等预检查
/// `divergentPartitions` walk — 相等的指纹意味着收敛（最多
/// XOR的限制，记录在`partitionDigest`），不同的修复方式。
pub fn ringFingerprint(
    store: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    prefix: []const u8,
) !u64 {
    var acc: u64 = 0;
    var p: Partition = 0;
    while (p < ring.partitions) : (p += 1) {
        acc ^= try partitionDigest(store, gpa, ring, p, prefix);
    }
    return acc;
}

/// 保留的控制键前缀 (`0x00...`)：Raft 元数据、复制
/// 应用了-index/epoch 密钥。布局涵盖了所有关键，但迁移除外
/// 从不移动控制状态——它被计数，从不默默地跳过。
fn isReserved(key: []const u8) bool {
    return key.len > 0 and key[0] == 0;
}

/// 算作一次交接传球。
pub const HandoffStats = struct {
    scanned: usize = 0,
    collected: usize = 0,
    skipped_reserved: usize = 0,
};

/// 一个切换目的地的拥有密钥集：`prefix` 下的密钥，其
/// 当前所有者是`new_owner`。扫描件中的收藏副本（
/// 扫描外壳被整个释放），因此故障路径非常精确。
pub const HandoffBatch = struct {
    keys: []kv_mod.KV,
    stats: HandoffStats,

    /// 免费拥有钥匙。
    pub fn deinit(self: *HandoffBatch, gpa: std.mem.Allocator) void {
        kv_mod.freeKVs(gpa, self.keys);
        self.* = undefined;
    }
};

/// 收集 `new_owner` 必须从 `source` 收到的密钥，仅限于
/// `prefix`（调用者选择的命名空间；空扫描后端的所有内容
/// 暴露）。未知的所有者大声失败；保留键计入
/// `skipped_reserved` 并留在原地。
pub fn collectHandoffKeys(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
) !HandoffBatch {
    if (!ring.containsOwner(new_owner)) return error.UnknownOwner;
    // 从扫描中复制（切勿移动）：扫描外壳拥有每个条目，
    // 所以 ANY 故障路径释放了整个扫描 - 没有每个条目的所有权
    // 簿记容易出错。每个迁移的密钥一个 memcpy；切换是
    // 罕见的是，正确性不是保存它的地方。
    const all = try source.scan(gpa, prefix);
    defer {
        for (all) |*e| {
            gpa.free(e.key);
            gpa.free(e.value);
        }
        gpa.free(all);
    }
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{ .scanned = all.len };
    for (all) |kv| {
        if (isReserved(kv.key)) {
            stats.skipped_reserved += 1;
            continue;
        }
        if (ring.ownerForKey(kv.key) != new_owner) continue;
        const k = try gpa.dupe(u8, kv.key);
        errdefer gpa.free(k);
        const v = try gpa.dupe(u8, kv.value);
        errdefer gpa.free(v);
        try out.append(gpa, .{ .key = k, .value = v });
        stats.collected += 1;
    }
    return .{ .keys = try out.toOwnedSlice(gpa), .stats = stats };
}

/// 将批次复制到 ONE 后端批次中的目标（每个原子
/// `KvStore` 合约：接收者要么得到全部，要么得不到）。
pub fn applyHandoffKeys(dest: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    const writes = try gpa.alloc(kv_mod.Write, batch.keys.len);
    defer gpa.free(writes);
    for (batch.keys, 0..) |*kv, i| {
        writes[i] = .{ .key = kv.key, .value = kv.value };
    }
    try dest.apply(writes);
}

/// 验证每个批处理的密钥在密钥上是否存在相同的字节
/// 目的地。第一次不匹配失败了（`NotReplicated` vs
/// `Mismatch`);无论哪种方式，来源都不会受到影响——始终进行验证
/// 在删除之前。
pub fn verifyHandoffKeys(dest: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    for (batch.keys) |*kv| {
        const got = try dest.get(gpa, kv.key);
        defer if (got) |x| gpa.free(x);
        const want = got orelse return error.NotReplicated;
        if (!std.mem.eql(u8, want, kv.value)) return error.Mismatch;
    }
}

/// 收集`prefix`下的一个分区的密钥（与以下相同的所有权规则
/// `collectHandoffKeys`，包括保留键计数）。修复用途
/// 这：与所有权移交不同，修复保留源 - 复制加
/// 验证，不删除。
pub fn collectPartitionKeys(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    partition: Partition,
    prefix: []const u8,
) !HandoffBatch {
    if (partition >= ring.partitions) return error.BadPartition;
    const all = try source.scan(gpa, prefix);
    defer {
        for (all) |*e| {
            gpa.free(e.key);
            gpa.free(e.value);
        }
        gpa.free(all);
    }
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{ .scanned = all.len };
    for (all) |kv| {
        if (isReserved(kv.key)) {
            stats.skipped_reserved += 1;
            continue;
        }
        if (partitionForKey(kv.key, ring.partitions) != partition) continue;
        const k = try gpa.dupe(u8, kv.key);
        errdefer gpa.free(k);
        const v = try gpa.dupe(u8, kv.value);
        errdefer gpa.free(v);
        try out.append(gpa, .{ .key = k, .value = v });
        stats.collected += 1;
    }
    return .{ .keys = try out.toOwnedSlice(gpa), .stats = stats };
}

/// `prefix` 下一个分区的实时用户密钥的无序摘要：
/// XOR 每个键的哈希值。每个商店的键都是唯一的，因此每个（键，值）
/// 仅贡献一次；相同的直播集给出相同的摘要，
/// 与写入顺序无关。排除保留键（控制平面
/// 有自己的检查）。两个在每个分区上都达成​​一致的商店有
/// 汇聚在这个命名空间上——这就是修复目标。
pub fn partitionDigest(
    store: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    partition: Partition,
    prefix: []const u8,
) !u64 {
    if (partition >= ring.partitions) return error.BadPartition;
    const all = try store.scan(gpa, prefix);
    defer kv_mod.freeKVs(gpa, all);
    var acc: u64 = 0;
    for (all) |*kv| {
        if (isReserved(kv.key)) continue;
        if (partitionForKey(kv.key, ring.partitions) != partition) continue;
        acc ^= std.hash.Wyhash.hash(0, kv.key) ^ std.hash.Wyhash.hash(0, kv.value);
    }
    return acc;
}

/// 两个存储之间的摘要不同的分区（升序）：
/// 维修套装。空意味着在这个命名空间上聚合。修复是
/// `collectPartitionKeys` + `applyHandoffKeys` + `verifyHandoffKeys` 每
/// 列出的分区 — 与所有权移交相同的测试路径，减去
/// 删除。
pub fn divergentPartitions(
    gpa: std.mem.Allocator,
    a: kv_mod.KvStore,
    b: kv_mod.KvStore,
    ring: *const Ring,
    prefix: []const u8,
) ![]Partition {
    var out: std.ArrayList(Partition) = .empty;
    errdefer out.deinit(gpa);
    var p: Partition = 0;
    while (p < ring.partitions) : (p += 1) {
        const da = try partitionDigest(a, gpa, ring, p, prefix);
        const db = try partitionDigest(b, gpa, ring, p, prefix);
        if (da != db) try out.append(gpa, p);
    }
    return out.toOwnedSlice(gpa);
}

/// 在一个后端批次中从源中删除VERIFIED 批次。来电者
/// 必须首先`verifyHandoffKeys`：删除未经验证的批次可能会丢失
/// 目的地从未收到的密钥。
pub fn deleteHandoffKeys(source: kv_mod.KvStore, gpa: std.mem.Allocator, batch: *const HandoffBatch) !void {
    const writes = try gpa.alloc(kv_mod.Write, batch.keys.len);
    defer gpa.free(writes);
    for (batch.keys, 0..) |*kv, i| {
        writes[i] = .{ .key = kv.key, .value = null };
    }
    try source.apply(writes);
}

/// 流式迁移每页预算：最多收集`max_keys`
/// 键，并且（当 `max_bytes > 0` 时）至多键+值字节。
/// `max_keys == 0` 是一个调用者错误（`error.BadLimit`，如`scanPage`）。
/// 预算限制apply-批量大小、节奏粒度和恢复点 —
/// 他们骑在`scanPage`上，其短暂记忆注释也适用于此。
pub const PageLimit = struct {
    max_keys: usize,
    max_bytes: usize = 0, // 0 = 无字节上限

    /// 拒绝max_keys==0。
    pub fn validate(self: PageLimit) !void {
        if (self.max_keys == 0) return error.BadLimit;
    }
};

/// 一个流式迁移页面：一批加上恢复光标。 `next`
/// 是页面采取任何操作时的最后一个 TAKEN 键（未经检查的尾部是
/// 重新访问下一页），否则页面结束（完全过滤的页面是
/// 整个跳过）； null 表示流已耗尽。无论哪种方式
/// 光标仅向前移动，因此分页始终终止。
pub const PagedBatch = struct {
    batch: HandoffBatch,
    next: ?[]u8,

    /// 免费批处理和光标。
    pub fn deinit(self: *PagedBatch, gpa: std.mem.Allocator) void {
        self.batch.deinit(gpa);
        if (self.next) |n| gpa.free(n);
        self.* = undefined;
    }
};

/// 收集`prefix`下一页`new_owner`的密钥，然后继续
/// `start_after`。与`collectHandoffKeys`相同的所有权/过滤规则，
/// 加上 `PageLimit` 大写字母。未知的所有者和空的限制会大声失败。
pub fn collectHandoffKeysPaged(
    gpa: std.mem.Allocator,
    source: kv_mod.KvStore,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
    start_after: ?[]const u8,
    limit: PageLimit,
) !PagedBatch {
    if (!ring.containsOwner(new_owner)) return error.UnknownOwner;
    try limit.validate();
    var after: ?[]u8 = if (start_after) |s| try gpa.dupe(u8, s) else null;
    defer if (after) |x| gpa.free(x);
    var out: std.ArrayList(kv_mod.KV) = .empty;
    errdefer {
        kv_mod.freeKVs(gpa, out.items);
        out.deinit(gpa);
    }
    var stats = HandoffStats{};
    var bytes: usize = 0;
    var next: ?[]u8 = null;
    errdefer if (next) |x| gpa.free(x);
    // 光标规则（正确性关键）：恢复最后一个 TAKEN 键
    // 当此页面有任何内容时，否则超出页面末尾。恢复过去
    // 最后一个 EXAMINED 键将跳过限制切断的匹配键
    // 中间页（通过分页迁移测试发现：8 个需要，3 个已移动）。
    while (out.items.len < limit.max_keys and
        (limit.max_bytes == 0 or bytes < limit.max_bytes))
    {
        const page = try source.scanPage(gpa, prefix, after, @max(limit.max_keys, 64));
        if (page.len == 0) {
            gpa.free(page);
            break;
        }
        // 扫描外壳拥有每个条目；条目COPIED 输出（从不
        // 移动），所以这个延迟释放了每个路径上的整个页面，并且没有
        // 每个条目的簿记可能会出错。
        defer {
            for (page) |*e| {
                gpa.free(e.key);
                gpa.free(e.value);
            }
            gpa.free(page);
        }
        var took_any = false;
        var last_taken: ?[]const u8 = null;
        for (page) |kv| {
            if (isReserved(kv.key)) {
                stats.skipped_reserved += 1;
                continue;
            }
            if (ring.ownerForKey(kv.key) != new_owner) continue;
            if (out.items.len >= limit.max_keys or
                (limit.max_bytes > 0 and bytes >= limit.max_bytes))
            {
                break; // 限制命中：下一页重新审视未经检查的尾部
            }
            const k = try gpa.dupe(u8, kv.key);
            errdefer gpa.free(k);
            const v = try gpa.dupe(u8, kv.value);
            errdefer gpa.free(v);
            try out.append(gpa, .{ .key = k, .value = v });
            bytes += k.len + v.len;
            stats.collected += 1;
            took_any = true;
            last_taken = k; // 由`out`拥有；使用前受骗如下
        }
        stats.scanned += page.len;
        const cursor_src = last_taken orelse page[page.len - 1].key;
        const new_after = try gpa.dupe(u8, cursor_src);
        if (after) |x| gpa.free(x);
        after = new_after;
        if (!took_any) continue; // 整页过滤：继续扫描
        if (out.items.len >= limit.max_keys or
            (limit.max_bytes > 0 and bytes >= limit.max_bytes))
        {
            next = try gpa.dupe(u8, after.?);
            break;
        }
    }
    return .{
        .batch = .{ .keys = try out.toOwnedSlice(gpa), .stats = stats },
        .next = next,
    };
}

/// 流式迁移的总计（页、键、键+值字节）。
pub const MigrateStats = struct {
    pages: usize = 0,
    keys: usize = 0,
    bytes: usize = 0,
};

/// 迁移有界页面中的整个命名空间：每页、复制、验证、
/// 然后删除（与一次性路径相同的安全顺序，但可恢复：
/// 页面之间的崩溃不会丢失任何内容 - 已验证完整的页面
/// 副本，游标从 `start_after` 重新启动）。当页面返回时
/// 报告精疲力尽。任何验证失败都会大声中止
/// 失败页面的源完好无损。
pub fn migrateHandoffPaged(
    dest: kv_mod.KvStore,
    source: kv_mod.KvStore,
    gpa: std.mem.Allocator,
    ring: *const Ring,
    new_owner: NodeID,
    prefix: []const u8,
    limit: PageLimit,
) !MigrateStats {
    var stats = MigrateStats{};
    var after: ?[]u8 = null;
    defer if (after) |x| gpa.free(x);
    while (true) {
        var page = try collectHandoffKeysPaged(gpa, source, ring, new_owner, prefix, after, limit);
        defer page.deinit(gpa);
        for (page.batch.keys) |*kv| stats.bytes += kv.key.len + kv.value.len;
        stats.keys += page.batch.keys.len;
        stats.pages += 1;
        try applyHandoffKeys(dest, gpa, &page.batch);
        try verifyHandoffKeys(dest, gpa, &page.batch);
        try deleteHandoffKeys(source, gpa, &page.batch);
        if (page.next) |n| {
            if (after) |x| gpa.free(x);
            after = try gpa.dupe(u8, n);
        } else break;
    }
    return stats;
}

test "ring rejects hostile shapes" {
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.EmptyMembership, Ring.build(gpa, 8, &.{}));
    try std.testing.expectError(error.BadNodeID, Ring.build(gpa, 8, &.{ 1, 0 }));
    try std.testing.expectError(error.DuplicateNode, Ring.build(gpa, 8, &.{ 2, 1, 2 }));
    try std.testing.expectError(error.BadPartitionCount, Ring.build(gpa, 0, &.{1}));
    try std.testing.expectError(error.BadPartitionCount, Ring.build(gpa, max_partitions + 1, &.{1}));
    var r0 = try Ring.build(gpa, 8, &.{1});
    defer r0.deinit();
    try std.testing.expectError(error.BadPartition, r0.owner(8));
    var r = try Ring.build(gpa, 8, &.{1});
    defer r.deinit();
    try std.testing.expectError(error.EmptyPreference, r.preferenceList("k", &.{}));
    try std.testing.expectError(error.BadPartition, r.owner(9));
    try std.testing.expectError(error.UnknownOwner, r.partitionsOwnedBy(gpa, 7));
    try std.testing.expectError(error.UnknownNode, r.markDown(7));
    try std.testing.expectError(error.UnknownNode, r.markUp(7));
}

test "ring buildFromVoters mirrors raft membership" {
    const gpa = std.testing.allocator;
    var v1 = raft_types.Voter{ .id = 3, .addr = try gpa.dupe(u8, "") };
    defer v1.deinit(gpa);
    var v2 = raft_types.Voter{ .id = 1, .addr = try gpa.dupe(u8, "") };
    defer v2.deinit(gpa);
    var v3 = raft_types.Voter{ .id = 2, .addr = try gpa.dupe(u8, "") };
    defer v3.deinit(gpa);
    const vs = [_]raft_types.Voter{ v1, v2, v3 };
    // NOTE：buildFromVoters仅借用id；呼叫者的选民保持所有权
    // 由调用者（镜像Node.voters/freeVoters纪律）。
    var ring = try Ring.buildFromVoters(gpa, 16, &vs);
    defer ring.deinit();
    const owners = try ring.distinctOwners(gpa);
    defer gpa.free(owners);
    try std.testing.expectEqualSlices(NodeID, &.{ 1, 2, 3 }, owners);
    var bad = raft_types.Voter{ .id = 0, .addr = try gpa.dupe(u8, "") };
    defer bad.deinit(gpa);
    try std.testing.expectError(error.BadNodeID, Ring.buildFromVoters(gpa, 8, &.{bad}));
}

test "placement is deterministic and preflists walk forward" {
    const gpa = std.testing.allocator;
    const voters = [_]NodeID{ 1, 2, 3 };
    var a = try Ring.build(gpa, 32, &voters);
    defer a.deinit();
    var b = try Ring.build(gpa, 32, &voters);
    defer b.deinit();
    try std.testing.expectEqualSlices(NodeID, a.owners, b.owners);
    // 每次都使用相同的钥匙，相同的所有者；所有者始终是voter。
    const keys = [_][]const u8{ "", "k", "user/1", "user/2", "a-very-long-key-xxxxxxxxxxxxxxxx" };
    for (keys) |k| {
        const o1 = a.ownerForKey(k);
        const o2 = b.ownerForKey(k);
        try std.testing.expectEqual(o1, o2);
        try std.testing.expect(a.containsOwner(o1));
        var buf: [3]NodeID = undefined;
        const n = try a.preferenceList(k, &buf);
        try std.testing.expectEqual(@as(usize, 3), n);
        try std.testing.expectEqual(o1, buf[0]);
        // 不同的所有者，按顺序排列。
        try std.testing.expect(buf[0] != buf[1] and buf[1] != buf[2] and buf[0] != buf[2]);
        const strict = try a.requirePreferenceList(k, 3, &buf);
        try std.testing.expectEqual(@as(usize, 3), strict.len);
        var wide: [4]NodeID = undefined;
        try std.testing.expectError(error.NotEnoughOwners, a.requirePreferenceList(k, 4, &wide));
        var small: [2]NodeID = undefined;
        try std.testing.expectError(error.SmallBuffer, a.requirePreferenceList(k, 3, &small));
    }
}

test "syncMembership is stable, balanced, complete, and prunes" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 12, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    const before = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(before);
    try ring.markDown(2);
    // 加入：现有成员可能会失去AND（当散列引导程序离开时）
    // 他们在目标下）收到 - 平衡是目标，而不仅仅是“
    // 加入者移动”。必须保持什么：移动保留在成员内部，
    // 来源与变更前的所有者相匹配，加入者的收益与目标相匹配。
    const moves = try ring.syncMembership(gpa, &[_]NodeID{ 1, 2, 3, 4 });
    defer gpa.free(moves);
    try std.testing.expect(moves.len > 0);
    for (moves) |m| {
        try std.testing.expect(m.from != m.to);
        try std.testing.expect(m.from == 1 or m.from == 2 or m.from == 3);
        try std.testing.expect(m.to == 1 or m.to == 2 or m.to == 3 or m.to == 4);
        try std.testing.expectEqual(before[m.partition], m.from);
    }
    // 决定论：相同的变化发生两次相同的阶段。
    var staged = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3, 4 });
    defer staged.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), staged.moves.len); // 已应用：无操作
    var counts = [_]usize{ 0, 0, 0, 0 };
    for (ring.owners) |o| counts[o - 1] += 1;
    // 12/4 的标准平衡：每个恰好 3 个。
    for (counts) |c| try std.testing.expectEqual(@as(usize, 3), c);
    // 完整性：计划准确列出了更改的分区。
    var listed: usize = 0;
    for (before, 0..) |o, p| {
        if (o != ring.owners[p]) listed += 1;
    }
    try std.testing.expectEqual(moves.len, listed);
    // 会员生存的降分；留下修剪逝去的人。
    try std.testing.expect(ring.down.contains(2));
    const mid = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(mid);
    const moves2 = try ring.syncMembership(gpa, &[_]NodeID{ 1, 2, 4 });
    defer gpa.free(moves2);
    // 离开：每个孤儿（之前由 3 个拥有）只移动一次
    // 与 from == 3 一样，没有任何东西会针对已离职的成员。
    var orphans: usize = 0;
    for (mid, 0..) |o, p| {
        if (o != 3) continue;
        orphans += 1;
        var found = false;
        for (moves2) |m| {
            if (m.partition == p) {
                found = true;
                try std.testing.expectEqual(@as(NodeID, 3), m.from);
                try std.testing.expect(m.to != 3);
            }
        }
        try std.testing.expect(found);
    }
    try std.testing.expect(orphans > 0);
    for (moves2) |m| {
        try std.testing.expectEqual((try ring.owner(m.partition)), m.to);
    }
    try std.testing.expect(!ring.down.contains(3));
    // 再次平衡 12/3：正好各 4 个。
    var counts2 = [_]usize{ 0, 0, 0, 0, 0 };
    for (ring.owners) |o| counts2[o - 1] += 1;
    try std.testing.expectEqual(@as(usize, 4), counts2[0]);
    try std.testing.expectEqual(@as(usize, 4), counts2[1]);
    try std.testing.expectEqual(@as(usize, 0), counts2[2]);
    try std.testing.expectEqual(@as(usize, 4), counts2[3]);
    // 不匹配的形状仍然会严重失败。
    var other = try Ring.build(gpa, 16, &[_]NodeID{ 1, 2 });
    defer other.deinit();
    try std.testing.expectError(error.RingMismatch, planHandoff(gpa, &ring, &other));
}

test "stage previews without touching, commit adopts" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    const before = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(before);
    var staged = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3 });
    defer staged.deinit(gpa);
    // 舞台表演没有改变现场...
    try std.testing.expectEqualSlices(NodeID, before, ring.owners);
    try std.testing.expectEqual(@as(u32, 8), staged.partitions);
    try std.testing.expectEqual(@as(usize, 8), staged.owners.len);
    // ...但预览已经列出了针对此戒指的实际动作。
    for (staged.moves) |m| {
        try std.testing.expectEqual(before[m.partition], m.from);
    }
    // Commit逐字采用预览并移交动作。
    const want_moves = staged.moves.len;
    const want_owners = try gpa.dupe(NodeID, staged.owners);
    defer gpa.free(want_owners);
    const moves = ring.commitPlan(&staged);
    defer gpa.free(moves);
    try std.testing.expectEqual(want_moves, moves.len);
    try std.testing.expectEqualSlices(NodeID, want_owners, ring.owners);
    for (moves) |m| {
        try std.testing.expectEqual(ring.owners[m.partition], m.to);
    }
    var staged2 = try ring.stageMembership(gpa, &[_]NodeID{ 1, 2, 3 });
    defer staged2.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), staged2.moves.len); // 已经在那里：无操作计划
    // 敌对的会员输入在舞台时间失败，现场环未受影响。
    const steady = try gpa.dupe(NodeID, ring.owners);
    defer gpa.free(steady);
    try std.testing.expectError(error.EmptyMembership, ring.stageMembership(gpa, &.{}));
    try std.testing.expectError(error.DuplicateNode, ring.stageMembership(gpa, &[_]NodeID{ 1, 1 }));
    try std.testing.expectEqualSlices(NodeID, steady, ring.owners);
}

test "alive preflists skip down members and fail loudly when short" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 16, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    try ring.markDown(1);
    try ring.markDown(2);
    var buf: [3]NodeID = undefined;
    // 只有 node 3 可以服务：要求 2 是一个诚实的错误，而不是一个
    // 默默地列出了简短的名单。
    try std.testing.expectError(error.NotEnoughReplicas, ring.requireAliveTargets("any-key", 2, &buf));
    const one = try ring.requireAliveTargets("any-key", 1, &buf);
    try std.testing.expectEqual(@as(usize, 1), one.len);
    try std.testing.expectEqual(@as(NodeID, 3), one[0]);
    try ring.markUp(1);
    const two = try ring.requireAliveTargets("any-key", 2, &buf);
    try std.testing.expectEqual(@as(usize, 2), two.len);
}

test "quorum parameters reject weak and malformed settings" {
    const q = try Quorum.init(3, 2, 2);
    try std.testing.expectEqual(@as(u8, 3), q.n);
    try std.testing.expect(acksMet(2, 2));
    try std.testing.expect(!acksMet(1, 2));
    try std.testing.expect(!acksMet(5, 0)); // need==0 是一个调用者错误：未满足
    try std.testing.expectError(error.BadQuorum, Quorum.init(0, 1, 1));
    try std.testing.expectError(error.BadQuorum, Quorum.init(3, 0, 3));
    try std.testing.expectError(error.BadQuorum, Quorum.init(3, 4, 1));
    try std.testing.expectError(error.WeakQuorum, Quorum.init(3, 1, 1));
    try std.testing.expectError(error.WeakQuorum, Quorum.init(2, 1, 1));
}

test "quorum policy matches longest prefix, else default" {
    const gpa = std.testing.allocator;
    var pol = QuorumPolicy.init(gpa, try Quorum.init(3, 2, 2));
    defer pol.deinit();
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("cold/k").r);
    try pol.set("hot/", try Quorum.init(5, 3, 3));
    try pol.set("hot/vip/", try Quorum.init(5, 4, 4));
    try std.testing.expectEqual(@as(u8, 3), pol.forKey("hot/k").w);
    try std.testing.expectEqual(@as(u8, 4), pol.forKey("hot/vip/k").r);
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("cold/k").w);
    // 替换，不要重复。
    try pol.set("hot/", try Quorum.init(3, 2, 2));
    try std.testing.expectEqual(@as(u8, 2), pol.forKey("hot/k").w);
    try std.testing.expectEqual(@as(usize, 2), pol.overrides.items.len);
    try std.testing.expectError(error.BadPrefix, pol.set("", try Quorum.init(3, 2, 2)));
}

test "foldRing visits every partition once; fingerprint agrees iff converged" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    const Ctx = struct {
        count: usize,
        owners_ok: bool,
    };
    const visit = struct {
        fn f(ctx: Ctx, p: Partition, o: NodeID) anyerror!Ctx {
            return .{
                .count = ctx.count + 1,
                .owners_ok = ctx.owners_ok and (o == 1 or o == 2) and p < 8,
            };
        }
    }.f;
    const done = try foldRing(Ctx, &ring, 3, .{ .count = 0, .owners_ok = true }, &visit);
    try std.testing.expectEqual(@as(usize, 8), done.count);
    try std.testing.expect(done.owners_ok);
    try std.testing.expectError(error.BadPartition, foldRing(Ctx, &ring, 8, .{ .count = 0, .owners_ok = true }, &visit));
    var ma = kv_mod.MemStore.init(gpa);
    defer ma.deinit();
    var mb = kv_mod.MemStore.init(gpa);
    defer mb.deinit();
    const a = ma.store();
    const b = mb.store();
    try a.put("u/k1", "v1");
    try b.put("u/k1", "v1");
    try std.testing.expectEqual(try ringFingerprint(a, gpa, &ring, "u/"), try ringFingerprint(b, gpa, &ring, "u/"));
    try b.put("u/k1", "evil");
    try std.testing.expect(try ringFingerprint(a, gpa, &ring, "u/") != try ringFingerprint(b, gpa, &ring, "u/"));
}

test "coverage visits every partition exactly once" {
    var c = Ring.Coverage.init(8, 5);
    var seen: [8]bool = .{false} ** 8;
    var count: usize = 0;
    while (c.next()) |p| {
        try std.testing.expect(!seen[p]);
        seen[p] = true;
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 8), count);
    for (seen) |s| try std.testing.expect(s);
}

test "paged migration moves a namespace in bounded chunks with resume" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer ring.deinit();
    var src_mem = kv_mod.MemStore.init(gpa);
    defer src_mem.deinit();
    var dst_mem = kv_mod.MemStore.init(gpa);
    defer dst_mem.deinit();
    const src = src_mem.store();
    const dst = dst_mem.store();
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try src.put(k, v);
    }
    // 首先是一个手册页：有界镜头加上恢复光标。
    var first = try collectHandoffKeysPaged(gpa, src, &ring, 2, "u/", null, .{ .max_keys = 3 });
    defer first.deinit(gpa);
    try std.testing.expect(first.batch.keys.len <= 3);
    try std.testing.expect(first.next != null); // 还剩下更多钥匙
    for (first.batch.keys) |*kv| {
        try std.testing.expectEqual(@as(NodeID, 2), ring.ownerForKey(kv.key));
    }
    // 完整的驱动程序从头开始运行：每个键都由 2 个动作所拥有
    // 一次，在有界页面中，并且源不保留任何 2。
    const stats = try migrateHandoffPaged(dst, src, gpa, &ring, 2, "u/", .{ .max_keys = 3 });
    try std.testing.expect(stats.pages >= 1);
    var want: usize = 0;
    var j: usize = 0;
    while (j < 20) : (j += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{j});
        if (ring.ownerForKey(k) == 2) want += 1;
    }
    try std.testing.expectEqual(want, stats.keys);
    try std.testing.expect(want > 0);
    const rest = try src.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, rest);
    for (rest) |*kv| {
        try std.testing.expect(ring.ownerForKey(kv.key) != 2);
    }
    // 敌对的限制大声失败。
    try std.testing.expectError(error.BadLimit, collectHandoffKeysPaged(gpa, src, &ring, 2, "u/", null, .{ .max_keys = 0 }));
    try std.testing.expectError(error.UnknownOwner, collectHandoffKeysPaged(gpa, src, &ring, 9, "u/", null, .{ .max_keys = 3 }));
}

test "anti-entropy finds exactly the divergent partitions and repairs them" {
    const gpa = std.testing.allocator;
    var ring = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer ring.deinit();
    var ma = kv_mod.MemStore.init(gpa);
    defer ma.deinit();
    var mb = kv_mod.MemStore.init(gpa);
    defer mb.deinit();
    const a = ma.store();
    const b = mb.store();
    var i: usize = 0;
    while (i < 16) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try a.put(k, v);
        try b.put(k, v);
    }
    // 融合商店：空修理集。
    const clean = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(clean);
    try std.testing.expectEqual(@as(usize, 0), clean.len);
    // 篡改 b 上的一个键并删除另一个键：正是它们的分区列表。
    try b.put("u/k03", "evil");
    try b.del("u/k07");
    const bad = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(bad);
    // 确切地说，被篡改的密钥的分区按升序排列（两个
    // 钥匙必须分开；如果哈希更改与它们发生冲突，这
    // 大声失败并选择新的钥匙 - 永远不会默默地削弱）。
    const p3 = partitionForKey("u/k03", 8);
    const p7 = partitionForKey("u/k07", 8);
    try std.testing.expect(p3 != p7);
    var want = [_]Partition{ p3, p7 };
    std.mem.sort(Partition, &want, {}, struct {
        fn lt(_: void, x: Partition, y: Partition) bool {
            return x < y;
        }
    }.lt);
    try std.testing.expectEqualSlices(Partition, &want, bad);
    // 修复每个列出的分区（复制+验证，不删除）和
    // 收敛。 b 上的删除也是一个分歧：修复可以恢复它。
    for (bad) |p| {
        var batch = try collectPartitionKeys(gpa, a, &ring, p, "u/");
        defer batch.deinit(gpa);
        try applyHandoffKeys(b, gpa, &batch);
        try verifyHandoffKeys(b, gpa, &batch);
    }
    const clean2 = try divergentPartitions(gpa, a, b, &ring, "u/");
    defer gpa.free(clean2);
    try std.testing.expectEqual(@as(usize, 0), clean2.len);
    // 敌对分区索引失败的声音很大。
    try std.testing.expectError(error.BadPartition, partitionDigest(a, gpa, &ring, 8, "u/"));
    try std.testing.expectError(error.BadPartition, collectPartitionKeys(gpa, a, &ring, 99, "u/"));
}

test "ownership handoff copies, verifies, then deletes one namespace" {
    const gpa = std.testing.allocator;
    var old = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2 });
    defer old.deinit();
    var new = try Ring.build(gpa, 8, &[_]NodeID{ 1, 2, 3 });
    defer new.deinit();
    const moves = try planHandoff(gpa, &old, &new);
    defer gpa.free(moves);
    try std.testing.expect(moves.len > 0);

    var src_mem = kv_mod.MemStore.init(gpa);
    defer src_mem.deinit();
    var dst_mem = kv_mod.MemStore.init(gpa);
    defer dst_mem.deinit();
    const src = src_mem.store();
    const dst = dst_mem.store();
    // 种子命名空间用户密钥加上永远不能移动的控制状态。
    var i: usize = 0;
    while (i < 24) : (i += 1) {
        var kb: [16]u8 = undefined;
        const k = try std.fmt.bufPrint(&kb, "u/k{d:0>2}", .{i});
        var vb: [16]u8 = undefined;
        const v = try std.fmt.bufPrint(&vb, "v{d:0>2}", .{i});
        try src.put(k, v);
    }
    try src.put("\x00__raft__/term", "t");
    try src.put("other/k", "untouched");

    // 迁移node 3（加入者）现在拥有的内容：复制、验证、删除。
    // 1/2 仍然拥有的钥匙仍保留在原来的位置。
    var batch = try collectHandoffKeys(gpa, src, &new, 3, "u/");
    defer batch.deinit(gpa);
    try std.testing.expect(batch.stats.collected > 0);
    try std.testing.expectEqual(@as(usize, 0), batch.stats.skipped_reserved);
    try applyHandoffKeys(dst, gpa, &batch);
    try verifyHandoffKeys(dst, gpa, &batch);
    try deleteHandoffKeys(src, gpa, &batch);
    // 后置条件： 3 拥有的任何内容都不会保留在源中；
    // 收集到的所有物品均在目的地进行验证；控制和
    // 外部命名空间键从未移动。
    const rest = try src.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, rest);
    for (rest) |*kv| {
        try std.testing.expect(new.ownerForKey(kv.key) != 3);
    }
    // 未触及的键加上移动的键占据了整个命名空间。
    const at_dst = try dst.scan(gpa, "u/");
    defer kv_mod.freeKVs(gpa, at_dst);
    try std.testing.expectEqual(@as(usize, 24), rest.len + at_dst.len);
    for (at_dst) |*kv| {
        try std.testing.expectEqual(@as(NodeID, 3), new.ownerForKey(kv.key));
    }
    const term = (try src.get(gpa, "\x00__raft__/term")).?;
    defer gpa.free(term);
    try std.testing.expectEqualStrings("t", term);
    const other = (try src.get(gpa, "other/k")).?;
    defer gpa.free(other);
    try std.testing.expectEqualStrings("untouched", other);
}
