//! 内存中的 Raft 复制日志（toydb `raft/log.rs` 对应物，不含存储）。
//! 比喻：RaftLog 是“带书签的笔记本”——前面被剪掉的页 (快照前缀)
//! 用 base_index/base_term 记下“书签”,后面追加的页按顺序编号;
//! 不能撕掉已读 (committed) 的页,也不能给旧页改编号。
//!
//! # 为什么日志必须连续且从 base_index+1 开始
//!
//! Raft 的匹配规则 (AppendEntries) 依赖“给定 base_index/base_term,
//! 后续条目严格连续”。一旦有空洞,leader 就无法用一次 RPC 做出
//! “前缀匹配+后缀追加”的判定,复制会退化成逐条探测。把已压缩
//! 前缀折叠成 base_* (单点书签) 而不是保留空洞,让内存/持久化
//! image 永远是“一个书签 + 一段连续数组”。
//!
//! # 为什么 committed 条目永远不被截断/替换
//!
//! 已提交 = 已被多数派持久化并应用。允许覆盖它们会破坏安全性
//! (不同 leader 可能对同一 index 提交不同命令)。`splice` 在跳过
//! 相同前缀时,对 committed 条目额外校验“字节完全相同”,并在
//! 切除点 `cut_at` 断言 `cut_at > commit_index`——这就是 Raft
//! “committed entries are never replaced” 的代码化。
//!
//! # 明确不做
//!
//! * 不持久化:落盘在 `raft_persist.zig`;本类型只持有内存 image。
//! * 不做并发控制:单线程 reactor 模型,所有访问串行。
//! * 不做快照生成:只响应 `compact` 调用,快照内容由状态机负责。
//!
//! # 不变量
//!
//! * `entries[0].index == base_index + 1` (空时 trivially)。
//! * 索引严格递增、连续,无空洞。
//! * 任期非递减,且任何任期 <= 当前 term (由调用方保证 current term)。
//! * `commit_index` 单调不减,且 `commit_index <= lastIndex()`。
//! * committed 条目 (index <= commit_index) 的 term/command/conf 永不
//!   被 splice 覆盖。
//!
//! # 内存布局 (偏移/字节宽)
//!
//! RaftLog {
//!      allocator   : *Allocator            (指针)
//! 条目：ArrayList<条目>（ptr + len + cap）
//!      base_index  : u64                   (最后被压缩掉的 index; 0 = 无)
//!      base_term   : u64                   (base_index 的任期; 0 = 无)
//!      commit_index: u64                   (已提交的最高 index)
//!    }
//!
//!    entries 数组 (内存):
//! [0] [1] ... [n-1]
//! index=base_index+1 ...index=base_index+n
//!      每个 Entry: { index:u64, term:u64, command:?[]u8, conf:?ConfChange }
//!
//!    映射: 逻辑 index i -> 物理下标 i - base_index - 1 (当 i > base_index)。
//!    base_index 本身也是一条“隐式条目”,用于 AppendEntries 的前缀匹配
//!    (index 0 永远匹配,见 `has`)。

const std = @import("std");
const types = @import("raft_types.zig");

pub const Term = types.Term;
pub const Index = types.Index;
pub const Entry = types.Entry;

/// 带快照 base 的内存日志 image。
pub const RaftLog = struct {
    allocator: std.mem.Allocator,
    entries: std.ArrayList(Entry), // 条目[0].index == base_index + 1
    base_index: Index, // 最后压缩index（0 = 无）
    base_term: Term, // term 共 base_index（0 = 无）
    commit_index: Index,

    /// 创建空日志，无快照前缀 (base 0) 且无提交。
    /// 原因：新节点从空历史开始；base_index=0 表示“未压缩任何内容”，
    /// 与 Index 0 = null index 一致。
    pub fn init(allocator: std.mem.Allocator) RaftLog {
        return .{ .allocator = allocator, .entries = .empty, .base_index = 0, .base_term = 0, .commit_index = 0 };
    }

    /// 释放所有拥有的条目载荷及底层数组，然后 poison `self` 以便调试时 use-after-free 触发。
    pub fn deinit(self: *RaftLog) void {
        for (self.entries.items) |*e| e.deinit(self.allocator);
        self.entries.deinit(self.allocator);
        self.* = undefined;
    }

    /// 最后一条条目的索引；空时为 `base_index`。
    pub fn lastIndex(self: *const RaftLog) Index {
        if (self.entries.items.len == 0) return self.base_index;
        return self.entries.items[self.entries.items.len - 1].index;
    }

    /// 最后一条条目的任期；空时为 `base_term`。
    pub fn lastTerm(self: *const RaftLog) Term {
        if (self.entries.items.len == 0) return self.base_term;
        return self.entries.items[self.entries.items.len - 1].term;
    }

    /// 当且仅当 index/term 匹配已存储条目（index 0 永远匹配）。
    pub fn has(self: *const RaftLog, index: Index, term: Term) bool {
        if (index == 0) return true;
        if (index == self.base_index) return term == self.base_term;
        const e = self.get(index) orelse return false;
        return e.term == term;
    }

    /// 借用的 index 处条目，或 null（包括已被压缩掉的前缀）。
    pub fn get(self: *const RaftLog, index: Index) ?*const Entry {
        if (index <= self.base_index) return null;
        const pos = index - self.base_index - 1;
        if (pos >= self.entries.items.len) return null;
        return &self.entries.items[pos];
    }

    /// 在当前任期追加一条条目；返回其 index。
    pub fn append(self: *RaftLog, term: Term, command: ?[]const u8) !Index {
        std.debug.assert(term > 0);
        const idx = self.lastIndex() + 1;
        const cmd = if (command) |c| try self.allocator.dupe(u8, c) else null;
        errdefer if (cmd) |c| self.allocator.free(c);
        try self.entries.append(self.allocator, .{ .index = idx, .term = term, .command = cmd });
        return idx;
    }

    /// 追加一条成员变更条目，接管 `conf.addr` 的所有权
    /// （已是 owned 缓冲区，不再 dupe）。条目在 encode 时校验；
    /// 调用方应在前置阶段校验形状（见 Node.proposeConfChange）。
    pub fn appendConf(self: *RaftLog, term: Term, conf: types.ConfChange) !Index {
        std.debug.assert(term > 0);
        const idx = self.lastIndex() + 1;
        errdefer {
            var m = conf;
            m.deinit(self.allocator);
        }
        try self.entries.append(self.allocator, .{ .index = idx, .term = term, .command = null, .conf = conf });
        return idx;
    }

    /// 推进 commit index（从不回退；条目必须存在）。
    pub fn commit(self: *RaftLog, index: Index) void {
        std.debug.assert(index > 0);
        std.debug.assert(self.get(index) != null or index == self.base_index);
        if (index > self.commit_index) self.commit_index = index;
    }

    /// 合并从 `first_index` 起的 leader 条目：跳过相同前缀，
    /// 然后覆盖并截断尾部。断言 toydb 规则：
    /// first index 触及日志、base 无任期回退、已提交条目永不被替换。
    pub fn splice(self: *RaftLog, first_index: Index, new_entries: []const Entry) !void {
        if (new_entries.len == 0) return;
        std.debug.assert(first_index >= 1);
        std.debug.assert(first_index <= self.lastIndex() + 1);
        // 跳过与已存储完全相同的条目。
        var start: usize = 0;
        while (start < new_entries.len) {
            const idx = first_index + start;
            const existing = self.get(idx) orelse break;
            if (existing.term != new_entries[start].term) break;
            if (idx <= self.commit_index) {
                // 已提交条目必须完全相同，永不被替换。
                const a = existing.command orelse &.{};
                const b = new_entries[start].command orelse &.{};
                std.debug.assert(std.mem.eql(u8, a, b));
                std.debug.assert((existing.conf == null) == (new_entries[start].conf == null));
            }
            start += 1;
        }
        if (start == new_entries.len) return; // 完全冗余
        const cut_at = first_index + start;
        std.debug.assert(cut_at > self.commit_index);
        // 从 cut_at 起截断尾部。
        while (self.lastIndex() >= cut_at) {
            var tail = self.entries.pop().?;
            tail.deinit(self.allocator);
        }
        // 追加发散的后缀（已 dupe；调用方保留所有权）。
        for (new_entries[start..]) |*e| {
            // 深拷贝 EVERY 载荷分支（command 或 conf）：只拷贝 `command`
            // 会静默地把复制的成员变更条目变成 noop——leader 应用了配置，
            // follower 永远没有（由 conf-change 集群测试发现）。
            var cloned = try e.clone(self.allocator);
            errdefer cloned.deinit(self.allocator);
            try self.entries.append(self.allocator, cloned);
        }
    }

    /// 快照后丢弃 through `last_index`（含）的条目。
    /// 快照自身的 index/term 成为新的 base。
    pub fn compact(self: *RaftLog, last_index: Index, last_term: Term) void {
        std.debug.assert(last_index >= self.base_index);
        std.debug.assert(last_index <= self.lastIndex());
        var n: usize = 0;
        while (n < self.entries.items.len and self.entries.items[n].index <= last_index) : (n += 1) {
            self.entries.items[n].deinit(self.allocator);
        }
        std.mem.copyForwards(Entry, self.entries.items[0..], self.entries.items[n..]);
        self.entries.items.len -= n;
        self.base_index = last_index;
        self.base_term = last_term;
        if (self.commit_index < last_index) self.commit_index = last_index;
    }
};

test "log append/get/has basics" {
    const gpa = std.testing.allocator;
    var log = RaftLog.init(gpa);
    defer log.deinit();
    try std.testing.expectEqual(@as(Index, 0), log.lastIndex());
    try std.testing.expect(log.has(0, 99)); // null index 永远匹配
    const idx1 = try log.append(1, "a");
    const idx2 = try log.append(1, null);
    try std.testing.expectEqual(@as(Index, 1), idx1);
    try std.testing.expectEqual(@as(Index, 2), idx2);
    try std.testing.expectEqual(@as(Term, 1), log.lastTerm());
    try std.testing.expect(log.has(1, 1));
    try std.testing.expect(!log.has(1, 2));
    try std.testing.expect(!log.has(9, 1));
    try std.testing.expectEqualStrings("a", log.get(1).?.command.?);
    log.commit(1);
    try std.testing.expectEqual(@as(Index, 1), log.commit_index);
    log.commit(1); // 幂等，从不回退
    try std.testing.expectEqual(@as(Index, 1), log.commit_index);
}

test "log splice replaces divergent tail" {
    const gpa = std.testing.allocator;
    var log = RaftLog.init(gpa);
    defer log.deinit();
    _ = try log.append(1, "a");
    _ = try log.append(1, "b");
    _ = try log.append(2, "c");
    log.commit(1);
    // 相同前缀被跳过；发散后缀覆盖。
    var incoming = [_]Entry{
        .{ .index = 2, .term = 1, .command = try gpa.dupe(u8, "b") },
        .{ .index = 3, .term = 3, .command = try gpa.dupe(u8, "c2") },
        .{ .index = 4, .term = 3, .command = null },
    };
    defer for (&incoming) |*e| e.deinit(gpa);
    try log.splice(2, &incoming);
    try std.testing.expectEqual(@as(Index, 4), log.lastIndex());
    try std.testing.expectEqual(@as(Term, 3), log.lastTerm());
    try std.testing.expectEqualStrings("c2", log.get(3).?.command.?);
    try std.testing.expect(log.get(4).?.command == null);
    // 已提交条目未动。
    try std.testing.expectEqualStrings("a", log.get(1).?.command.?);
}

test "log splice deep-copies conf entries" {
    const gpa = std.testing.allocator;
    var log = RaftLog.init(gpa);
    defer log.deinit();
    _ = try log.append(1, null);
    // 复制的成员变更条目必须在拷贝过程中保留 conf 分支
    // （只拷贝 command 会静默地把它降级为 noop）。
    {
        var incoming = [_]Entry{
            .{ .index = 2, .term = 1, .command = null, .conf = .{ .op = .add, .node = 7, .addr = try gpa.dupe(u8, "10.0.0.7:1") } },
        };
        defer for (&incoming) |*e| e.deinit(gpa);
        try log.splice(2, &incoming);
    }
    // 源被释放后仍可读，证明为深拷贝。
    const stored = log.get(2).?;
    try std.testing.expect(stored.conf != null);
    try std.testing.expectEqual(types.ConfOp.add, stored.conf.?.op);
    try std.testing.expectEqual(@as(types.NodeID, 7), stored.conf.?.node);
    try std.testing.expectEqualStrings("10.0.0.7:1", stored.conf.?.addr);
    try std.testing.expect(stored.command == null);
    // 冗余的 re-splice 是 no-op，不是 double free。
    {
        var again = [_]Entry{
            .{ .index = 2, .term = 1, .command = null, .conf = .{ .op = .add, .node = 7, .addr = try gpa.dupe(u8, "10.0.0.7:1") } },
        };
        defer for (&again) |*e| e.deinit(gpa);
        try log.splice(2, &again);
    }
    try std.testing.expectEqual(@as(Index, 2), log.lastIndex());
}

test "log compact advances base" {
    const gpa = std.testing.allocator;
    var log = RaftLog.init(gpa);
    defer log.deinit();
    _ = try log.append(1, "a");
    _ = try log.append(2, "b");
    _ = try log.append(2, "c");
    log.commit(2);
    log.compact(2, 2);
    try std.testing.expectEqual(@as(Index, 2), log.base_index);
    try std.testing.expectEqual(@as(Term, 2), log.base_term);
    try std.testing.expect(log.get(1) == null);
    try std.testing.expect(log.get(2) == null); // 压实
    try std.testing.expect(log.has(2, 2)); // 基础匹配
    try std.testing.expect(!log.has(2, 1));
    try std.testing.expectEqualStrings("c", log.get(3).?.command.?);
    const idx4 = try log.append(2, "d");
    try std.testing.expectEqual(@as(Index, 4), idx4);
}
