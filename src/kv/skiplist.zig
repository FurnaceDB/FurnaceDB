//! 作为 MemTable 后端的确定性跳表。
//! 键为编码后的 internal key（user ++ trailer），按
//! Pebble internal 顺序排序（user 升序，seq 降序）。值为不透明字节。
//! zig-modern：unmanaged ArrayList、显式 allocator、xorshift 高度。
//!
//! # 为什么 memtable 用跳表
//!
//! memtable 需要“按键有序插入 + 按键查找 + 顺序扫描”，且写入频繁、
//! 需要可预测的延迟。跳表用随机高度的多层链表实现 O(log n) 的查找/
//! 插入，且插入只改局部指针，无旋转/重平衡；内存布局对缓存友好，
//! 迭代天然有序。确定性 PRNG 让高度生成可复现，便于测试与调试。
//!
//! # 比喻
//!
//! 像多层地铁线路图：底层是所有站的慢车，上层是跳站的快车；找站时
//! 先坐快车跳到附近，再下到慢车精确定位。插入新站只在局部加节点，
//! 不用重建整条线路。
//!
//! # 明确不做
//!
//! - 不做并发安全：单写者/多读者由 MemTable 层的锁或 snapshot 保证。
//! - 不做磁盘/持久化：纯内存结构；落盘由 WAL + SST。
//! - 不做自平衡树的严格高度保证：高度随机，最坏 O(n)，但概率极低。
//! - 不拥有比较器：顺序由 `keys.InternalKey.compareEncoded` 固定。
//!
//! # 不变量
//!
//! - 节点按 encoded internal key 升序链接；同 key 的不同 seq 版本相邻。
//! - `head` 是哨兵节点，key 为空，高度 max_height；所有 level 的头指针
//!   从 head 出发。
//! - `height` 是当前最大已用层数 (1..max_height)；空表 height=1。
//! - `len` 是节点数；`approx_size` 是内存占用估算，用于 flush 触发。
//! - `get(user_key, snapshot)` 返回 seq <= snapshot 的最新版本。
//! - `isShadowed` 在 newest-first 扫描中遇到 tombstone 即返回 true；
//!   MERGE 不打断 tombstone 传播。
//!
//! # 节点与塔布局 (ASCII)
//!
//!    Node
//!    +------------------+-----------------------------+
//!    | key: []u8        | owned encoded internal key  |
//!    | value: []u8      | owned value (tombstone 可空)|
//!    | height: usize    | tower 层数 (1..max_height)  |
//!    | next: [max_height]?*Node | 每层后继指针        |
//!    +------------------+-----------------------------+
//!    max_height = 12
//!
//!    SkipList (空表)
//!    head (sentinel, height=12)
//!      next[11] -> null
//!      ...
//!      next[0]  -> null
//!    height=1, len=0, prng=0x9e37..., approx_size=0
//!
//!    多节点塔示意图 (level 2 与 level 0 链接)
//!    level2: head ------> A -----------------> D
//!    level1: head -> A -> B -------------> D
//!    level0: head -> A -> B -> C -> D -> E
//!
//! # 查找流程
//!
//!    findGreaterOrEqual(key):
//!      从最高层向右、向下扫描，记录每层前驱到 prev_out；
//!      返回 key 的第一个 >= 候选。prev_out 用于插入时拼接塔。

const std = @import("std");
const keys = @import("keys.zig");

/// 跳表节点的最大塔高度。
pub const max_height: usize = 12;

fn orderEncoded(a: []const u8, b: []const u8) std.math.Order {
    return keys.InternalKey.compareEncoded(a, b);
}

/// 持有拥有所有权的编码键与值的跳表塔。
pub const Node = struct {
    /// 拥有所有权的编码 internal key。
    key: []u8, // 编码后的 internal key，拥有所有权
    /// 拥有所有权的值（tombstone 可为空）。
    value: []u8, // 拥有所有权（tombstone 可为空）
    /// 塔高度（1..max_height）。
    height: usize,
    /// 每层前向链接。
    next: [max_height]?*Node,
};

/// 以编码后的 internal key 为键的确定性跳表。
pub const SkipList = struct {
    /// 节点与拥有所有权缓冲区的 allocator。
    allocator: std.mem.Allocator,
    /// 哨兵 head 节点（height=max_height）。
    head: *Node,
    /// 当前最大已用高度。
    height: usize,
    /// 数据节点数。
    len: usize,
    /// 确定性高度的 xorshift PRNG 状态。
    prng: u64,
    /// 近似内存占用（flush 触发）。
    approx_size: usize,

    /// 带确定性 xorshift 高度的空列表。
    pub fn init(allocator: std.mem.Allocator) !SkipList {
        const head = try allocator.create(Node);
        head.* = .{
            .key = &.{},
            .value = &.{},
            .height = max_height,
            .next = std.mem.zeroes([max_height]?*Node),
        };
        return .{
            .allocator = allocator,
            .head = head,
            .height = 1,
            .len = 0,
            .prng = 0x9e3779b97f4a7c15,
            .approx_size = 0,
        };
    }

    /// 释放所有节点/键/值并使 self 失效。
    pub fn deinit(self: *SkipList) void {
        var cur = self.head.next[0];
        while (cur) |n| {
            const nxt = n.next[0];
            self.allocator.free(n.key);
            self.allocator.free(n.value);
            self.allocator.destroy(n);
            cur = nxt;
        }
        self.allocator.destroy(self.head);
        self.* = undefined;
    }

    fn randHeight(self: *SkipList) usize {
        // xorshift64*；分支概率 1/4，类似 LevelDB 以获得更短的塔。
        var h: usize = 1;
        while (h < max_height) {
            self.prng ^= self.prng >> 12;
            self.prng ^= self.prng << 25;
            self.prng ^= self.prng >> 27;
            const r = (self.prng *% 2685821657736338717) >> 32;
            if ((r & 3) != 0) break;
            h += 1;
        }
        return h;
    }

    fn findGreaterOrEqual(self: *SkipList, key: []const u8, prev_out: ?*[max_height]*Node) ?*Node {
        var prev = self.head;
        var level: usize = self.height;
        var pbuf: [max_height]*Node = undefined;
        while (level > 0) {
            level -= 1;
            var nxt = prev.next[level];
            while (nxt) |n| {
                if (orderEncoded(n.key, key) != .lt) break;
                prev = n;
                nxt = n.next[level];
            }
            pbuf[level] = prev;
        }
        if (prev_out) |po| po.* = pbuf;
        const cand = prev.next[0];
        return cand;
    }

    /// 插入或替换。接管拷贝的所有权（拷贝输入）。
    /// 插入或替换一个编码条目（输入会被拷贝）。
    pub fn put(self: *SkipList, enc_key: []const u8, value: []const u8) !void {
        var prev: [max_height]*Node = undefined;
        const cand = self.findGreaterOrEqual(enc_key, &prev);
        if (cand) |n| {
            if (std.mem.eql(u8, n.key, enc_key)) {
                // 替换值
                self.approx_size -= n.value.len;
                const nv = try self.allocator.dupe(u8, value);
                self.allocator.free(n.value);
                n.value = nv;
                self.approx_size += nv.len;
                return;
            }
        }
        const h = self.randHeight();
        if (h > self.height) {
            var i = self.height;
            while (i < h) : (i += 1) prev[i] = self.head;
            self.height = h;
        }
        const nk = try self.allocator.dupe(u8, enc_key);
        errdefer self.allocator.free(nk);
        const nv = try self.allocator.dupe(u8, value);
        errdefer self.allocator.free(nv);
        const node = try self.allocator.create(Node);
        node.* = .{
            .key = nk,
            .value = nv,
            .height = h,
            .next = std.mem.zeroes([max_height]?*Node),
        };
        for (0..h) |i| {
            node.next[i] = prev[i].next[i];
            prev[i].next[i] = node;
        }
        self.len += 1;
        self.approx_size += nk.len + nv.len + @sizeOf(Node);
    }

    /// (user_key, maxSeq) 的 seek 编码：排序在 user_key 的所有版本之前。
    const UserSeek = struct {
        enc: []const u8,
        owned: ?[]u8,

        fn deinit(self: *UserSeek, allocator: std.mem.Allocator) void {
            if (self.owned) |b| allocator.free(b);
        }
    };

    fn userSeekKey(self: *SkipList, user_key: []const u8, stack_buf: []u8) !UserSeek {
        if (user_key.len + 8 <= stack_buf.len) {
            @memcpy(stack_buf[0..user_key.len], user_key);
            keys.encodeTrailer(stack_buf[user_key.len..][0..8], keys.kMaxSequenceNum, .set);
            return .{ .enc = stack_buf[0 .. user_key.len + 8], .owned = null };
        }
        const b = try self.allocator.alloc(u8, user_key.len + 8);
        @memcpy(b[0..user_key.len], user_key);
        keys.encodeTrailer(b[user_key.len..][0..8], keys.kMaxSequenceNum, .set);
        return .{ .enc = b, .owned = b };
    }

    /// 查找 user_key 中 seq <= snapshot 的最新条目。
    /// 返回借用的 key/value（不要 free）。
    /// 查找 user_key 中 seq <= snapshot 的最新条目。
    /// 返回借用的 key/value（不要 free）。长 key 堆回退
    /// 大声传播 OOM 而非回答 "not found"。
    pub fn get(self: *SkipList, user_key: []const u8, snapshot: keys.SequenceNum) !?keys.VersionHit {
        // seek 到 (user_key, maxSeq)，排序在 user_key 的所有版本之前。
        // 然后向前扫描，当 user 匹配时选第一个可见。
        var buf: [1024]u8 = undefined;
        var seek = try self.userSeekKey(user_key, &buf);
        defer seek.deinit(self.allocator);
        var cur = self.findGreaterOrEqual(seek.enc, null);
        while (cur) |n| {
            const d = keys.InternalKey.decodeBorrowed(n.key) catch break;
            if (!std.mem.eql(u8, d.user_key, user_key)) break;
            if (d.seq <= snapshot) {
                return .{ .enc_key = n.key, .value = n.value, .seq = d.seq, .kind = d.kind };
            }
            cur = n.next[0];
        }
        return null;
    }

    /// 链感知的 tombstone 遮蔽：从最新可见版本开始遍历，
    /// 经过 merge operands，直到 SET（false）或 DEL/SINGLEDEL（true）。
    /// 最新处单独的 MERGE 位于 tombstone 之上仍算被遮蔽。
    pub fn isShadowed(self: *SkipList, user_key: []const u8, snapshot: keys.SequenceNum) !bool {
        var buf: [1024]u8 = undefined;
        var seek = try self.userSeekKey(user_key, &buf);
        defer seek.deinit(self.allocator);
        var cur = self.findGreaterOrEqual(seek.enc, null);
        while (cur) |n| {
            const d = keys.InternalKey.decodeBorrowed(n.key) catch return false;
            if (!std.mem.eql(u8, d.user_key, user_key)) return false;
            if (d.seq > snapshot) {
                cur = n.next[0];
                continue;
            }
            switch (d.kind) {
                .set => return false,
                .merge => {
                    cur = n.next[0];
                    continue;
                },
                .del, .singledel, .deletesized => return true,
                .rangedel, _ => {
                    cur = n.next[0];
                    continue;
                },
            }
        }
        return false;
    }

    /// internal-key 顺序的前向游标。
    pub const Iterator = struct {
        /// 拥有的列表。
        list: *SkipList,
        /// 当前节点（null => 耗尽）。
        cur: ?*Node,

        /// 定位到第一项。
        pub fn seekToFirst(self: *Iterator) void {
            self.cur = self.list.head.next[0];
        }

        /// 定位到第一项 >= `enc_key`。
        pub fn seek(self: *Iterator, enc_key: []const u8) void {
            self.cur = self.list.findGreaterOrEqual(enc_key, null);
        }

        /// 游标越过最后一项后为 false。
        pub fn valid(self: *const Iterator) bool {
            return self.cur != null;
        }

        /// 前进一步。
        pub fn next(self: *Iterator) void {
            if (self.cur) |n| self.cur = n.next[0];
        }

        /// 游标处借用的编码键。
        pub fn key(self: *const Iterator) []const u8 {
            return self.cur.?.key;
        }

        /// 游标处借用的值。
        pub fn value(self: *const Iterator) []const u8 {
            return self.cur.?.value;
        }
    };

    /// 游标定位到第一项。
    pub fn iterator(self: *SkipList) Iterator {
        return .{ .list = self, .cur = self.head.next[0] };
    }
};

test "skiplist put/get ordering" {
    const gpa = std.testing.allocator;
    var sl = try SkipList.init(gpa);
    defer sl.deinit();

    // 为同一键插入 v1 seq=1、v2 seq=2
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "foo");
        keys.encodeTrailer(enc[3..][0..8], 1, .set);
        try sl.put(enc[0..11], "v1");
    }
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "foo");
        keys.encodeTrailer(enc[3..][0..8], 2, .set);
        try sl.put(enc[0..11], "v2");
    }
    {
        var enc: [16]u8 = undefined;
        @memcpy(enc[0..3], "bar");
        keys.encodeTrailer(enc[3..][0..8], 1, .set);
        try sl.put(enc[0..11], "bar-v");
    }
    try std.testing.expectEqual(@as(usize, 3), sl.len);
    const g1 = (try sl.get("foo", keys.kMaxSequenceNum)).?;
    try std.testing.expectEqualStrings("v2", g1.value);
    const g2 = (try sl.get("foo", 1)).?;
    try std.testing.expectEqualStrings("v1", g2.value);
    try std.testing.expect((try sl.get("foo", 0)) == null);
    try std.testing.expectEqualStrings("bar-v", (try sl.get("bar", 99)).?.value);

    // iterator 全局有序
    var it = sl.iterator();
    var count: usize = 0;
    var prev: ?[]const u8 = null;
    while (it.valid()) : (it.next()) {
        if (prev) |p| {
            try std.testing.expect(orderEncoded(p, it.key()) != .gt);
        }
        prev = it.key();
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), count);
}

test "skiplist replace" {
    const gpa = std.testing.allocator;
    var sl = try SkipList.init(gpa);
    defer sl.deinit();
    var enc: [16]u8 = undefined;
    @memcpy(enc[0..1], "k");
    keys.encodeTrailer(enc[1..][0..8], 5, .set);
    try sl.put(enc[0..9], "a");
    try sl.put(enc[0..9], "b");
    try std.testing.expectEqual(@as(usize, 1), sl.len);
    try std.testing.expectEqualStrings("b", (try sl.get("k", 99)).?.value);
}
