//! FileCache：打开的 SSTable handle 缓存。
//! 在 API 层对应 Pebble 的 file_cache.go。按文件号缓存已解析的
//! TableReader，采用 LRU-ish 的淘汰策略。
//!
//! # 为什么缓存打开的 TableReader
//!
//! 打开一个 SSTable 要读 footer、解析并常驻 index block、校验 CRC，
//! 成本远高于一次 Get。热表会被反复读，如果每次 Get 都重新打开，
//! 磁盘 I/O 与解析成本会主导读延迟。FileCache 把“已打开的 reader”
//! 按文件号留着，命中时直接复用，把重复打开压到零。
//!
//! # 比喻
//!
//! 像图书馆的“已打开书架”：热门书不必每次从仓库重新取、重新翻到
//! 目录页，直接从手边书架拿。容量满了就按“最早放进来的先收走”
//! (FIFO) 腾位，而不是按最近使用；这是有意的简化，避免维护访问
//! 时间戳。
//!
//! # 明确不做
//!
//! - 不是线程安全的：单线程使用，不加锁；并发访问需要外部串行化。
//! - 不是精确 LRU：只记录插入顺序，不更新“最近使用”；命中不会
//!   改变淘汰顺序。
//! - 不缓存文件内容块：块缓存是 `util.BlockCache` 的职责；这里只
//!   缓存解析后的 reader（索引常驻）。
//! - 不负责文件生命周期：删除文件后调用方必须 `evict`，否则会保留
//!   悬空 reader。
//!
//! # 不变量
//!
//! - `capacity >= 1`（0 在 init 时转为 32）。
//! - `map` 与 `order` 表达同一集合：每个 file_num 在 map 中出现 iff
//!   出现在 order 中；order 无重复。
//! - `order` 按插入时间升序；索引 0 是下一个被淘汰的候选。
//! - 每个 map value 都是堆分配的 `*TableReader`，FileCache 拥有其
//!   生命周期，`deinit`/`evict` 时释放。
//!
//! # 内存布局 (ASCII)
//!
//!    FileCache
//!    +------------------+     +---------------------------+
//!    | allocator        |     | order: ArrayList(u64)     |
//!    | capacity: usize  |     | [f7, f3, f9]  (oldest->  |
//!    | hits, misses     |     |                newest)    |
//!    +------------------+     +---------------------------+
//!    | map: HashMap<u64, *TableReader>                   |
//!    | f7 -> *Reader7, f3 -> *Reader3, f9 -> *Reader9    |
//!    +---------------------------------------------------+
//!
//! # 淘汰流程
//!
//!    insert(file_num, reader):
//!      if file_num 已存在 -> 替换 value (旧 reader 释放)
//!      while count >= capacity:
//!          oldest = order.orderedRemove(0)   // FIFO
//!          if map.fetchRemove(oldest): deinit + destroy reader
//!      map.put(file_num, reader)
//!      order.append(file_num)

const std = @import("std");
const sstable = @import("sstable.zig");

/// 很小的 reader 缓存：file_num -> 拥有所有权的 TableReader。
/// 超过容量时淘汰最旧（FIFO）。单线程。
pub const FileCache = struct {
    /// 用于 map、order 列表与拥有所有权的 reader 的 allocator。
    allocator: std.mem.Allocator,
    /// 保留的 reader 最大数量（init 将 0 归一化为 32）。
    capacity: usize,
    /// 缓存文件号的插入顺序；索引 0 是下一个被淘汰的。
    order: std.ArrayList(u64),
    /// file_num -> 堆拥有的 *TableReader。
    map: std.AutoHashMapUnmanaged(u64, *sstable.TableReader),
    /// 累计缓存命中（用于诊断/调优）。
    hits: u64 = 0,
    /// 累计缓存未命中（用于诊断/调优）。
    misses: u64 = 0,

    /// 最多持有 `capacity` 个打开 reader 的缓存（0 选默认）。
    pub fn init(allocator: std.mem.Allocator, capacity: usize) FileCache {
        return .{ .allocator = allocator, .capacity = if (capacity == 0) 32 else capacity, .order = .empty, .map = .empty };
    }

    /// 释放所有缓存 reader 与容器。
    pub fn deinit(self: *FileCache) void {
        var it = self.map.valueIterator();
        while (it.next()) |rp| {
            rp.*.deinit();
            self.allocator.destroy(rp.*);
        }
        self.map.deinit(self.allocator);
        self.order.deinit(self.allocator);
    }

    /// 借出的缓存 reader（若存在）。
    pub fn lookup(self: *FileCache, file_num: u64) ?*sstable.TableReader {
        if (self.map.get(file_num)) |r| {
            self.hits += 1;
            return r;
        }
        self.misses += 1;
        return null;
    }

    /// 接管 `reader` 的所有权，淘汰超过容量的最旧条目。
    pub fn insert(self: *FileCache, file_num: u64, reader: *sstable.TableReader) !void {
        if (self.map.contains(file_num)) {
            // 替换
            if (self.map.get(file_num)) |old| {
                old.deinit();
                self.allocator.destroy(old);
            }
            try self.map.put(self.allocator, file_num, reader);
            return;
        }
        while (self.map.count() >= self.capacity) {
            const oldest = self.order.orderedRemove(0);
            if (self.map.fetchRemove(oldest)) |kv| {
                kv.value.deinit();
                self.allocator.destroy(kv.value);
            }
        }
        try self.map.put(self.allocator, file_num, reader);
        try self.order.append(self.allocator, file_num);
    }

    /// 删除一个条目（不存在时 no-op），例如文件删除后。
    pub fn evict(self: *FileCache, file_num: u64) void {
        if (self.map.fetchRemove(file_num)) |kv| {
            kv.value.deinit();
            self.allocator.destroy(kv.value);
        }
        for (self.order.items, 0..) |n, i| {
            if (n == file_num) {
                _ = self.order.orderedRemove(i);
                break;
            }
        }
    }
};

test "filecache insert/lookup/evict" {
    const gpa = std.testing.allocator;
    var c = FileCache.init(gpa, 2);
    defer c.deinit();
    try std.testing.expect(c.lookup(1) == null);

    // 构建一个用于缓存的小表。
    var b = try sstable.TableBuilder.init(gpa, 256);
    defer b.deinit();
    var ek: std.ArrayList(u8) = .empty;
    defer ek.deinit(gpa);
    try ek.appendSlice(gpa, "k");
    var tr: [8]u8 = undefined;
    const keys = @import("keys.zig");
    keys.encodeTrailer(&tr, 1, .set);
    try ek.appendSlice(gpa, &tr);
    try b.add(ek.items, "v");
    const bytes = try b.finish();
    const r = try gpa.create(sstable.TableReader);
    r.* = try sstable.TableReader.open(gpa, bytes);
    try c.insert(7, r);
    try std.testing.expect(c.lookup(7) != null);
    c.evict(7);
    try std.testing.expect(c.lookup(7) == null);
}
