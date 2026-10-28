//! FileCache: open SSTable handle cache.
//! Mirrors Pebble's file_cache.go at the API level. Caches parsed
//! TableReaders by file number with an LRU-ish eviction policy.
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

/// Very small reader cache: maps file_num -> owned TableReader.
/// Evicts oldest (FIFO) beyond capacity. Single-threaded.
pub const FileCache = struct {
    /// Allocator used for the map, order list and owned readers.
    allocator: std.mem.Allocator,
    /// Maximum number of readers retained (init normalizes 0 to 32).
    capacity: usize,
    /// Insertion order of cached file numbers; index 0 is next to evict.
    order: std.ArrayList(u64),
    /// file_num -> heap-owned *TableReader.
    map: std.AutoHashMapUnmanaged(u64, *sstable.TableReader),
    /// Cumulative cache hits (for diagnostics/tuning).
    hits: u64 = 0,
    /// Cumulative cache misses (for diagnostics/tuning).
    misses: u64 = 0,

    /// Cache holding at most `capacity` open readers (0 selects a default).
    pub fn init(allocator: std.mem.Allocator, capacity: usize) FileCache {
        return .{ .allocator = allocator, .capacity = if (capacity == 0) 32 else capacity, .order = .empty, .map = .empty };
    }

    /// Release every cached reader and the containers.
    pub fn deinit(self: *FileCache) void {
        var it = self.map.valueIterator();
        while (it.next()) |rp| {
            rp.*.deinit();
            self.allocator.destroy(rp.*);
        }
        self.map.deinit(self.allocator);
        self.order.deinit(self.allocator);
    }

    /// Borrowed cached reader, if present.
    pub fn lookup(self: *FileCache, file_num: u64) ?*sstable.TableReader {
        if (self.map.get(file_num)) |r| {
            self.hits += 1;
            return r;
        }
        self.misses += 1;
        return null;
    }

    /// Take ownership of `reader`, evicting oldest entries past capacity.
    pub fn insert(self: *FileCache, file_num: u64, reader: *sstable.TableReader) !void {
        if (self.map.contains(file_num)) {
            // replace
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

    /// Drop one entry (no-op when absent), e.g. after file deletion.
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

    // Build a tiny table to cache.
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
