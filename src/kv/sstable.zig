//! SSTable：Pebble/LevelDB 风格的 sorted string table。
//! 比喻：SSTable 是带目录的档案柜——先翻目录,再开一个抽屉。
//!
//! # 为什么 SSTable 要分块 + 索引 + 过滤器
//!
//! 把所有键值对塞进一个排序数组就能查找,但每次读都要 O(log n) 磁盘
//! 定位且无法跳过不相关的数据。分块让“一个块是一次 I/O 单位”,
//! 索引块记录每个数据块的分隔键与位置,先二分索引再读一个块;
//! 过滤器 (Bloom) 让“键肯定不在本表”时完全跳过 I/O。三者合起来
//! 把随机读从“整表扫描”降到“1~2 次块读”。
//!
//! # 文件物理布局 (偏移/字节宽)
//!
//!    +--------+-----+--------+-------------+-------------+-------------+----------+
//!    | data   | ... | data   | filter      | metaindex   | index       | footer   |
//!    +--------+-----+--------+-------------+-------------+-------------+----------+
//!    读取顺序: footer -> metaindex -> filter -> index
//!
//! 更精确的本端口布局 (每个块后紧跟 5 字节 trailer):
//!
//!    [data block 0][5B trailer]
//!    [data block 1][5B trailer]
//!    ...
//!    [filter block][5B trailer]   (bits_len u32 + bits + probes u8)
//!    [index block][5B trailer]     (prefix-compressed separators + handles)
//!    [footer 40B]                  (index_off u64, index_len u64,
//!                                   filter_off u64, filter_len u64, magic u64)
//!
//! Footer 在文件末尾,所以只需要一次定位读;元索引/索引是“结构块”,
//! 打开即校验 CRC。数据块留到 Get/迭代时再读,避免打开大表时
//! 把所有块都加载一遍。
//!
//! 打开读取顺序 (物理):
//!   1. ReadAt(size-40, 40) -> footer
//!   2. footer.filter_off/len -> filter block (可选, 校验 CRC)
//!   3. footer.index_off/len -> index block (常驻, 校验 CRC)
//!   4. index 二分 -> data block (按需, 校验 CRC + 解压)
//!
//! # Footer 物理布局 (共 40 字节, 本端口)
//!
//!    +----------+----------+----------+----------+----------+
//!    | index_off| index_len|filter_off|filter_len|  magic   |
//!    |  u64 LE  |  u64 LE  |  u64 LE  |  u64 LE  |  u64 LE|
//!    +----------+----------+----------+----------+----------+
//!    0          8          16         24         32         40 (EOF)
//!
//! 定长的唯一目的:打开文件时只需读末尾 40 字节,就能拿到索引位置,
//! 不必扫描全文件。魔数放在最后 8 字节,作用是“快速否定”:打开任意
//! 文件时先读末尾,魔数不对就不是本端口的 SSTable。
//!
//! # Block 物理布局 (块数据, 不含 5B trailer)
//!
//!    +--------+--------+-----+--------+----------+----------+-----+----------+
//!    | entry0 | entry1 | ... | entryN | restart0 | restart1 | ... | numRest  |
//!    +--------+--------+-----+--------+----------+----------+-----+----------+
//!    entry = shared_len(varint)+non_shared_len(varint)+value_len(varint)
//!            + key_delta(non_shared bytes)+value(value_len bytes)
//!    restart_i = uint32 块内偏移 (4B); numRest = uint32 个数 (4B, 块末尾)
//!    文件层再追加 trailer: compression(1B)+CRC(4B)
//!
//! # Block trailer (5 字节)
//!
//!    +-------------+----------------+
//!    | comp type   | masked CRC32c  |
//!    | 1 B         | 4 B LE         |
//!    +-------------+----------------+
//!    CRC 覆盖“块内容 + 类型字节”,而不是只覆盖内容:如果类型字节被
//!    篡改 (例如把 Snappy 改成 None),校验会失败,而不是让解压器去
//!    猜一段错误数据。
//!
//! # BlockHandle (块指针)
//!
//!    句柄 = 块偏移 (uvarint) + 块大小 (uvarint, 不含 trailer), 共 <= 20 字节。
//!    用 varint 而不是固定 8 字节:偏移/大小通常不大,能省下几字节;
//!    句柄本身很小,但索引块里有成千上万个,累积起来很可观。
//!
//! # 为什么用前缀压缩 + 重启点
//!
//! 相邻键通常共享长前缀 (例如 "user:1001:...", "user:1002:...")。
//! 前缀压缩把共同部分只存一次,块体积能缩小数倍;但完全压缩会让
//! Seek 变成 O(块大小) 的线性扫描。重启点每 16 条重置一次共享长度,
//! Seek 只需要先二分重启点,再线性扫 ≤16 条,是“体积 vs 速度”的
//! 经典平衡 (restart_interval=16)。
//!
//! # 为什么 reader 懒解码
//!
//! 打开表时只解析 footer/filter/index (小, 常驻);数据块留到 Get/迭代
//! 时再读,避免打开大表时把所有块都加载一遍。Bloom 负查询甚至可以
//! 完全不碰数据块。

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const merger_mod = @import("merger.zig");
const compression_mod = @import("compression.zig");

/// 默认 data block 目标大小。
pub const default_block_size: usize = 4096;
/// block 内 restart 点之间的条目数。
pub const restart_interval: usize = 16;
/// 编码后的 footer 长度（字节）。
pub const footer_len: usize = 8 + 8 + 8 + 8 + 8;
/// 文件 magic（自定义格式，不兼容 Pebble/RocksDB）。
pub const magic: u64 = 0x5a47454c42424550; // "PPEBLEGZ"-ish
/// block trailer 编解码器 tag。
pub const compression_none: u8 = 0;
pub const compression_snappy: u8 = 1;
pub const compression_zstd: u8 = 2;
pub const compression_lz4: u8 = 3;
/// Bloom filter 大小（字节）与 probe 数。
pub const filter_bytes: usize = 1024;
pub const filter_probes: u8 = 7;

fn sharedPrefix(a: []const u8, b: []const u8) usize {
    var i: usize = 0;
    const n = @min(a.len, b.len);
    while (i < n and a[i] == b[i]) : (i += 1) {}
    return i;
}

/// 文件内 block 的 (offset, size) 指针。
pub const BlockHandle = struct {
    offset: u64,
    size: u64, // block data len WITHOUT trailer

    /// 追加 uvarint 对 (offset, size)。
    pub fn encode(self: *const BlockHandle, list: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
        try util.encodeUvarint(list, gpa, self.offset);
        try util.encodeUvarint(list, gpa, self.size);
    }

    /// 从前面切出一个 handle，报告消费的字节数。
    pub fn decode(buf: []const u8) !struct { h: BlockHandle, len: usize } {
        const a = try util.decodeUvarint(buf);
        const b = try util.decodeUvarint(buf[a.len..]);
        return .{ .h = .{ .offset = a.value, .size = b.value }, .len = a.len + b.len };
    }
};

fn writeBlockWithTrailer(file: *std.ArrayList(u8), gpa: std.mem.Allocator, block_data: []const u8) !BlockHandle {
    return writeBlockWithTrailerCompressed(file, gpa, block_data, .none, 3);
}

fn writeBlockWithTrailerCompressed(
    file: *std.ArrayList(u8),
    gpa: std.mem.Allocator,
    block_data: []const u8,
    comp: compression_mod.Compression,
    zstd_level: i32,
) !BlockHandle {
    const off: u64 = @intCast(file.items.len);
    const ctype: u8 = comp.toU8();
    const payload = try compression_mod.compressLevel(gpa, comp, block_data, zstd_level);
    defer gpa.free(payload);
    try file.appendSlice(gpa, payload);
    try file.append(gpa, ctype);
    var c: u32 = util.crc32c(payload, 0);
    c = util.crc32c(&[_]u8{ctype}, c);
    var crcb: [4]u8 = undefined;
    std.mem.writeInt(u32, &crcb, util.maskCrc(c), .little);
    try file.appendSlice(gpa, &crcb);
    return .{ .offset = off, .size = payload.len };
}

fn verifyBlock(gpa: std.mem.Allocator, data: []const u8) ![]u8 {
    // data 含 trailer（最后 5 字节）。返回 OWNED 解压 block。
    if (data.len < 5) return error.Corruption;
    const stored = data[0 .. data.len - 5];
    const ctype = data[data.len - 5];
    const want = std.mem.readInt(u32, data[data.len - 4 ..][0..4], .little);
    var c: u32 = util.crc32c(stored, 0);
    c = util.crc32c(&[_]u8{ctype}, c);
    if (util.maskCrc(c) != want) return error.Corruption;
    const comp = compression_mod.Compression.fromU8(ctype);
    // 未知尾部枚举值经 fromU8 映射为 .none；校验原始字节。
    // zstd 表仅在运行时库存在处解码；其它地方
    // decompress() 报告 UnsupportedCompression（绝不静默垃圾）。
    if (ctype != compression_none and ctype != compression_snappy and
        ctype != compression_zstd and ctype != compression_lz4) return error.UnsupportedCompression;
    return compression_mod.decompress(gpa, comp, stored);
}

// 解码带 restarts 的 data/index block 为列表。调用方拥有拷贝。
/// 从一个 block 解码出的 owned key/value 列表。
pub const DecodedBlock = struct {
    keys: std.ArrayList([]u8),
    values: std.ArrayList([]u8),

    /// 释放解码出的 key/value 拷贝。
    pub fn deinit(self: *DecodedBlock, gpa: std.mem.Allocator) void {
        for (self.keys.items) |k| gpa.free(k);
        for (self.values.items) |v| gpa.free(v);
        self.keys.deinit(gpa);
        self.values.deinit(gpa);
    }
};

/// 解码带 restart 点的前缀压缩 block（调用方拥有）。
pub fn decodeBlock(gpa: std.mem.Allocator, block_data: []const u8) !DecodedBlock {
    var out_keys: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out_keys.items) |k| gpa.free(k);
        out_keys.deinit(gpa);
    }
    var out_vals: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out_vals.items) |v| gpa.free(v);
        out_vals.deinit(gpa);
    }
    if (block_data.len < 4) return error.Corruption;
    const num_restarts = std.mem.readInt(u32, block_data[block_data.len - 4 ..][0..4], .little);
    // 先做溢出检查的边界：构造的 count 必须产生 Corruption，
    // 而非下溢减法。
    const restarts_bytes = std.math.mul(u64, num_restarts, 4) catch return error.Corruption;
    if (restarts_bytes + 4 > block_data.len) return error.Corruption;
    const restarts_off: usize = block_data.len - 4 - @as(usize, @intCast(restarts_bytes));
    var pos: usize = 0;
    var last_key: std.ArrayList(u8) = .empty;
    defer last_key.deinit(gpa);
    while (pos < restarts_off) {
        const s = try util.decodeUvarint(block_data[pos..]);
        pos += s.len;
        const ns = try util.decodeUvarint(block_data[pos..]);
        pos += ns.len;
        const vl = try util.decodeUvarint(block_data[pos..]);
        pos += vl.len;
        const shared: usize = std.math.cast(usize, s.value) orelse return error.Corruption;
        const non_shared: usize = std.math.cast(usize, ns.value) orelse return error.Corruption;
        const vlen: usize = std.math.cast(usize, vl.value) orelse return error.Corruption;
        if (shared > last_key.items.len) return error.Corruption;
        const need = std.math.add(usize, non_shared, vlen) catch return error.Corruption;
        if (need > restarts_off - pos) return error.Corruption;
        // 重建 key
        var full: std.ArrayList(u8) = .empty;
        errdefer full.deinit(gpa);
        try full.appendSlice(gpa, last_key.items[0..shared]);
        try full.appendSlice(gpa, block_data[pos .. pos + non_shared]);
        pos += non_shared;
        const vd = try gpa.dupe(u8, block_data[pos .. pos + vlen]);
        pos += vlen;
        const kd = try full.toOwnedSlice(gpa);
        try out_keys.append(gpa, kd);
        try out_vals.append(gpa, vd);
        last_key.clearRetainingCapacity();
        try last_key.appendSlice(gpa, kd);
    }
    return .{ .keys = out_keys, .values = out_vals };
}

// ---------------------------------------------------------------------------
// 构建器
// ---------------------------------------------------------------------------

/// 从按 internal-key 顺序添加的条目构建完整表文件。
pub const TableBuilder = struct {
    allocator: std.mem.Allocator,
    block_size: usize,
    compression: compression_mod.Compression = .none,
    /// block 压缩的 zstd level（编码时钳制到 [1, 22]）。
    zstd_level: i32 = 3,
    file: std.ArrayList(u8),
    block_buf: std.ArrayList(u8),
    restarts: std.ArrayList(u32),
    block_entries: usize,
    last_key: std.ArrayList(u8),
    block_first_key: ?[]u8,
    block_last_key: ?[]u8,
    index_keys: std.ArrayList([]u8),
    index_vals: std.ArrayList([]u8), // encoded handles
    filter_bits: []u8,
    num_entries: usize,
    smallest: ?[]u8,
    largest: ?[]u8,
    last_added: ?[]u8,
    finished: bool,

    /// 使用未压缩 block 的 Builder。
    pub fn init(allocator: std.mem.Allocator, block_size: usize) !TableBuilder {
        return initWithCompression(allocator, block_size, .none);
    }

    /// 用 `comp` 压缩每个 block 的 Builder（zstd level 3）。
    pub fn initWithCompression(allocator: std.mem.Allocator, block_size: usize, comp: compression_mod.Compression) !TableBuilder {
        return initWithCompressionLevel(allocator, block_size, comp, 3);
    }

    /// 显式 zstd level 的 Builder（其它 codec 忽略）。
    pub fn initWithCompressionLevel(allocator: std.mem.Allocator, block_size: usize, comp: compression_mod.Compression, zstd_level: i32) !TableBuilder {
        const fb = try allocator.alloc(u8, filter_bytes);
        @memset(fb, 0);
        return .{
            .allocator = allocator,
            .block_size = if (block_size == 0) default_block_size else block_size,
            .compression = comp,
            .zstd_level = zstd_level,
            .file = .empty,
            .block_buf = .empty,
            .restarts = .empty,
            .block_entries = 0,
            .last_key = .empty,
            .block_first_key = null,
            .block_last_key = null,
            .index_keys = .empty,
            .index_vals = .empty,
            .filter_bits = fb,
            .num_entries = 0,
            .smallest = null,
            .largest = null,
            .last_added = null,
            .finished = false,
        };
    }

    /// 释放未完成的构建状态（`finish` 后勿调用）。
    pub fn deinit(self: *TableBuilder) void {
        const gpa = self.allocator;
        self.file.deinit(gpa);
        self.block_buf.deinit(gpa);
        self.restarts.deinit(gpa);
        self.last_key.deinit(gpa);
        if (self.block_first_key) |k| gpa.free(k);
        if (self.block_last_key) |k| gpa.free(k);
        for (self.index_keys.items) |k| gpa.free(k);
        self.index_keys.deinit(gpa);
        for (self.index_vals.items) |v| gpa.free(v);
        self.index_vals.deinit(gpa);
        gpa.free(self.filter_bits);
        if (self.smallest) |k| gpa.free(k);
        if (self.largest) |k| gpa.free(k);
        if (self.last_added) |k| gpa.free(k);
        self.* = undefined;
    }

    fn filterAdd(self: *TableBuilder, user_key: []const u8) void {
        const nbits: u32 = filter_bytes * 8;
        var h: u32 = @truncate(std.hash.Wyhash.hash(0, user_key) & 0xffffffff);
        // 折叠
        const h64 = std.hash.Wyhash.hash(0, user_key);
        h = @truncate(h64 ^ (h64 >> 32));
        const delta = (h >> 17) | (h << 15);
        for (0..filter_probes) |_| {
            const bitpos = h % nbits;
            self.filter_bits[bitpos >> 3] |= @as(u8, 1) << @truncate(bitpos & 7);
            h +%= delta;
        }
    }

    fn encodeEntry(self: *TableBuilder, enc_key: []const u8, value: []const u8) !void {
        var shared: usize = 0;
        if (self.block_entries % restart_interval == 0) {
            try self.restarts.append(self.allocator, @intCast(self.block_buf.items.len));
            shared = 0;
        } else {
            shared = sharedPrefix(self.last_key.items, enc_key);
        }
        const non_shared = enc_key.len - shared;
        try util.encodeUvarint(&self.block_buf, self.allocator, shared);
        try util.encodeUvarint(&self.block_buf, self.allocator, non_shared);
        try util.encodeUvarint(&self.block_buf, self.allocator, value.len);
        try self.block_buf.appendSlice(self.allocator, enc_key[shared..]);
        try self.block_buf.appendSlice(self.allocator, value);
        self.last_key.clearRetainingCapacity();
        try self.last_key.appendSlice(self.allocator, enc_key);
        self.block_entries += 1;
    }

    /// 追加一条条目；key 必须按 internal-key 顺序到达。
    pub fn add(self: *TableBuilder, enc_key: []const u8, value: []const u8) !void {
        std.debug.assert(!self.finished);
        if (self.last_added) |prev| {
            std.debug.assert(keys.InternalKey.compareEncoded(prev, enc_key) != .gt);
        }
        // 跟踪 smallest/largest
        if (self.smallest == null) {
            self.smallest = try self.allocator.dupe(u8, enc_key);
        }
        if (self.largest) |l| self.allocator.free(l);
        self.largest = try self.allocator.dupe(u8, enc_key);
        if (self.last_added) |l| self.allocator.free(l);
        self.last_added = try self.allocator.dupe(u8, enc_key);

        if (self.block_first_key == null) {
            self.block_first_key = try self.allocator.dupe(u8, enc_key);
        } else {
            if (self.block_last_key) |l| self.allocator.free(l);
            self.block_last_key = null;
        }
        if (self.block_last_key) |l| self.allocator.free(l);
        self.block_last_key = try self.allocator.dupe(u8, enc_key);

        try self.encodeEntry(enc_key, value);
        // filter 用的 user key
        const d = try keys.InternalKey.decodeBorrowed(enc_key);
        self.filterAdd(d.user_key);
        self.num_entries += 1;

        if (self.block_buf.items.len >= self.block_size) {
            try self.flushBlock();
        }
    }

    fn flushBlock(self: *TableBuilder) !void {
        if (self.block_entries == 0) return;
        // 追加 restarts
        for (self.restarts.items) |r| {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, r, .little);
            try self.block_buf.appendSlice(self.allocator, &b);
        }
        var nb: [4]u8 = undefined;
        std.mem.writeInt(u32, &nb, @intCast(self.restarts.items.len), .little);
        try self.block_buf.appendSlice(self.allocator, &nb);
        const h = try writeBlockWithTrailerCompressed(&self.file, self.allocator, self.block_buf.items, self.compression, self.zstd_level);
        // index entry: last key of block -> handle
        const lk = self.block_last_key.?;
        var hb: std.ArrayList(u8) = .empty;
        defer hb.deinit(self.allocator);
        try h.encode(&hb, self.allocator);
        try self.index_keys.append(self.allocator, try self.allocator.dupe(u8, lk));
        try self.index_vals.append(self.allocator, try hb.toOwnedSlice(self.allocator));
        // 重置 block
        self.block_buf.clearRetainingCapacity();
        self.restarts.clearRetainingCapacity();
        self.block_entries = 0;
        self.last_key.clearRetainingCapacity();
        if (self.block_first_key) |k| self.allocator.free(k);
        self.block_first_key = null;
        if (self.block_last_key) |k| self.allocator.free(k);
        self.block_last_key = null;
    }

    /// 封印 filter/index/footer 并返回 owned 文件镜像。
    pub fn finish(self: *TableBuilder) ![]u8 {
        std.debug.assert(!self.finished);
        try self.flushBlock();
        const gpa = self.allocator;
        // filter block: bits_len u32 + bits + probes u8  (raw, then trailer)
        var fbuf: std.ArrayList(u8) = .empty;
        defer fbuf.deinit(gpa);
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, filter_bytes, .little);
        try fbuf.appendSlice(gpa, &lb);
        try fbuf.appendSlice(gpa, self.filter_bits);
        try fbuf.append(gpa, filter_probes);
        const fhandle = try writeBlockWithTrailerCompressed(&self.file, gpa, fbuf.items, self.compression, self.zstd_level);
        // 索引块
        var ibuf: std.ArrayList(u8) = .empty;
        defer ibuf.deinit(gpa);
        var irestarts: std.ArrayList(u32) = .empty;
        defer irestarts.deinit(gpa);
        // 用前缀压缩编码 index 条目：
        {
            var count: usize = 0;
            var last: std.ArrayList(u8) = .empty;
            defer last.deinit(gpa);
            for (self.index_keys.items, self.index_vals.items) |ik, iv| {
                var shared: usize = 0;
                if (count % restart_interval == 0) {
                    try irestarts.append(gpa, @intCast(ibuf.items.len));
                    shared = 0;
                } else {
                    shared = sharedPrefix(last.items, ik);
                }
                try util.encodeUvarint(&ibuf, gpa, shared);
                try util.encodeUvarint(&ibuf, gpa, ik.len - shared);
                try util.encodeUvarint(&ibuf, gpa, iv.len);
                try ibuf.appendSlice(gpa, ik[shared..]);
                try ibuf.appendSlice(gpa, iv);
                last.clearRetainingCapacity();
                try last.appendSlice(gpa, ik);
                count += 1;
            }
        }
        for (irestarts.items) |r| {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, r, .little);
            try ibuf.appendSlice(gpa, &b);
        }
        var nib: [4]u8 = undefined;
        std.mem.writeInt(u32, &nib, @intCast(irestarts.items.len), .little);
        try ibuf.appendSlice(gpa, &nib);
        const ihandle = try writeBlockWithTrailerCompressed(&self.file, gpa, ibuf.items, self.compression, self.zstd_level);
        // 页脚
        var footer: [footer_len]u8 = undefined;
        std.mem.writeInt(u64, footer[0..8], ihandle.offset, .little);
        std.mem.writeInt(u64, footer[8..16], ihandle.size, .little);
        std.mem.writeInt(u64, footer[16..24], fhandle.offset, .little);
        std.mem.writeInt(u64, footer[24..32], fhandle.size, .little);
        std.mem.writeInt(u64, footer[32..40], magic, .little);
        try self.file.appendSlice(gpa, &footer);
        self.finished = true;
        return self.file.toOwnedSlice(gpa);
    }
};

// ---------------------------------------------------------------------------
// 读取器（eager decode）
// ---------------------------------------------------------------------------

/// 带 owned 缓冲区的已解码表条目。
pub const Entry = struct {
    enc_key: []u8,
    value: []u8,
};

/// Eager 表 reader：在 `open` 时解析整个文件。
/// True iff [off, off+size+trailer) lies inside a buffer of `total` bytes.
/// 溢出安全：构造的 offset/size fail closed，绝不回绕或 panic。
fn rangeIn(total: usize, off: usize, size: usize, trailer: usize) bool {
    if (off > total) return false;
    const rem = total - off;
    if (size > rem) return false;
    return trailer <= rem - size;
}

/// 一个已解码的 index 条目：block 分隔符（block 的 owned 最后 internal key）
/// 加上 data-block 位置。
pub const IndexEntry = struct {
    last_key: []u8,
    handle: BlockHandle,

    /// 释放 index 条目的 owned `last_key`。
    pub fn deinit(self: *IndexEntry, gpa: std.mem.Allocator) void {
        gpa.free(self.last_key);
        self.* = undefined;
    }
};

/// 为点查持有的已解码 data block（owned 拷贝）。
const ScratchSlot = struct {
    block_idx: usize,
    blk: DecodedBlock,

    /// 释放 scratch slot 持有的已解码 block。
    pub fn deinit(self: *ScratchSlot, gpa: std.mem.Allocator) void {
        self.blk.deinit(gpa);
        self.* = undefined;
    }
};

pub const TableReader = struct {
    allocator: std.mem.Allocator,
    data: []u8, // owned file bytes
    /// 完整条目列表，首次完整访问时解码一次（`ensureEntries`）。
    /// 从 `entries` 改名，使每个直接使用者编译失败并有意地
    /// 经由 gate——静默读空列表会破坏查询，而不仅是变慢。
    all_entries: std.ArrayList(Entry),
    entries_loaded: bool,
    filter_bits: []u8,
    filter_probes_n: u8,
    num_entries: usize, // ensureEntries 后有效（之前为 0）
    // ensureEntries() 期间累积的 O(1) stats rollup；bounds 借用
    // all_entries。
    cached_data_bytes: usize = 0,
    cached_smallest: ?[]const u8 = null,
    cached_largest: ?[]const u8 = null,
    /// Decoded index (separators + handles), parsed at open: tiny next to
    /// data，且 point seek 与无 stats 过滤都需要。
    index: std.ArrayList(IndexEntry),
    /// 为点查服务的两槽 decoded data block 环（仅前向的版本 walk
    /// 最多触碰两个连续 block）。
    scratch: [2]?ScratchSlot,
    scratch_cursor: usize,

    /// 接管 `file_data` 的所有权；仅解析 footer/filter/index。
    /// Data block 按需解码：点查（`getChain`）最多解码两个 block 进
    /// scratch 环，全扫描经 `ensureEntries`。仅永远过不了 bloom filter
    /// 的表只需 ~index 字节，而非完整解码。
    /// 所有权划分（既定契约，见 `DB` 调用方）：成功时 reader 拥有
    /// 一切（`deinit` 释放）；失败时调用方仍拥有 `file_data`（必须释放），
    /// 而所有部分解码状态在此释放。
    pub fn open(allocator: std.mem.Allocator, file_data: []u8) !TableReader {
        // file_data owned；reader 接管所有权（deinit 释放）。
        var self = TableReader{
            .allocator = allocator,
            .data = file_data,
            .all_entries = .empty,
            .entries_loaded = false,
            .filter_bits = &.{},
            .filter_probes_n = filter_probes,
            .num_entries = 0,
            .index = .empty,
            .scratch = .{ null, null },
            .scratch_cursor = 0,
        };
        errdefer {
            for (self.all_entries.items) |*e| {
                allocator.free(e.enc_key);
                allocator.free(e.value);
            }
            self.all_entries.deinit(allocator);
            if (self.filter_bits.len > 0) allocator.free(self.filter_bits);
            for (self.index.items) |*ix| ix.deinit(allocator);
            self.index.deinit(allocator);
            self.freeScratch();
        }
        try self.parseHeader();
        return self;
    }

    /// 释放解码 entries、index、scratch、filter 与文件镜像。
    pub fn deinit(self: *TableReader) void {
        for (self.all_entries.items) |*e| {
            self.allocator.free(e.enc_key);
            self.allocator.free(e.value);
        }
        self.all_entries.deinit(self.allocator);
        for (self.index.items) |*ix| ix.deinit(self.allocator);
        self.index.deinit(self.allocator);
        self.freeScratch();
        if (self.filter_bits.len > 0) self.allocator.free(self.filter_bits);
        self.allocator.free(self.data);
        self.* = undefined;
    }

    fn freeScratch(self: *TableReader) void {
        for (&self.scratch) |*slot| {
            if (slot.*) |*s| s.deinit(self.allocator);
            slot.* = null;
        }
    }

    /// Parse footer + filter + index at open (small, always needed).
    /// Data block 保持磁盘字节，直到 `ensureEntries`（全扫描）或
    /// `getBlockData`（点查）解码它们。
    fn parseHeader(self: *TableReader) !void {
        const gpa = self.allocator;
        if (self.data.len < footer_len) return error.Corruption;
        const foff = self.data.len - footer_len;
        const ioff: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff..][0..8], .little)) orelse return error.Corruption;
        const ilen: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 8 ..][0..8], .little)) orelse return error.Corruption;
        const foff2: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 16 ..][0..8], .little)) orelse return error.Corruption;
        const flen: usize = std.math.cast(usize, std.mem.readInt(u64, self.data[foff + 24 ..][0..8], .little)) orelse return error.Corruption;
        const mg = std.mem.readInt(u64, self.data[foff + 32 ..][0..8], .little);
        if (mg != magic) return error.Corruption;
        // filter block（带 5B trailer）
        if (!rangeIn(self.data.len, foff2, flen, 5)) return error.Corruption;
        const fraw = self.data[foff2 .. foff2 + flen + 5];
        const fdata = try verifyBlock(gpa, fraw);
        defer gpa.free(fdata);
        if (fdata.len < 5) return error.Corruption;
        const blen: usize = std.math.cast(usize, std.mem.readInt(u32, fdata[0..4], .little)) orelse return error.Corruption;
        if (!rangeIn(fdata.len, 4, blen, 1)) return error.Corruption;
        self.filter_bits = try gpa.dupe(u8, fdata[4 .. 4 + blen]);
        self.filter_probes_n = fdata[4 + blen];
        // index block: separators (block last-keys) + handles
        if (!rangeIn(self.data.len, ioff, ilen, 5)) return error.Corruption;
        const iraw = self.data[ioff .. ioff + ilen + 5];
        const idata = try verifyBlock(gpa, iraw);
        defer gpa.free(idata);
        var idx = try decodeBlock(gpa, idata);
        defer idx.deinit(gpa);
        for (idx.keys.items, idx.values.items) |ik, iv| {
            const dh = try BlockHandle.decode(iv);
            const sep = try gpa.dupe(u8, ik);
            errdefer gpa.free(sep);
            try self.index.append(gpa, .{ .last_key = sep, .handle = dh.h });
        }
    }

    /// 按索引位置解码一个 data block（range 检查、CRC 校验）。
    fn decodeDataBlock(self: *TableReader, block_idx: usize) !DecodedBlock {
        const gpa = self.allocator;
        if (block_idx >= self.index.items.len) return error.Corruption;
        const h = self.index.items[block_idx].handle;
        const hoff: usize = std.math.cast(usize, h.offset) orelse return error.Corruption;
        const hlen: usize = std.math.cast(usize, h.size) orelse return error.Corruption;
        if (!rangeIn(self.data.len, hoff, hlen, 5)) return error.Corruption;
        const braw = self.data[hoff .. hoff + hlen + 5];
        const bdata = try verifyBlock(gpa, braw);
        defer gpa.free(bdata);
        return decodeBlock(gpa, bdata);
    }

    /// 全解码，一次，用于扫描/校验/stats。后续调用免费。
    /// 部分失败保留先前状态（entries 仅在成功时增长……见下方长度守卫）。
    pub fn ensureEntries(self: *TableReader) !void {
        if (self.entries_loaded) return;
        const gpa = self.allocator;
        const start = self.all_entries.items.len;
        errdefer {
            // 回滚部分追加，使重试绝不重复。
            while (self.all_entries.items.len > start) {
                const e = self.all_entries.pop() orelse break;
                gpa.free(e.enc_key);
                gpa.free(e.value);
            }
        }
        var bi: usize = 0;
        while (bi < self.index.items.len) : (bi += 1) {
            var blk = try self.decodeDataBlock(bi);
            defer blk.deinit(gpa);
            for (blk.keys.items, blk.values.items) |bk, bv| {
                const kd = try gpa.dupe(u8, bk);
                errdefer gpa.free(kd);
                const vd = try gpa.dupe(u8, bv);
                errdefer gpa.free(vd);
                self.cached_data_bytes += kd.len + vd.len;
                try self.all_entries.append(gpa, .{ .enc_key = kd, .value = vd });
            }
        }
        self.num_entries = self.all_entries.items.len;
        if (self.all_entries.items.len > 0) {
            // 条目按 internal-key 顺序到达：first/last 界定跨度。
            const first = keys.InternalKey.decodeBorrowed(self.all_entries.items[0].enc_key) catch return error.Corruption;
            const last = keys.InternalKey.decodeBorrowed(self.all_entries.items[self.all_entries.items.len - 1].enc_key) catch return error.Corruption;
            self.cached_smallest = first.user_key;
            self.cached_largest = last.user_key;
        }
        self.entries_loaded = true;
    }

    /// 为点查取已解码 data block（两槽环：下方版本 walk 最多触碰
    /// 两个连续 block，因此当前 block 在 walk 中间绝不被淘汰）。
    /// 借用保持有效直到环轮转——调用方同步消费（与 `sstGetChain`
    /// 为 eager entries 记录的契约相同）。
    fn getBlockData(self: *TableReader, block_idx: usize) !*DecodedBlock {
        for (&self.scratch) |*slot| {
            if (slot.*) |*s| {
                if (s.block_idx == block_idx) return &s.blk;
            }
        }
        // 先淘汰（在可能失败的解码前把 slot 置 null，因此失败路径
        // 绝不看到悬空 slot 且绝不 double-free）。
        const victim = &self.scratch[self.scratch_cursor];
        if (victim.*) |*s| {
            s.deinit(self.allocator);
            victim.* = null;
        }
        const blk = try self.decodeDataBlock(block_idx);
        victim.* = .{ .block_idx = block_idx, .blk = blk };
        self.scratch_cursor = (self.scratch_cursor + 1) % self.scratch.len;
        return &victim.*.?.blk;
    }

    /// last user-key >= `user_key` 的第一个 block（若有）。分隔符来自
    /// CRC 校验过的 index，因此解码失败是损坏，而非缺失
    /// （缺失会静默漏数据）。
    fn findStartBlock(self: *const TableReader, user_key: []const u8) !?usize {
        var lo: usize = 0;
        var hi: usize = self.index.items.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            const d = try keys.InternalKey.decodeBorrowed(self.index.items[mid].last_key);
            if (keys.compareUser(d.user_key, user_key) == .lt) {
                lo = mid + 1;
            } else hi = mid;
        }
        if (lo >= self.index.items.len) return null;
        return lo;
    }

    /// Bloom 预检查（无 false negative；空 filter 允许全部）。
    pub fn mayContain(self: *const TableReader, user_key: []const u8) bool {
        if (self.filter_bits.len == 0) return true;
        const nbits: u32 = @intCast(self.filter_bits.len * 8);
        var h: u32 = @truncate(std.hash.Wyhash.hash(0, user_key) ^ (std.hash.Wyhash.hash(0, user_key) >> 32));
        const h64 = std.hash.Wyhash.hash(0, user_key);
        h = @truncate(h64 ^ (h64 >> 32));
        const delta = (h >> 17) | (h << 15);
        for (0..self.filter_probes_n) |_| {
            const bitpos = h % nbits;
            if ((self.filter_bits[bitpos >> 3] >> @truncate(bitpos & 7) & 1) == 0) return false;
            h +%= delta;
        }
        return true;
    }

    /// 表内 `user_key` 的可见版本链（借用 scratch 环：同步消费，
    /// 与旧 eager entries 相同契约）。在 `snapshot` 下无可见版本时
    /// 返回 null。仅 merge 的链未终止：跨 level 读必须继续下降。
    /// 最多解码 key 版本跨越的 block（通常一个）；绝不触碰整表。
    pub fn getChain(self: *TableReader, user_key: []const u8, snapshot: keys.SequenceNum, gpa: std.mem.Allocator) !?keys.Chain {
        if (!self.mayContain(user_key)) return null;
        var bi = try self.findStartBlock(user_key) orelse return null;
        var chain = keys.Chain{};
        errdefer chain.deinit(gpa);
        var cur_seq = snapshot;
        while (bi < self.index.items.len) : (bi += 1) {
            const blk = try self.getBlockData(bi);
            // 此 block 内 user >= key 的第一项。
            var lo: usize = 0;
            var hi: usize = blk.keys.items.len;
            while (lo < hi) {
                const mid = (lo + hi) / 2;
                const d = try keys.InternalKey.decodeBorrowed(blk.keys.items[mid]);
                if (keys.compareUser(d.user_key, user_key) == .lt) {
                    lo = mid + 1;
                } else hi = mid;
            }
            var idx = lo;
            var spill = false;
            while (idx < blk.keys.items.len) : (idx += 1) {
                const d = try keys.InternalKey.decodeBorrowed(blk.keys.items[idx]);
                if (!std.mem.eql(u8, d.user_key, user_key)) break;
                if (idx == blk.keys.items.len - 1) spill = true;
                if (d.seq > cur_seq) continue;
                switch (d.kind) {
                    // 任何终止符结束 walk：更深 block（以及此 block
                    // 的其余部分）只含被遮蔽的版本。
                    .set => {
                        chain.base = blk.values.items[idx];
                        chain.terminated = true;
                        return chain;
                    },
                    .merge => {
                        try chain.merges.append(gpa, blk.values.items[idx]);
                        if (d.seq == 0) {
                            chain.terminated = true;
                            return chain;
                        }
                        cur_seq = d.seq - 1;
                    },
                    .del, .singledel, .deletesized => {
                        chain.deleted = true;
                        chain.terminated = true;
                        return chain;
                    },
                    .rangedel, _ => {
                        if (d.seq == 0) {
                            chain.terminated = true;
                            return chain;
                        }
                        cur_seq = d.seq - 1;
                    },
                }
            }
            // 版本仅当此 block 以
            // mid-key 结尾时才继续到下一块（版本在切分间连续）。
            if (!spill) break;
        }
        if (!chain.terminated and chain.merges.items.len == 0) {
            chain.deinit(gpa);
            return null;
        }
        return chain;
    }

    /// Point lookup with snapshot visibility + merge assembly.
    /// 返回 owned 拷贝或 null。使用默认 merger 的便捷助手；
    /// 生产级跨 level 读通过 `getChain` 加配置 operator 进行。
    pub fn get(self: *TableReader, user_key: []const u8, snapshot: keys.SequenceNum, gpa: std.mem.Allocator) !?[]u8 {
        var chain = try self.getChain(user_key, snapshot, gpa) orelse return null;
        defer chain.deinit(gpa);
        if (chain.deleted) return null;
        return try merger_mod.assembleDefault(gpa, chain.base, chain.merges.items);
    }

    /// 链感知的 tombstone 遮蔽：从最新可见版本开始遍历 merge operands，
    /// 直到 SET（false）或 DEL/SINGLEDEL（true）。`getChain` 的 block-walk
    /// 双生；解码错误传播。
    pub fn isShadowed(self: *TableReader, user_key: []const u8, snapshot: keys.SequenceNum) !bool {
        if (!self.mayContain(user_key)) return false;
        var bi = try self.findStartBlock(user_key) orelse return false;
        while (bi < self.index.items.len) : (bi += 1) {
            const blk = try self.getBlockData(bi);
            var lo: usize = 0;
            var hi: usize = blk.keys.items.len;
            while (lo < hi) {
                const mid = (lo + hi) / 2;
                const d = try keys.InternalKey.decodeBorrowed(blk.keys.items[mid]);
                if (keys.compareUser(d.user_key, user_key) == .lt) {
                    lo = mid + 1;
                } else hi = mid;
            }
            var idx = lo;
            var spill = false;
            while (idx < blk.keys.items.len) : (idx += 1) {
                const d = try keys.InternalKey.decodeBorrowed(blk.keys.items[idx]);
                if (!std.mem.eql(u8, d.user_key, user_key)) break;
                if (idx == blk.keys.items.len - 1) spill = true;
                if (d.seq > snapshot) continue;
                switch (d.kind) {
                    .set => return false,
                    .merge => continue,
                    .del, .singledel, .deletesized => return true,
                    .rangedel, _ => continue,
                }
            }
            if (!spill) break;
        }
        return false;
    }

    /// 已解码条目上的 raw internal-order 游标。
    pub const Iterator = struct {
        reader: *const TableReader,
        pos: usize,
        valid_flag: bool,

        /// 重置游标到第一项（internal 顺序）。
        pub fn seekToFirst(self: *Iterator) void {
            self.pos = 0;
            self.valid_flag = self.reader.all_entries.items.len > 0;
        }

        /// 重置游标到最后一项。
        pub fn seekToLast(self: *Iterator) void {
            if (self.reader.all_entries.items.len == 0) {
                self.valid_flag = false;
                return;
            }
            self.pos = self.reader.all_entries.items.len - 1;
            self.valid_flag = true;
        }

        /// 将游标定位到第一项 >= `enc_key`（lower bound）。
        pub fn seekGE(self: *Iterator, enc_key: []const u8) void {
            var lo: usize = 0;
            var hi: usize = self.reader.all_entries.items.len;
            while (lo < hi) {
                const mid = (lo + hi) / 2;
                if (keys.InternalKey.compareEncoded(self.reader.all_entries.items[mid].enc_key, enc_key) == .lt) {
                    lo = mid + 1;
                } else hi = mid;
            }
            self.pos = lo;
            self.valid_flag = lo < self.reader.all_entries.items.len;
        }

        /// 游标指向有效条目时为 true。
        pub fn valid(self: *const Iterator) bool {
            return self.valid_flag;
        }

        /// 前进一步。
        pub fn next(self: *Iterator) void {
            if (!self.valid_flag) return;
            self.pos += 1;
            if (self.pos >= self.reader.all_entries.items.len) self.valid_flag = false;
        }

        /// 后退一步。
        pub fn prev(self: *Iterator) void {
            if (!self.valid_flag) return;
            if (self.pos == 0) {
                self.valid_flag = false;
                return;
            }
            self.pos -= 1;
        }

        /// 游标处借用的编码键（仅 reader 存活时有效）。
        pub fn key(self: *const Iterator) []const u8 {
            return self.reader.all_entries.items[self.pos].enc_key;
        }

        /// 游标处借用的值。
        pub fn value(self: *const Iterator) []const u8 {
            return self.reader.all_entries.items[self.pos].value;
        }
    };

    /// 覆盖所有条目的 raw internal-order 游标。先确保完整解码
    /// （可能失败：未确保的 reader 会迭代无物并静默丢结果——该
    /// 失败模式为已删除分支）。
    pub fn iterator(self: *TableReader) !Iterator {
        try self.ensureEntries();
        return .{ .reader = self, .pos = 0, .valid_flag = self.all_entries.items.len > 0 };
    }

    /// 已解码条目上的借用 rollup（见 `stats`）。
    pub const Stats = struct {
        num_entries: usize,
        data_bytes: usize,
        file_bytes: usize,
        smallest_user: ?[]const u8 = null,
        largest_user: ?[]const u8 = null,
    };

    /// 聚合表 stats（借用 smallest/largest；不要 free）。
    /// 先确保完整解码（之后缓存）；点查绝不为不读的 stats 付费。
    pub fn stats(self: *TableReader) !Stats {
        try self.ensureEntries();
        return .{
            .num_entries = self.num_entries,
            .data_bytes = self.cached_data_bytes,
            .file_bytes = self.data.len,
            .smallest_user = self.cached_smallest,
            .largest_user = self.cached_largest,
        };
    }

    /// 前缀感知的 filter 检查：先精确 bloom，再前缀回退。
    /// 若 `prefix_extractor` 为 null，则行为同 mayContain。
    pub fn mayContainPrefix(self: *TableReader, user_key: []const u8, prefix_extractor: ?*const fn ([]const u8) []const u8) !bool {
        if (self.mayContain(user_key)) return true;
        // 前缀 bloom 类比：若任一存储键共享前缀，则允许。
        const pfx = if (prefix_extractor) |f| f(user_key) else return false;
        try self.ensureEntries();
        for (self.all_entries.items) |*e| {
            const d = keys.InternalKey.decodeBorrowed(e.enc_key) catch continue;
            const ep = if (prefix_extractor) |f| f(d.user_key) else d.user_key;
            if (std.mem.eql(u8, ep, pfx)) return true;
        }
        return false;
    }
};

test "sstable build/read roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 256);
    defer b.deinit();
    // 必须按 internal 顺序添加：user 升序，seq 降序
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "a", .seq = 3, .v = "va3" },
        .{ .k = "b", .seq = 2, .v = "vb2" },
        .{ .k = "c", .seq = 1, .v = "vc1" },
        .{ .k = "d", .seq = 5, .v = "vd5" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    // reader 接管所有权；open 仅解析 header/index（惰性 data）
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    try std.testing.expectEqual(@as(usize, 0), r.num_entries);
    try r.ensureEntries();
    try std.testing.expectEqual(@as(usize, 4), r.num_entries);
    try std.testing.expect(r.mayContain("a"));
    try std.testing.expect(!r.mayContain("zzz-missing-qqq-12345"));
    const v = try r.get("b", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("vb2", v.?);
    // snapshot 可见性
    try std.testing.expect((try r.get("d", 4, gpa)) == null);
    if (try r.get("d", 4, gpa)) |x| gpa.free(x);
    // 缓存 stats 与解码内容匹配
    const st = (try r.stats());
    try std.testing.expectEqual(@as(usize, 4), st.num_entries);
    try std.testing.expectEqualStrings("a", st.smallest_user.?);
    try std.testing.expectEqualStrings("d", st.largest_user.?);
    try std.testing.expect(st.data_bytes > 0);
    try std.testing.expectEqual(r.data.len, st.file_bytes);
}

test "sstable corrupt restart count is Corruption not panic" {
    const gpa = std.testing.allocator;
    var bad: [16]u8 = undefined;
    @memset(&bad, 0);
    // Claim 0xFFFFFFFF restarts in a 16-byte block (u32 multiply overflow).
    std.mem.writeInt(u32, bad[12..16], 0xFFFFFFFF, .little);
    var blk = decodeBlock(gpa, &bad);
    if (blk) |*b| {
        b.deinit(gpa);
        return error.TestUnexpectedResult;
    } else |err| {
        try std.testing.expectEqual(error.Corruption, err);
    }
}

test "sstable tombstone" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 256);
    defer b.deinit();
    {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, "k");
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, 10, .del);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, "");
    }
    const fb = try b.finish();
    var r = try TableReader.open(gpa, fb);
    defer r.deinit();
    try std.testing.expect((try r.get("k", 99, gpa)) == null);
    if (try r.get("k", 99, gpa)) |x| gpa.free(x);
    try std.testing.expect(try r.isShadowed("k", 99));
}

test "sstable iterator seek" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.init(gpa, 64);
    defer b.deinit();
    const ks = [_][]const u8{ "a", "b", "c", "d", "e" };
    for (ks, 0..) |k, i| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, @intCast(i + 1), .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, k);
    }
    const fb = try b.finish();
    var r = try TableReader.open(gpa, fb);
    defer r.deinit();
    var it = try r.iterator();
    it.seekToFirst();
    var n: usize = 0;
    while (it.valid()) : (it.next()) {
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 5), n);
}

test "sstable lz4 roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.initWithCompression(gpa, 256, .lz4);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "k1", .seq = 2, .v = "repetitive-value-0123456789-repetitive" },
        .{ .k = "k2", .seq = 1, .v = "another-repetitive-value-abcdef-another" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    const v = try r.get("k1", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("repetitive-value-0123456789-repetitive", v.?);
}

test "sstable zstd roundtrip when available" {
    const gpa = std.testing.allocator;
    if (!compression_mod.Compression.zstd.isSupported()) return error.SkipZigTest;
    var b = try TableBuilder.initWithCompression(gpa, 256, .zstd);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "k1", .seq = 2, .v = "repetitive-value-0123456789-repetitive" },
        .{ .k = "k2", .seq = 1, .v = "another-repetitive-value-abcdef-another" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    const v = try r.get("k1", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("repetitive-value-0123456789-repetitive", v.?);
}

test "sstable snappy roundtrip" {
    const gpa = std.testing.allocator;
    var b = try TableBuilder.initWithCompression(gpa, 256, .snappy);
    defer b.deinit();
    const entries = [_]struct { k: []const u8, seq: u64, v: []const u8 }{
        .{ .k = "alpha", .seq = 3, .v = "value-alpha-repetitive-value-alpha" },
        .{ .k = "beta", .seq = 2, .v = "value-beta-repetitive-value-beta" },
        .{ .k = "gamma", .seq = 1, .v = "value-gamma-repetitive-value-gamma" },
    };
    for (entries) |e| {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, e.k);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, e.seq, .set);
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, e.v);
    }
    const file_bytes = try b.finish();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    try std.testing.expectEqual(@as(usize, 0), r.num_entries);
    try r.ensureEntries();
    try std.testing.expectEqual(@as(usize, 3), r.num_entries);
    const v = try r.get("beta", keys.kMaxSequenceNum, gpa);
    defer if (v) |x| gpa.free(x);
    try std.testing.expectEqualStrings("value-beta-repetitive-value-beta", v.?);
}

/// 全解码条目上的参考线性 walk（旧 eager 算法，保留作下方
/// lazy 路径对等测试的 oracle）。
fn refChain(gpa: std.mem.Allocator, entries: []Entry, user_key: []const u8, snapshot: keys.SequenceNum) !?keys.Chain {
    var chain = keys.Chain{};
    errdefer chain.deinit(gpa);
    var cur_seq = snapshot;
    for (entries) |*e| {
        const d = try keys.InternalKey.decodeBorrowed(e.enc_key);
        const c = keys.compareUser(d.user_key, user_key);
        if (c == .lt) continue;
        if (c == .gt) break;
        if (d.seq > cur_seq) continue;
        switch (d.kind) {
            .set => {
                chain.base = e.value;
                chain.terminated = true;
                break;
            },
            .merge => {
                try chain.merges.append(gpa, e.value);
                if (d.seq == 0) break;
                cur_seq = d.seq - 1;
            },
            .del, .singledel, .deletesized => {
                chain.deleted = true;
                chain.terminated = true;
                break;
            },
            .rangedel, _ => {
                if (d.seq == 0) break;
                cur_seq = d.seq - 1;
            },
        }
    }
    if (!chain.terminated and chain.merges.items.len == 0) {
        chain.deinit(gpa);
        return null;
    }
    return chain;
}

fn chainsEqual(a: ?keys.Chain, b: ?keys.Chain) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    if (a.?.terminated != b.?.terminated) return false;
    if (a.?.deleted != b.?.deleted) return false;
    if (a.?.base == null and b.?.base != null) return false;
    if (a.?.base != null and b.?.base == null) return false;
    if (a.?.base != null and !std.mem.eql(u8, a.?.base.?, b.?.base.?)) return false;
    if (a.?.merges.items.len != b.?.merges.items.len) return false;
    for (a.?.merges.items, b.?.merges.items) |x, y| {
        if (!std.mem.eql(u8, x, y)) return false;
    }
    return true;
}

test "sstable lazy point path matches eager walk" {
    const gpa = std.testing.allocator;
    // Tiny blocks force many block splits + boundary spills.
    var b = try TableBuilder.initWithCompression(gpa, 128, .none);
    defer b.deinit();
    // key "hot"：40 个版本（set、merge、del）跨越多 block，
    // 按 newest-first 添加（internal 顺序：同一 user，seq 降序）。
    var seq: u64 = 40;
    var i: usize = 0;
    while (i < 40) : (i += 1) {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        try ek.appendSlice(gpa, "hot");
        var tr: [8]u8 = undefined;
        const kind: keys.Kind = switch (i % 5) {
            0 => .set,
            1, 2 => .merge,
            3 => .del,
            else => .set,
        };
        keys.encodeTrailer(&tr, seq, kind);
        seq -= 1;
        try ek.appendSlice(gpa, &tr);
        var vb: [16]u8 = undefined;
        const vv = try std.fmt.bufPrint(&vb, "v{d}", .{39 - i});
        try b.add(ek.items, vv);
    }
    seq = 41;
    // cold keys：每个少量版本。
    var c: usize = 0;
    while (c < 20) : (c += 1) {
        var ek: std.ArrayList(u8) = .empty;
        defer ek.deinit(gpa);
        var kb: [16]u8 = undefined;
        const kk = try std.fmt.bufPrint(&kb, "k{d:0>2}", .{c});
        try ek.appendSlice(gpa, kk);
        var tr: [8]u8 = undefined;
        keys.encodeTrailer(&tr, seq, .set);
        seq += 1;
        try ek.appendSlice(gpa, &tr);
        try b.add(ek.items, "cv");
    }
    const file_bytes = try b.finish();
    // 独立拷贝上的双 reader：一个强制 eager（oracle），
    // 一个 lazy（被测设备）。
    var re = try TableReader.open(gpa, try gpa.dupe(u8, file_bytes));
    defer re.deinit();
    try re.ensureEntries();
    var r = try TableReader.open(gpa, file_bytes);
    defer r.deinit();
    // 惰性：尽管已解析 index，尚未解码任何内容。
    try std.testing.expect(!r.entries_loaded);
    try std.testing.expect(r.index.items.len > 3); // 真的有多个 block
    try std.testing.expect(r.scratch[0] == null and r.scratch[1] == null);
    // Bloom 负向查找完全不解码（受实际 filter 答案保护：
    // false positive 可能合法解码）。
    if (!r.mayContain("zzz-no-such-key")) {
        try std.testing.expect(try r.getChain("zzz-no-such-key", keys.kMaxSequenceNum, gpa) == null);
        try std.testing.expect(r.scratch[0] == null and r.scratch[1] == null);
    }
    try std.testing.expect(!r.entries_loaded);
    // 跨 key x snapshot 的对等，包括边界溢出、merge
    // 跨 block 的 chain、tombstone 与仅未来版本。
    const snapshots = [_]keys.SequenceNum{ 0, 1, 7, 20, 39, 40, 41, 100, keys.kMaxSequenceNum };
    const probe = [_][]const u8{ "hot", "k00", "k07", "k19", "aaa", "zzz", "hot!", "k", "k2", "h", "ho", "hotx" };
    for (snapshots) |snap| {
        for (probe) |k| {
            var got = try r.getChain(k, snap, gpa);
            defer if (got) |*ch| ch.deinit(gpa);
            var want = try refChain(gpa, re.all_entries.items, k, snap);
            defer if (want) |*ch| ch.deinit(gpa);
            try std.testing.expect(chainsEqual(got, want));
            try std.testing.expectEqual(try re.isShadowed(k, snap), try r.isShadowed(k, snap));
        }
    }
    // 点查绝不填充完整列表。
    try std.testing.expect(!r.entries_loaded);
}
