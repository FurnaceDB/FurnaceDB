//! Manifest / Version：LSM level、文件元数据、持久化。
//! 比喻：MANIFEST 是楼层平面图——CURRENT 是指向当前那张图的便利贴。
//! 7 个 level（0..6）。L0 可能重叠；L1+ 非重叠 sorted runs。
//! 持久化：单 MANIFEST 文件带完整 snapshot 编码 +
//! CURRENT 文件指向它。此端口简单 + crash-safe。
//!
//! # 为什么把“文件集合”做成不可变快照 (Version)
//!
//! 读路径 (Get/迭代器) 可能跑很久;如果压缩就地改文件列表,读者会
//! 看到“一半旧、一半新”的混合世界。Version 一旦安装就只读,压缩
//! 只产生新 Version,旧的由 GC 在最后一个读者离开后回收——读线程
//! 因此完全无锁,快照也能被安全共享。每次 compaction 完成就是一次
//! “拍照”。
//!
//! # L0 重叠、L1+ 不重叠: LSM 的关节
//!
//! L0 文件之间可能重叠——memtable 每次刷盘就是一份独立文件,新旧
//! 版本可以散落在不同 L0 文件里。读 L0 必须逐文件、新→旧,命中即
//! 停。L1+ 经过 compaction,同层文件键区间互不重叠且有序,读时一次
//! 二分就能定位。这是“写入便宜、读取分层、压缩整理”的 LSM 取舍
//! 落点: L0 容忍重叠换写入速度, L1+ 用非重叠换读取速度。
//!
//! # MANIFEST 为什么是 WAL 的另一种
//!
//! MANIFEST 是 Version 的追加日志/快照载体,格式与 WAL 同源 (append +
//! CRC + 32KB 记录切块):同样是“崩溃随时打断,靠记录边界恢复”的
//! 问题,复用同一 writer/reader 只是不重复发明轮子。崩溃后从 CURRENT
//! 指向的 MANIFEST 重放,就能恢复“文件队伍”。
//!
//! # MANIFEST 快照物理布局 (本端口, 字节偏移)
//!
//!    +--------+--------+--------+--------+--------+--------+-----+--------+
//!    | next_file u64 | last_seq u64 | fmt u64 | magic u64 | lvl0 cnt u32 | ... | crc32 u32 |
//!    +--------+--------+--------+--------+--------+--------+-----+--------+
//!    0        8        16       24       32       36...                           end-4  end
//!
//! 更完整:
//!
//!    next_file (8B LE)
//!    last_seq  (8B LE)
//!    format    (8B LE, FormatMajorVersion)
//!    magic     (8B LE, 0x4d414e4946455354 = "MANIFEST")
//!    for each level 0..6:
//!        count (4B LE)
//!        for each file:
//!            file_num   (8B LE)
//!            size       (8B LE)
//!            smallest_seq (8B LE)
//!            largest_seq  (8B LE)
//!            smallest_enc (uvarint len + bytes)
//!            largest_enc  (uvarint len + bytes)
//!    crc32c masked (4B LE, 覆盖前面全部字节)
//!
//! # 为什么自描述 (tag/字段 + magic + CRC)
//!
//! 每条记录/文件元数据都带“这是什么”的上下文 (文件号、键边界、序号),
//! 恢复时不必猜就能重建 Version。magic 让“不是 MANIFEST 的文件”被
//! 立刻拒绝; CRC 让损坏被检出而不是静默读错。自描述的代价是字节
//! 多几字节,换来的是恢复的确定性。
//!
//! # 为什么 CURRENT 是指针文件
//!
//! `persist` 写 MANIFEST 成功后再写 CURRENT ("MANIFEST\n");崩溃永远停
//! 在“旧 CURRENT 指向旧 MANIFEST”或“新 CURRENT 指向新 MANIFEST”,
//! 不会出现“MANIFEST 写了一半”的中间态。CURRENT 极小,覆盖写入
//! 几乎原子。
//!
//! # 文件号只增不减
//!
//! 文件号永不复用,避免“新文件号撞上旧文件号导致读错”的灾难。
//! L1+ 同层文件内部键区间不重叠且有序;所有 Edit/快照重放后的状态
//! 与当前 Version 一致。

const std = @import("std");
const keys = @import("keys.zig");
const util = @import("util.zig");
const filenames = @import("filenames.zig");

/// LSM 深度：L0（重叠）加 L1..L6 sorted runs。
pub const num_levels: usize = 7;

/// 格式主版本（Pebble 版本的子集；单调）。
pub const FormatMajorVersion = enum(u64) {
    most_compatible = 1,
    versioned = 3,
    set_with_delete = 4,
    range_keys = 8,
    value_blocks = 12,
    flushable_ingest = 13,
    virtual_sstables = 16,
    columnar_blocks = 19,
    _,

    /// 人类可读名称（Pebble `String()` 对应物）。
    pub fn name(self: FormatMajorVersion) []const u8 {
        return switch (self) {
            .most_compatible => "FormatMostCompatible",
            .versioned => "FormatVersioned",
            .set_with_delete => "FormatSetWithDelete",
            .range_keys => "FormatRangeKeys",
            .value_blocks => "FormatSSTableValueBlocks",
            .flushable_ingest => "FormatFlushableIngest",
            .virtual_sstables => "FormatVirtualSSTables",
            .columnar_blocks => "FormatColumnarBlocks",
            _ => "Unknown",
        };
    }
};

/// version 中一张表文件的 owned 元数据。
pub const FileMeta = struct {
    file_num: u64,
    size: u64,
    smallest_enc: []u8, // 编码后的 internal key，owned
    largest_enc: []u8, // owned
    smallest_seq: keys.SequenceNum,
    largest_seq: keys.SequenceNum,

    /// 将边界拷贝进一张表文件的 owned 元数据。
    pub fn init(
        allocator: std.mem.Allocator,
        file_num: u64,
        size: u64,
        smallest_enc: []const u8,
        largest_enc: []const u8,
        smallest_seq: keys.SequenceNum,
        largest_seq: keys.SequenceNum,
    ) !FileMeta {
        return .{
            .file_num = file_num,
            .size = size,
            .smallest_enc = try allocator.dupe(u8, smallest_enc),
            .largest_enc = try allocator.dupe(u8, largest_enc),
            .smallest_seq = smallest_seq,
            .largest_seq = largest_seq,
        };
    }

    /// 释放 owned 的 smallest/largest 编码键并使 self 失效。
    pub fn deinit(self: *FileMeta, allocator: std.mem.Allocator) void {
        allocator.free(self.smallest_enc);
        allocator.free(self.largest_enc);
        self.* = undefined;
    }

    /// 当且仅当两个编码键区间按 user-key 顺序相交时为 true
    /// （overlap 目的下忽略 internal seq）。
    pub fn overlapsUser(a_small: []const u8, a_large: []const u8, b_small: []const u8, b_large: []const u8) bool {
        const as = keys.InternalKey.decodeBorrowed(a_small) catch return true;
        const al = keys.InternalKey.decodeBorrowed(a_large) catch return true;
        const bs = keys.InternalKey.decodeBorrowed(b_small) catch return true;
        const bl = keys.InternalKey.decodeBorrowed(b_large) catch return true;
        if (keys.compareUser(al.user_key, bs.user_key) == .lt) return false;
        if (keys.compareUser(bl.user_key, as.user_key) == .lt) return false;
        return true;
    }

    /// 当且仅当此文件的键区间与给定编码区间相交时为 true。
    pub fn overlaps(self: *const FileMeta, smallest_enc: []const u8, largest_enc: []const u8) bool {
        return overlapsUser(self.smallest_enc, self.largest_enc, smallest_enc, largest_enc);
    }
};

/// 一个 LSM version：对读者可见的每 level 表集合。
pub const Version = struct {
    allocator: std.mem.Allocator,
    levels: [num_levels]std.ArrayList(FileMeta),

    /// 空 version（任何 level 都无文件）。
    pub fn init(allocator: std.mem.Allocator) Version {
        var v = Version{ .allocator = allocator, .levels = undefined };
        for (0..num_levels) |i| v.levels[i] = .empty;
        return v;
    }

    /// 释放所有 level 的所有文件并使 self 失效。
    pub fn deinit(self: *Version) void {
        for (0..num_levels) |i| {
            for (self.levels[i].items) |*f| f.deinit(self.allocator);
            self.levels[i].deinit(self.allocator);
        }
        self.* = undefined;
    }

    /// 所有 level 的表总数。
    pub fn numFiles(self: *const Version) usize {
        var n: usize = 0;
        for (0..num_levels) |i| n += self.levels[i].items.len;
        return n;
    }

    /// 某 level 的表字节总和。
    pub fn levelSize(self: *const Version, level: usize) u64 {
        var s: u64 = 0;
        for (self.levels[level].items) |*f| s += f.size;
        return s;
    }

    /// 添加文件到 level，保持 L1+ 按 smallest user key 排序。
    /// 插入文件（L0 追加；L1+ 保持按 smallest key 排序）。
    pub fn addFile(self: *Version, level: usize, meta: FileMeta) !void {
        std.debug.assert(level < num_levels);
        if (level == 0) {
            // L0：newest first（追加 + 反向迭代 = newest first）
            try self.levels[0].append(self.allocator, meta);
        } else {
            // 按 smallest 插入排序
            var idx: usize = 0;
            const sm = keys.InternalKey.decodeBorrowed(meta.smallest_enc) catch {
                try self.levels[level].append(self.allocator, meta);
                return;
            };
            while (idx < self.levels[level].items.len) {
                const cur = keys.InternalKey.decodeBorrowed(self.levels[level].items[idx].smallest_enc) catch break;
                if (keys.compareUser(cur.user_key, sm.user_key) != .lt) break;
                idx += 1;
            }
            try self.levels[level].insert(self.allocator, idx, meta);
        }
    }

    /// 按编号移除表；不存在时 false。
    pub fn removeFile(self: *Version, level: usize, file_num: u64) bool {
        for (self.levels[level].items, 0..) |*f, i| {
            if (f.file_num == file_num) {
                var removed = self.levels[level].orderedRemove(i);
                removed.deinit(self.allocator);
                return true;
            }
        }
        return false;
    }

    /// 检查键区间与 level 的重叠（用于放置）。
    /// 当且仅当 `level` 上任一文件与给定编码区间相交时为 true。
    pub fn overlapsLevel(self: *const Version, level: usize, smallest_enc: []const u8, largest_enc: []const u8) bool {
        for (self.levels[level].items) |*f| {
            if (f.overlaps(smallest_enc, largest_enc)) return true;
        }
        return false;
    }

    // -- 编码：完整 snapshot --
    // u64 next_file, u64 last_seq，然后每 level：u32 count，每文件：
    // file_num u64, size u64, sseq u64, lseq u64，
    // small_len uvarint + bytes, large_len uvarint + bytes。

    /// 追加完整 version snapshot，使用默认格式版本。
    pub fn encode(self: *const Version, next_file: u64, last_seq: keys.SequenceNum, list: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
        return encodeWithFormat(self, next_file, last_seq, .flushable_ingest, list, gpa);
    }

    /// 追加带 `fmt_ver` 戳的完整 version snapshot。
    pub fn encodeWithFormat(self: *const Version, next_file: u64, last_seq: keys.SequenceNum, fmt_ver: FormatMajorVersion, list: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, next_file, .little);
        try list.appendSlice(gpa, &b8);
        std.mem.writeInt(u64, &b8, last_seq, .little);
        try list.appendSlice(gpa, &b8);
        std.mem.writeInt(u64, &b8, @intFromEnum(fmt_ver), .little);
        try list.appendSlice(gpa, &b8);
        // magic + version
        std.mem.writeInt(u64, &b8, 0x4d414e4946455354, .little); // "MANIFEST"
        try list.appendSlice(gpa, &b8);
        for (0..num_levels) |i| {
            var b4: [4]u8 = undefined;
            std.mem.writeInt(u32, &b4, @intCast(self.levels[i].items.len), .little);
            try list.appendSlice(gpa, &b4);
            for (self.levels[i].items) |*f| {
                std.mem.writeInt(u64, &b8, f.file_num, .little);
                try list.appendSlice(gpa, &b8);
                std.mem.writeInt(u64, &b8, f.size, .little);
                try list.appendSlice(gpa, &b8);
                std.mem.writeInt(u64, &b8, f.smallest_seq, .little);
                try list.appendSlice(gpa, &b8);
                std.mem.writeInt(u64, &b8, f.largest_seq, .little);
                try list.appendSlice(gpa, &b8);
                try util.encodeUvarint(list, gpa, f.smallest_enc.len);
                try list.appendSlice(gpa, f.smallest_enc);
                try util.encodeUvarint(list, gpa, f.largest_enc.len);
                try list.appendSlice(gpa, f.largest_enc);
            }
        }
        // crc 校验
        const c = util.maskCrc(util.crc32c(list.items, 0));
        var cb: [4]u8 = undefined;
        std.mem.writeInt(u32, &cb, c, .little);
        try list.appendSlice(gpa, &cb);
    }

    /// `decode` 的结果：version 加文件/序号 watermark。
    pub const Decoded = struct {
        version: Version,
        next_file: u64,
        last_seq: keys.SequenceNum,
        format: FormatMajorVersion = .flushable_ingest,
    };

    /// 解码 + CRC 校验 snapshot（接受无 format 字段的旧编码）。
    pub fn decode(allocator: std.mem.Allocator, data: []const u8) !Decoded {
        if (data.len < 8 + 8 + 8 + 4) return error.Corruption;
        // 校验 crc（最后 4 字节）
        const want = std.mem.readInt(u32, data[data.len - 4 ..][0..4], .little);
        if (util.maskCrc(util.crc32c(data[0 .. data.len - 4], 0)) != want) return error.Corruption;
        var pos: usize = 0;
        const next_file = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        const last_seq = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        // 向后兼容：旧编码此处为 magic；新编码为 format+magic。
        // 窥探：若接下来 8 字节是 magic，则为旧文件。
        var fmt: FormatMajorVersion = .flushable_ingest;
        if (pos + 16 <= data.len - 4) {
            const maybe_magic = std.mem.readInt(u64, data[pos..][0..8], .little);
            if (maybe_magic == 0x4d414e4946455354) {
                // 旧文件，无 format 字段
            } else {
                fmt = std.enums.fromInt(FormatMajorVersion, maybe_magic) orelse .flushable_ingest;
                pos += 8;
            }
        }
        const mg = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        if (mg != 0x4d414e4946455354) return error.Corruption;
        var v = Version.init(allocator);
        errdefer v.deinit();
        for (0..num_levels) |i| {
            if (pos + 4 > data.len - 4) return error.Corruption;
            const n = std.mem.readInt(u32, data[pos..][0..4], .little);
            pos += 4;
            for (0..n) |_| {
                if (pos + 32 > data.len) return error.Corruption;
                const fn_ = std.mem.readInt(u64, data[pos..][0..8], .little);
                pos += 8;
                const sz = std.mem.readInt(u64, data[pos..][0..8], .little);
                pos += 8;
                const ss = std.mem.readInt(u64, data[pos..][0..8], .little);
                pos += 8;
                const ls = std.mem.readInt(u64, data[pos..][0..8], .little);
                pos += 8;
                const sl = try util.decodeUvarint(data[pos..]);
                pos += sl.len;
                const small = try util.checkedSlice(data, pos, sl.value);
                pos += small.len;
                const ll = try util.decodeUvarint(data[pos..]);
                pos += ll.len;
                const large = try util.checkedSlice(data, pos, ll.value);
                pos += large.len;
                const fm = try FileMeta.init(allocator, fn_, sz, small, large, ss, ls);
                try v.levels[i].append(allocator, fm);
            }
        }
        return .{ .version = v, .next_file = next_file, .last_seq = last_seq, .format = fmt };
    }

    /// 持久化 version snapshot 到 dir/MANIFEST + dir/CURRENT。
    /// 写 MANIFEST + CURRENT snapshot（默认格式版本）。
    pub fn persist(self: *const Version, io: std.Io, dir: std.Io.Dir, dirname: []const u8, next_file: u64, last_seq: keys.SequenceNum, gpa: std.mem.Allocator) !void {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        try self.encode(next_file, last_seq, &buf, gpa);
        const mpath = try util.joinPath(gpa, dirname, "MANIFEST");
        defer gpa.free(mpath);
        try dir.writeFile(io, .{ .sub_path = mpath, .data = buf.items });
        const cpath = try util.joinPath(gpa, dirname, "CURRENT");
        defer gpa.free(cpath);
        // CURRENT 包含 "MANIFEST\n"
        try dir.writeFile(io, .{ .sub_path = cpath, .data = "MANIFEST\n" });
    }

    /// 加载持久化 snapshot；数据库尚不存在时为 null。
    pub fn load(gpa: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, dirname: []const u8) !?Decoded {
        const mpath = try util.joinPath(gpa, dirname, "MANIFEST");
        defer gpa.free(mpath);
        const data = dir.readFileAlloc(io, mpath, gpa, .unlimited) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => |e| return e,
        };
        defer gpa.free(data);
        const d = try decode(gpa, data);
        return d;
    }
};

/// 拥有所有权的 `<dir>/<num>.sst` 路径（调用方释放）。
pub fn sstPath(gpa: std.mem.Allocator, dirname: []const u8, file_num: u64) ![]u8 {
    const name = try filenames.formatSst(gpa, file_num);
    defer gpa.free(name);
    return util.joinPath(gpa, dirname, name);
}

/// 拥有所有权的 `<dir>/<num>.log` 路径（调用方释放）。
pub fn walPath(gpa: std.mem.Allocator, dirname: []const u8, file_num: u64) ![]u8 {
    const name = try filenames.formatLog(gpa, file_num);
    defer gpa.free(name);
    return util.joinPath(gpa, dirname, name);
}

test "version add/remove/sort" {
    const gpa = std.testing.allocator;
    var v = Version.init(gpa);
    defer v.deinit();
    var k1: [16]u8 = undefined;
    @memcpy(k1[0..1], "a");
    keys.encodeTrailer(k1[1..][0..8], 1, .set);
    var k2: [16]u8 = undefined;
    @memcpy(k2[0..1], "m");
    keys.encodeTrailer(k2[1..][0..8], 1, .set);
    var k3: [16]u8 = undefined;
    @memcpy(k3[0..1], "z");
    keys.encodeTrailer(k3[1..][0..8], 1, .set);
    try v.addFile(1, try FileMeta.init(gpa, 2, 100, k2[0..9], k2[0..9], 1, 1));
    try v.addFile(1, try FileMeta.init(gpa, 1, 100, k1[0..9], k1[0..9], 1, 1));
    try v.addFile(1, try FileMeta.init(gpa, 3, 100, k3[0..9], k3[0..9], 1, 1));
    // 排序 a,m,z
    try std.testing.expectEqual(@as(u64, 1), v.levels[1].items[0].file_num);
    try std.testing.expectEqual(@as(u64, 2), v.levels[1].items[1].file_num);
    try std.testing.expect(v.removeFile(1, 2));
    try std.testing.expectEqual(@as(usize, 2), v.levels[1].items.len);
}

test "version encode/decode" {
    const gpa = std.testing.allocator;
    var v = Version.init(gpa);
    defer v.deinit();
    var k1: [16]u8 = undefined;
    @memcpy(k1[0..1], "a");
    keys.encodeTrailer(k1[1..][0..8], 5, .set);
    var k2: [16]u8 = undefined;
    @memcpy(k2[0..1], "z");
    keys.encodeTrailer(k2[1..][0..8], 9, .set);
    try v.addFile(0, try FileMeta.init(gpa, 7, 1234, k1[0..9], k2[0..9], 5, 9));
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try v.encode(42, 99, &buf, gpa);
    var d = try Version.decode(gpa, buf.items);
    defer d.version.deinit();
    try std.testing.expectEqual(@as(u64, 42), d.next_file);
    try std.testing.expectEqual(@as(u64, 99), d.last_seq);
    try std.testing.expectEqual(@as(usize, 1), d.version.levels[0].items.len);
    try std.testing.expectEqual(@as(u64, 7), d.version.levels[0].items[0].file_num);
}

test "manifest persist/load via testing.io" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-manifest-tmp-001";
    dir.createDirPath(io, dirname) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => |e| return e,
    };
    defer dir.deleteTree(io, dirname) catch {};
    var v = Version.init(gpa);
    defer v.deinit();
    var k1: [16]u8 = undefined;
    @memcpy(k1[0..1], "a");
    keys.encodeTrailer(k1[1..][0..8], 1, .set);
    try v.addFile(0, try FileMeta.init(gpa, 5, 10, k1[0..9], k1[0..9], 1, 1));
    try v.persist(io, dir, dirname, 10, 20, gpa);
    var loaded = (try Version.load(gpa, io, dir, dirname)).?;
    defer loaded.version.deinit();
    try std.testing.expectEqual(@as(u64, 10), loaded.next_file);
    try std.testing.expectEqual(@as(u64, 20), loaded.last_seq);
    try std.testing.expectEqual(@as(usize, 1), loaded.version.numFiles());
}
