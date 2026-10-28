//! 共享工具：varint、定宽整数、CRC32C、Bloom filter、
//! 简单 LRU block cache 与排序辅助。zig-modern 风格：
//! unmanaged ArrayList、显式 allocator、无全局状态。
//!
//! # 为什么要有这个共享工具模块
//!
//! varint/CRC/Bloom/缓存/路径拼接这些原语被 sstable、wal、blob、
//! manifest 等多处需要。集中在一个 leaf 模块，避免每层重复实现与
//! 行为分叉；同时保持“无全局状态、显式 allocator”，便于测试与
//! 复用。排序助手只服务内部，不承诺 std.sort 的 API 稳定性。
//!
//! # 比喻
//!
//! 像五金店的“标准件货架”：螺丝、垫片、游标卡尺 everyone 用同一
//! 套规格，不必每间车间自己车螺丝；规格统一才能互相替换。
//!
//! # 明确不做
//!
//! - 不做全局缓存/单例：BlockCache 实例由调用方创建与销毁。
//! - 不做加密/安全哈希：CRC32C 是校验非防篡改；Wyhash 仅用于 Bloom。
//! - 不做跨平台 env 读取：testSeed 仅 Linux，其它平台返回 0。
//! - 不承诺 std.sort API：sortU64 是内部确定性快排。
//!
//! # 不变量
//!
//! - varint 为 LEB128 无符号，与 LevelDB/Pebble 兼容。
//! - decodeUvarint 对越界/溢出 fail-closed（Overflow/Truncated）。
//! - checkedSlice 溢出安全：先 cast 再减法比较。
//! - CRC32C 多项式 Castagnoli，mask/unmask 互逆。
//! - Bloom 无假阴性：mayContain 对已 add 的键恒 true。
//! - BlockCache 的 owned key/value 由 cache 拥有；lookup 借用。
//!
//! # 物理布局 (ASCII)
//!
//! Varint (LEB128 unsigned):
//!    value < 128:  [v]
//!    value >= 128: [byte0 | 0x80][byte1 | 0x80]...[last < 0x80]
//!    每字节 7 位数据 + 1 位 continuation。
//!
//! CRC32C:
//!    输入 -> ~prev -> table 折叠 -> ~out (u32)
//!    存储时 mask: rot15 + 0xa282ead8 (LevelDB 风格)
//!
//! Bloom filter:
//!    bits: [byte0][byte1]...[byteN-1], num_probes=k
//!    add(key): h = hash(key); delta = rotate(h,15);
//!              for i in 0..k: set bit (h % nbits); h += delta
//!    mayContain: 全部 k 位都置位才返回 true
//!
//! BlockCache (FIFO-ish):
//!    +------------------+---------------------------+
//!    | capacity_bytes   | used_bytes                |
//!    | map: StringHashMap<usize> (key -> index)      |
//!    | entries: ArrayList(Entry{key,value})           |
//!    | clock_hand: usize | hits/misses: u64          |
//!    +------------------+---------------------------+
//!    淘汰：used 超限时从 clock_hand 起 orderedRemove 并修索引。

const std = @import("std");

// ---------------------------------------------------------------------------
// Varint（LEB128 无符号，兼容 LevelDB/Pebble）
// ---------------------------------------------------------------------------

/// 将 `v` 追加为 LEB128 无符号 varint。
pub fn encodeUvarint(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u64) !void {
    var x = v;
    while (x >= 0x80) {
        try list.append(gpa, @as(u8, @truncate(x & 0x7f)) | 0x80);
        x >>= 7;
    }
    try list.append(gpa, @as(u8, @truncate(x)));
}

/// `v` 作为 LEB128 无符号 varint 的编码长度。
pub fn varintLen(v: u64) usize {
    var x = v;
    var n: usize = 1;
    while (x >= 0x80) {
        x >>= 7;
        n += 1;
    }
    return n;
}

/// 解码后的 varint 值加上消费的字节数。
pub const DecodeResult = struct { value: u64, len: usize };

/// 在 `pos` 处取 `len` 字节的边界检查切片，否则 `error.Corruption`。
/// 溢出安全；朴素的 `pos + len > data.len` 检查会回绕。
pub fn checkedSlice(data: []const u8, pos: usize, len: u64) ![]const u8 {
    const n: usize = std.math.cast(usize, len) orelse return error.Corruption;
    if (pos > data.len or n > data.len - pos) return error.Corruption;
    return data[pos .. pos + n];
}

/// 解码一个 LEB128 无符号 varint（`error.Truncated`/`error.Overflow`）。
/// 对 hostile 输入 fail-closed：第 11 字节永远不存在（`Overflow`），
/// 第 10 字节携带 u64 之外的位也是 `Overflow`，而非静默
/// 截断（截断的长度会误解析缓冲区其余部分）。
pub fn decodeUvarint(buf: []const u8) !DecodeResult {
    var x: u64 = 0;
    var s: u6 = 0;
    for (buf, 0..) |b, i| {
        if (i >= 10) return error.Overflow;
        if (b < 0x80) {
            // 第 10 字节贡献 bits 63..69：只有 bit 0 能放入 u64。
            if (i == 9 and b > 1) return error.Overflow;
            x |= @as(u64, b) << s;
            return .{ .value = x, .len = i + 1 };
        }
        // 继续的第 10 字节需要第 11 字节：此处无移位
        // 且 `s` 不得超过 63（u6 溢出）。
        if (i == 9) return error.Overflow;
        x |= @as(u64, b & 0x7f) << s;
        s += 7;
    }
    return error.Truncated;
}

// ---------------------------------------------------------------------------
// CRC32C（Castagnoli，多项式 0x1EDC6F41 反射 0x82F63B78）
// ---------------------------------------------------------------------------

const crc_table: [256]u32 = blk: {
    @setEvalBranchQuota(100000);
    var t: [256]u32 = undefined;
    const poly: u32 = 0x82F63B78;
    for (0..256) |i| {
        var c: u32 = @intCast(i);
        for (0..8) |_| {
            if (c & 1 != 0) {
                c = poly ^ (c >> 1);
            } else {
                c >>= 1;
            }
        }
        t[i] = c;
    }
    break :blk t;
};

/// CRC32C（Castagnoli）在 `prev` 上折叠，用于链式校验和。
pub fn crc32c(data: []const u8, prev: u32) u32 {
    var crc: u32 = ~prev;
    for (data) |b| {
        crc = crc_table[(crc ^ b) & 0xff] ^ (crc >> 8);
    }
    return ~crc;
}

/// 存储 CRC 到 log/table 的 LevelDB 风格 mask。
pub fn maskCrc(c: u32) u32 {
    return ((c >> 15) | (c << 17)) +% 0xa282ead8;
}

/// `maskCrc` 的逆操作。
pub fn unmaskCrc(m: u32) u32 {
    const rot = m -% 0xa282ead8;
    return ((rot >> 17) | (rot << 15));
}

// ---------------------------------------------------------------------------
// Bloom filter（Pebble/Table filter 兼容方案）
// ---------------------------------------------------------------------------

/// 基于 user key 的 double-hashing Bloom filter。
pub const BloomFilter = struct {
    /// 位数组 backing store。
    bits: []u8,
    /// 每 key 的 hash probe 数。
    num_probes: u8,
    /// `bits` 的 allocator。
    allocator: std.mem.Allocator,

    /// 将目标 bits/key 转为 probe 数 k（k≈0.69·bits/key），钳制到 [1,30]。
    pub fn bitsPerKeyToProbes(bits_per_key: u32) u8 {
        // k = bits_per_key * ln2 ~= bits_per_key * 0.69
        const k: u32 = (bits_per_key * 69) / 100;
        if (k < 1) return 1;
        if (k > 30) return 30;
        return @intCast(k);
    }

    /// 为 `num_keys`、每 key `bits_per_key` 位 size 的 filter。
    pub fn initForKeys(allocator: std.mem.Allocator, num_keys: usize, bits_per_key: u32) !BloomFilter {
        const bpk: usize = if (bits_per_key < 1) 10 else bits_per_key;
        var nbits = num_keys * bpk;
        if (nbits < 64) nbits = 64;
        // 向上取整到字节
        const nbytes = (nbits + 7) / 8;
        const bits = try allocator.alloc(u8, nbytes);
        @memset(bits, 0);
        return .{
            .bits = bits,
            .num_probes = bitsPerKeyToProbes(@intCast(bpk)),
            .allocator = allocator,
        };
    }

    /// 显式 backing size 与 probe count 的 filter。
    pub fn initWithBytes(allocator: std.mem.Allocator, nbytes: usize, num_probes: u8) !BloomFilter {
        const bits = try allocator.alloc(u8, nbytes);
        @memset(bits, 0);
        return .{ .bits = bits, .num_probes = num_probes, .allocator = allocator };
    }

    /// 释放 backing 位数组并使 self 失效。
    pub fn deinit(self: *BloomFilter) void {
        self.allocator.free(self.bits);
        self.* = undefined;
    }

    fn hashKey(key: []const u8) u32 {
        // 使用 Wyhash 64 -> 折叠到 32（跨 Zig 版本稳定）。
        const h = std.hash.Wyhash.hash(0, key);
        return @truncate(h ^ (h >> 32));
    }

    /// 插入 key 的 probes。
    pub fn add(self: *BloomFilter, key: []const u8) void {
        const nbits: u32 = @intCast(self.bits.len * 8);
        if (nbits == 0) return;
        var h = hashKey(key);
        const delta = (h >> 17) | (h << 15); // rotate 15
        for (0..self.num_probes) |_| {
            const bitpos = h % nbits;
            self.bits[bitpos >> 3] |= @as(u8, 1) << @truncate(bitpos & 7);
            h +%= delta;
        }
    }

    /// key 可能存在时为 true（无 false negative）。
    pub fn mayContain(self: *const BloomFilter, key: []const u8) bool {
        const nbits: u32 = @intCast(self.bits.len * 8);
        if (nbits == 0) return true; // 空 filter => 允许
        var h = hashKey(key);
        const delta = (h >> 17) | (h << 15);
        for (0..self.num_probes) |_| {
            const bitpos = h % nbits;
            if ((self.bits[bitpos >> 3] >> @truncate(bitpos & 7) & 1) == 0) return false;
            h +%= delta;
        }
        return true;
    }
};

// ---------------------------------------------------------------------------
// 简单 LRU-ish block cache（FIFO-clock）。Keys 由调用方拥有。
// ---------------------------------------------------------------------------

/// 由调用方选字符串作 key 的 tiny FIFO 字节缓存。
pub const BlockCache = struct {
    /// 缓存条目：owned key + owned value。
    const Entry = struct {
        key: []u8,
        value: []u8,
    };

    /// 条目与 map 的 allocator。
    allocator: std.mem.Allocator,
    /// key+value 的字节预算。
    capacity_bytes: usize,
    /// 当前已用字节。
    used_bytes: usize,
    /// key -> entries 索引。
    map: std.StringHashMapUnmanaged(usize),
    /// backing 条目列表。
    entries: std.ArrayList(Entry),
    /// 淘汰游标。
    clock_hand: usize,
    /// 累计命中。
    hits: u64,
    /// 累计未命中。
    misses: u64,

    /// 缓存受 key+value 的 `capacity_bytes` 限制。
    pub fn init(allocator: std.mem.Allocator, capacity_bytes: usize) BlockCache {
        return .{
            .allocator = allocator,
            .capacity_bytes = capacity_bytes,
            .used_bytes = 0,
            .map = .empty,
            .entries = .empty,
            .clock_hand = 0,
            .hits = 0,
            .misses = 0,
        };
    }

    /// 释放所有 owned 条目/key/value 并使 self 失效。
    pub fn deinit(self: *BlockCache) void {
        for (self.entries.items) |*e| {
            self.allocator.free(e.key);
            self.allocator.free(e.value);
        }
        self.entries.deinit(self.allocator);
        self.map.deinit(self.allocator);
        self.* = undefined;
    }

    /// 缓存的借用值（若有）。
    pub fn lookup(self: *BlockCache, key: []const u8) ?[]const u8 {
        if (self.map.get(key)) |idx| {
            self.hits += 1;
            return self.entries.items[idx].value;
        }
        self.misses += 1;
        return null;
    }

    /// 插入（或替换），淘汰超过容量的最旧条目。
    pub fn insert(self: *BlockCache, key: []const u8, value: []const u8) !void {
        if (value.len > self.capacity_bytes and self.capacity_bytes > 0) return; // 太大
        if (self.map.get(key)) |idx| {
            // 替换（先 dupe 以便 OOM 保留状态；释放前捕获 len）
            const e = &self.entries.items[idx];
            const nv = try self.allocator.dupe(u8, value);
            const old_len = e.value.len;
            self.allocator.free(e.value);
            self.used_bytes -= old_len;
            e.value = nv;
            self.used_bytes += nv.len;
            return;
        }
        // 淘汰直到适应（从 clock_hand 起的简单 FIFO）
        while (self.used_bytes + key.len + value.len > self.capacity_bytes and self.entries.items.len > 0) {
            const idx = self.clock_hand % self.entries.items.len;
            const e = self.entries.items[idx];
            _ = self.map.remove(e.key);
            self.used_bytes -= (e.key.len + e.value.len);
            self.allocator.free(e.key);
            self.allocator.free(e.value);
            _ = self.entries.orderedRemove(idx);
            if (self.entries.items.len == 0) {
                self.clock_hand = 0;
                break;
            }
            // 为移位条目修正 map 中的索引
            var it = self.map.iterator();
            while (it.next()) |kv| {
                if (kv.value_ptr.* > idx) kv.value_ptr.* -= 1;
            }
        }
        const kd = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(kd);
        const vd = try self.allocator.dupe(u8, value);
        errdefer self.allocator.free(vd);
        const idx = self.entries.items.len;
        try self.entries.append(self.allocator, .{ .key = kd, .value = vd });
        try self.map.put(self.allocator, kd, idx);
        self.used_bytes += kd.len + vd.len;
    }

    /// 删除缓存条目（不存在时 no-op）。
    pub fn remove(self: *BlockCache, key: []const u8) void {
        const kv = self.map.fetchRemove(key) orelse return;
        const idx = kv.value;
        const e = self.entries.items[idx];
        // 注意：kv.key 与 e.key 是同一分配（insert 只存一份
        // dup 在两处），因此仅通过 e.key 释放一次。
        self.used_bytes -= e.key.len + e.value.len;
        self.allocator.free(e.key);
        self.allocator.free(e.value);
        _ = self.entries.orderedRemove(idx);
        var it = self.map.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* > idx) entry.value_ptr.* -= 1;
        }
        if (self.clock_hand > 0) self.clock_hand -= 1;
    }
};

// ---------------------------------------------------------------------------
// 小型排序辅助（index 数组的确定性 quicksort，避免
// 依赖 std.sort API 在 0.16/0.17 间的 churn）。
// ---------------------------------------------------------------------------

/// `u64` 切片的原地确定性 quicksort。
pub fn sortU64(a: []u64) void {
    if (a.len < 2) return;
    quickU64(a, 0, a.len - 1);
}

fn quickU64(a: []u64, lo: usize, hi: usize) void {
    if (lo >= hi) return;
    var i = lo;
    var j = hi;
    const pivot = a[(lo + hi) / 2];
    while (i <= j) {
        while (a[i] < pivot) : (i += 1) {}
        while (a[j] > pivot) : (j -= 1) {
            if (j == 0) break;
        }
        if (i <= j) {
            const t = a[i];
            a[i] = a[j];
            a[j] = t;
            i += 1;
            if (j == 0) break;
            j -= 1;
            if (j < lo) break;
        }
        if (i >= a.len) break;
    }
    if (j > lo and j < a.len) quickU64(a, lo, j);
    if (i < hi) quickU64(a, i, hi);
}

// ---------------------------------------------------------------------------
// 路径辅助（避免 std.fs.path churn；简单 join）
// ---------------------------------------------------------------------------

/// 拥有所有权的 `dir/file` 拼接，恰好一个分隔符（调用方释放）。
pub fn joinPath(gpa: std.mem.Allocator, dir: []const u8, file: []const u8) ![]u8 {
    if (dir.len == 0) return gpa.dupe(u8, file);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, dir);
    if (dir[dir.len - 1] != '/') try out.append(gpa, '/');
    try out.appendSlice(gpa, file);
    return out.toOwnedSlice(gpa);
}

test "varint roundtrip" {
    const gpa = std.testing.allocator;
    const vals = [_]u64{ 0, 1, 127, 128, 255, 300, 16384, std.math.maxInt(u32), std.math.maxInt(u64) };
    for (vals) |v| {
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(gpa);
        try encodeUvarint(&list, gpa, v);
        const d = try decodeUvarint(list.items);
        try std.testing.expectEqual(v, d.value);
        try std.testing.expectEqual(list.items.len, d.len);
    }
}

test "crc32c known vector" {
    // CRC32C("123456789") = 0xE3069283
    const got = crc32c("123456789", 0);
    try std.testing.expectEqual(@as(u32, 0xE3069283), got);
    // mask/unmask 往返
    const m = maskCrc(got);
    try std.testing.expectEqual(got, unmaskCrc(m));
}

test "bloom basic" {
    const gpa = std.testing.allocator;
    var f = try BloomFilter.initForKeys(gpa, 100, 10);
    defer f.deinit();
    f.add("hello");
    f.add("world");
    try std.testing.expect(f.mayContain("hello"));
    try std.testing.expect(f.mayContain("world"));
    // 几乎肯定不包含
    try std.testing.expect(!f.mayContain("xyz-not-inserted-qwerty-12345"));
}

test "block cache insert/lookup/evict" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 128);
    defer c.deinit();
    try c.insert("k1", "v1-value");
    try std.testing.expectEqualStrings("v1-value", c.lookup("k1").?);
    try std.testing.expect(c.lookup("missing") == null);
    // 用大值强制淘汰
    var i: usize = 0;
    while (i < 20) : (i += 1) {
        var kb: [16]u8 = undefined;
        const ks = try std.fmt.bufPrint(&kb, "key-{d}", .{i});
        try c.insert(ks, "some-long-value-padding-1234567890");
    }
    // 缓存仍可用
    try std.testing.expect(c.hits + c.misses > 0);
}

test "block cache replace frees old value" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 1024);
    defer c.deinit();
    try c.insert("k", "11111111");
    try c.insert("k", "22");
    try std.testing.expectEqualStrings("22", c.lookup("k").?);
    try std.testing.expectEqual(@as(usize, 1 + 2), c.used_bytes);
}

test "block cache remove" {
    const gpa = std.testing.allocator;
    var c = BlockCache.init(gpa, 1024);
    defer c.deinit();
    try c.insert("a", "1");
    try c.insert("b", "2");
    try std.testing.expectEqualStrings("1", c.lookup("a").?);
    c.remove("a");
    try std.testing.expect(c.lookup("a") == null);
    try std.testing.expectEqualStrings("2", c.lookup("b").?);
    c.remove("missing"); // no-op
}

test "sortU64" {
    var a = [_]u64{ 5, 3, 8, 1, 9, 2, 7 };
    sortU64(&a);
    const exp = [_]u64{ 1, 2, 3, 5, 7, 8, 9 };
    try std.testing.expectEqualSlices(u64, &exp, &a);
}

test "joinPath" {
    const gpa = std.testing.allocator;
    const p = try joinPath(gpa, "mydb", "000001.sst");
    defer gpa.free(p);
    try std.testing.expectEqualStrings("mydb/000001.sst", p);
}

/// 测试的 chaos seed 覆盖，来自 `FURNACE_SEED=N`；0（未设置、
/// 不可读或不可解析）表示“运行内置默认场景”。
/// 允许 CI 扫描多种 seed（`FURNACE_SEED=1..N zig build test`）而不
/// 放慢默认套件。调用方将 0 映射到其硬编码常量，
/// 以便默认路径保持 bit-identical。
///
/// 基于 `/proc/self/environ` 实现（仅 Linux；其它平台
/// 始终得到 0），因为此工具链未暴露稳定的 env-var 辅助：
/// `std.process.getEnvVarOwned` 已移除，新的 `Environ` block API
/// 仍在 churn。所有失败模式返回 0——seed 覆盖绝不应
/// 使测试运行失败。
pub fn testSeed(io: std.Io, gpa: std.mem.Allocator) u64 {
    if (comptime @import("builtin").os.tag != .linux) return 0;
    var f = std.Io.Dir.openFileAbsolute(io, "/proc/self/environ", .{ .mode = .read_only }) catch return 0;
    defer f.close(io);
    var rbuf: [4096]u8 = undefined;
    var fr = f.reader(io, &rbuf);
    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();
    _ = fr.interface.streamRemaining(&aw.writer) catch return 0;
    const data = aw.toOwnedSlice() catch return 0;
    defer gpa.free(data);
    const prefix = "FURNACE_SEED=";
    var it = std.mem.splitScalar(u8, data, 0);
    while (it.next()) |e| {
        if (std.mem.startsWith(u8, e, prefix)) {
            return std.fmt.parseInt(u64, e[prefix.len..], 0) catch 0;
        }
    }
    return 0;
}
