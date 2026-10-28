//! 压缩抽象。对应 Pebble 的表压缩选项
//! （NoCompression、Snappy、Zstd、LZ4）。`none` 为恒等；`snappy` 使用
//! 仓内 block-format 编解码器（兼容 golang/snappy）；`lz4` 使用
//! 仓内 raw-block 编解码器（framing 为本端口所有：varint len + raw LZ4 block）；
//! `zstd` 运行时加载系统库（见 `zstd.zig`），不可用处以
//! `error.UnsupportedCompression` 大声失败。
//!
//! # 为什么要有统一压缩抽象
//!
//! SSTable 的 data/filter/index 块都可能压缩，但调用方不应关心具体编
//! 码器的初始化、缓冲与错误语义。统一的 `Compression` 枚举 + `compress`/
//! `decompress` 入口，把“选哪个算法”与“怎么编解码”解耦：上层按配置
//! 传入枚举，下层按 tag 分发。这样新增算法只改这一处，block trailer
//! 的 1 字节 tag 也能稳定映射。
//!
//! # 比喻
//!
//! 像快递的“打包方式”标签：包裹上只写“Snappy/LZ4/Zstd/无”，打包
//! 与拆包工人按标签取对应工具；寄件人不必知道工具内部怎么工作。
//!
//! # 明确不做
//!
//! - 不做自动选型：不根据数据特征挑算法，配置决定一切。
//! - 不做流式压缩：只处理完整 block（输入/输出 owned slice）。
//! - 不保证 zstd 可用：它依赖运行时 dlopen；不可用时 `isSupported`
//!   为 false、编解码返回 `UnsupportedCompression`，而不是静默回退。
//! - 不在本模块实现算法细节：snappy/lz4/zstd 各自有文件。
//!
//! # 不变量
//!
//! - tag 字节与枚举整数值一致：`toU8`/`fromU8` 可逆（未知 tag -> none）。
//! - `none` 是恒等变换，但仍然分配 owned 输出，调用方统一 free。
//! - `compress` 默认 zstd level 3；`compressLevel` 仅对 zstd 生效，其它
//!   算法忽略 level。
//! - zstd level 钳制到 [1,22]，越界输入不报错而是钳制。
//! - 所有输出为 owned buffer，调用方负责 free；输入借用。
//!
//! # 布局 (ASCII)
//!
//!    Compression (enum u8, 即 block trailer 的 codec tag)
//!    +------+--------+------+-----+--------+
//!    | none | snappy | zstd | lz4 | (其它) |
//!    |  0   |   1    |  2   |  3  |  -> none|
//!    +------+--------+------+-----+--------+
//!
//!    Block trailer (与 sstable 共享)
//!    +-------------+----------------+
//!    | comp type   | masked CRC32c  |
//!    | 1 B (tag)   | 4 B LE         |
//!    +-------------+----------------+
//!    tag 即 Compression.toU8()；CRC 覆盖“内容 + tag”。
//!
//!    Facade 调用链
//!    compress(c,...) -> switch c:
//!      none    -> dupe(input)
//!      snappy  -> snappy.encode
//!      lz4     -> lz4.encode
//!      zstd    -> zstd.encodeLevel(input, level)
//!      _       -> error.UnsupportedCompression

const std = @import("std");
const snappy = @import("snappy.zig");
const lz4 = @import("lz4.zig");
const zstd = @import("zstd.zig");

/// Block 编解码器选择器。`zstd` 可用性依赖运行时
/// （`zstd.available()`）；其余始终实现。
pub const Compression = enum(u8) {
    /// 无压缩；恒等变换。
    none = 0,
    /// Snappy block 格式（兼容 golang/snappy）。
    snappy = 1,
    /// 通过运行时加载的系统库使用 Zstd。
    zstd = 2,
    /// 带本端口 framing 的 raw LZ4 block。
    lz4 = 3,
    /// 保留/未知 tag；视为不支持。
    _,

    /// 人类可读的编解码器名称。
    pub fn name(self: Compression) []const u8 {
        return switch (self) {
            .none => "NoCompression",
            .snappy => "Snappy",
            .zstd => "Zstd",
            .lz4 => "LZ4",
            _ => "Unknown",
        };
    }

    /// 可用编解码器为 true。`zstd` 探测运行时库，因此可能因机器
    /// （以及静态/动态二进制）而异。
    pub fn isSupported(self: Compression) bool {
        return switch (self) {
            .none, .snappy, .lz4 => true,
            .zstd => zstd.available(),
            _ => false,
        };
    }

    /// block trailer 的 tag 字节。
    pub fn toU8(self: Compression) u8 {
        return @intFromEnum(self);
    }

    /// 解析 trailer tag。未知 tag 映射到 `.none`，因此当这不安全时
    /// 调用方必须先校验原始字节。
    pub fn fromU8(v: u8) Compression {
        return std.enums.fromInt(Compression, v) orelse .none;
    }
};

/// 用给定编解码器压缩 block（owned 输出）。
/// 遵循 std 约定 allocator 优先（`allocPrint`、`dupe` 等）。
/// zstd 使用 level 3；通过 `compressLevel` 传显式 level。
pub fn compress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    return compressLevel(allocator, c, input, 3);
}

/// 感知 level 的压缩（level 仅影响 zstd，钳制到 [1, 22]）。
pub fn compressLevel(allocator: std.mem.Allocator, c: Compression, input: []const u8, zstd_level: i32) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.encode(allocator, input),
        .lz4 => return lz4.encode(allocator, input),
        .zstd => return zstd.encodeLevel(allocator, input, zstd_level),
        _ => return error.UnsupportedCompression,
    }
}

/// 用给定编解码器解压 block（owned 输出）。
pub fn decompress(allocator: std.mem.Allocator, c: Compression, input: []const u8) ![]u8 {
    switch (c) {
        .none => return allocator.dupe(u8, input),
        .snappy => return snappy.decode(allocator, input),
        .lz4 => return lz4.decode(allocator, input),
        .zstd => return zstd.decode(allocator, input),
        _ => return error.UnsupportedCompression,
    }
}

test "none roundtrips" {
    const gpa = std.testing.allocator;
    const out = try compress(gpa, .none, "hello");
    defer gpa.free(out);
    try std.testing.expectEqualStrings("hello", out);
    const back = try decompress(gpa, .none, out);
    defer gpa.free(back);
    try std.testing.expectEqualStrings("hello", back);
}

test "snappy roundtrips via facade" {
    const gpa = std.testing.allocator;
    const enc = try compress(gpa, .snappy, "hello snappy world hello");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .snappy, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello snappy world hello", dec);
}

test "lz4 roundtrips via facade" {
    const gpa = std.testing.allocator;
    const enc = try compress(gpa, .lz4, "hello lz4 world hello lz4");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .lz4, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello lz4 world hello lz4", dec);
}

test "zstd roundtrips via facade when available" {
    const gpa = std.testing.allocator;
    if (!zstd.available()) return error.SkipZigTest;
    try std.testing.expect(Compression.zstd.isSupported());
    const enc = try compress(gpa, .zstd, "hello zstd world hello zstd");
    defer gpa.free(enc);
    const dec = try decompress(gpa, .zstd, enc);
    defer gpa.free(dec);
    try std.testing.expectEqualStrings("hello zstd world hello zstd", dec);
}

test "zstd levels roundtrip and clamp" {
    const gpa = std.testing.allocator;
    if (!zstd.available()) return error.SkipZigTest;
    for ([_]i32{ 1, 3, 19, 100, -5 }) |lvl| {
        const enc = try compressLevel(gpa, .zstd, "hello zstd world hello zstd", lvl);
        defer gpa.free(enc);
        const dec = try decompress(gpa, .zstd, enc);
        defer gpa.free(dec);
        try std.testing.expectEqualStrings("hello zstd world hello zstd", dec);
    }
}

test "codecs report names and support" {
    try std.testing.expectEqualStrings("Snappy", Compression.snappy.name());
    try std.testing.expect(Compression.snappy.isSupported());
    try std.testing.expect(Compression.lz4.isSupported());
    try std.testing.expect(Compression.none.isSupported());
    // zstd 支持依赖环境；只要 facade 与 probe 互相对得上，两种答案都有效。
    try std.testing.expectEqual(zstd.available(), Compression.zstd.isSupported());
    // 未知 tag 保持不支持并大声失败。
    const bogus: Compression = @enumFromInt(@as(u8, 9));
    try std.testing.expect(!bogus.isSupported());
    const gpa = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedCompression, compress(gpa, bogus, "x"));
    try std.testing.expectError(error.UnsupportedCompression, decompress(gpa, bogus, "x"));
}
