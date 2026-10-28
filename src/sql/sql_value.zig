//! SQL value model, schema types and storage codecs (leaf module).
//!
//! Verbatim home of everything `sql_exec.zig` needs but that never touches
//! a database, a transaction or an iterator: the `Value` model (Postgres-
//! strict, three-valued), table/index schema types, and the `\x00__sql__/`
//! key/value encodings (order-preserving PKs, index entries, catalog rows).
//! Depending only on `std` + `sql_parse`, this file is independently
//! testable; the executor (`sql_exec.zig`) re-exports the names it shares.

const std = @import("std");
const parse = @import("sql_parse.zig");
const util = @import("../kv/util.zig");
const vec_codec = @import("../vec/vec_codec.zig");
const vec_index = @import("../vec/vec_index.zig");

/// Runtime value (owned text/blob/vec).
pub const Value = union(enum) {
    null,
    integer: i64,
    real: f64,
    text: []u8,
    blob: []u8,
    /// Canonical vector bytes (dims u16 LE ++ f32 LE, see vec_codec).
    /// Owned; always validated at construction, so decoders can trust it.
    vec: []u8,

    /// Free owned text/blob/vec payload and reset to null; scalars are no-ops.
    /// Every owned Value must be deinitialized exactly once by its owner.
    pub fn deinit(self: *Value, gpa: std.mem.Allocator) void {
        switch (self.*) {
            .text => |s| gpa.free(s),
            .blob => |b| gpa.free(b),
            .vec => |v| gpa.free(v),
            else => {},
        }
        self.* = .null;
    }

    /// Deep-copy a value into `gpa`-owned memory (text/blob/vec duplicated).
    /// Used when scopes/rows outlive their source values.
    pub fn clone(self: *const Value, gpa: std.mem.Allocator) !Value {
        return switch (self.*) {
            .null => .null,
            .integer => |v| .{ .integer = v },
            .real => |v| .{ .real = v },
            .text => |s| .{ .text = try gpa.dupe(u8, s) },
            .blob => |s| .{ .blob = try gpa.dupe(u8, s) },
            .vec => |s| .{ .vec = try gpa.dupe(u8, s) },
        };
    }

    /// True iff this is the SQL NULL variant (cheap tag check).
    pub fn isNull(self: *const Value) bool {
        return self.* == .null;
    }

    /// Value equality by type tag and payload; NULL equals NULL.
    /// Canonical vector bytes make byte equality exact value equality.
    pub fn eql(a: *const Value, b: *const Value) bool {
        const ta = std.meta.activeTag(a.*);
        const tb = std.meta.activeTag(b.*);
        if (ta != tb) return false;
        return switch (a.*) {
            .null => true,
            .integer => |x| x == b.integer,
            .real => |x| x == b.real,
            .text => |x| std.mem.eql(u8, x, b.text),
            .blob => |x| std.mem.eql(u8, x, b.blob),
            // Bitwise: canonical bytes are validated at construction
            // (finite-only), so byte equality is exact value equality.
            .vec => |x| std.mem.eql(u8, x, b.vec),
        };
    }

    /// Canonical encoding for hashing (tag + fixed payload form).
    pub fn hash(self: *const Value, gpa: std.mem.Allocator, out: *std.ArrayList(u8)) !void {
        switch (self.*) {
            .null => try out.append(gpa, 0),
            .integer => |v| {
                try out.append(gpa, 1);
                var b: [8]u8 = undefined;
                std.mem.writeInt(i64, &b, v, .big);
                try out.appendSlice(gpa, &b);
            },
            .real => |v| {
                try out.append(gpa, 2);
                var b: [8]u8 = undefined;
                std.mem.writeInt(u64, &b, @bitCast(v), .big);
                try out.appendSlice(gpa, &b);
            },
            .text => |s| {
                try out.append(gpa, 3);
                try util.encodeUvarint(out, gpa, s.len);
                try out.appendSlice(gpa, s);
            },
            .blob => |s| {
                try out.append(gpa, 4);
                try util.encodeUvarint(out, gpa, s.len);
                try out.appendSlice(gpa, s);
            },
            .vec => |s| {
                try out.append(gpa, 5);
                try util.encodeUvarint(out, gpa, s.len);
                try out.appendSlice(gpa, s);
            },
        }
    }
};

/// Declared column type for result display.
pub const OutType = enum {
    integer,
    real,
    text,
    blob,
    vec,
    null,
    mixed,
};

/// Render canonical vector bytes as owned `'[f, f]'` text (matches
/// parseText, so CLI/test output round-trips back into queries).
pub fn renderVec(gpa: std.mem.Allocator, vec_bytes: []const u8) ![]u8 {
    const d = try vec_codec.decode(vec_bytes);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.append(gpa, '[');
    var i: usize = 0;
    while (i < d.dims) : (i += 1) {
        if (i > 0) try out.appendSlice(gpa, ", ");
        try out.print(gpa, "{d}", .{d.at(i)});
    }
    try out.append(gpa, ']');
    return out.toOwnedSlice(gpa);
}

pub const Column = struct {
    name: []u8,
    otype: OutType,

    /// Free the owned column name (otype is a scalar).
    pub fn deinit(self: *Column, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
    }
};

/// Owned query result.
pub const ResultSet = struct {
    cols: []Column,
    rows: [][]Value,
    allocator: std.mem.Allocator,

    /// Free all columns/rows and their values, then undefined `self`.
    /// Result sets are owned by the query caller and released once.
    pub fn deinit(self: *ResultSet) void {
        for (self.cols) |*c| c.deinit(self.allocator);
        self.allocator.free(self.cols);
        for (self.rows) |row| {
            for (row) |*v| v.deinit(self.allocator);
            self.allocator.free(row);
        }
        self.allocator.free(self.rows);
        self.* = undefined;
    }
};

pub const catalog_pfx: []const u8 = "\x00__sql__/c/";
pub const data_pfx: []const u8 = "\x00__sql__/d/";

/// In-memory schema (owned), secondary indexes included. Index defs ride
/// the same encoding (and the same commit-time schema-bytes check), so
/// concurrent index DDL vs row writes aborts instead of silently leaving
/// an incomplete index behind.
pub const TableSchema = struct {
    name: []u8,
    cols: []ColSchema,
    pk_index: usize,
    indexes: []IndexDef,
    allocator: std.mem.Allocator,

    /// Free schema name, columns, indexes and their owned strings.
    /// In-memory schemas are freed after use; persisted bytes stay in DB.
    pub fn deinit(self: *TableSchema) void {
        self.allocator.free(self.name);
        for (self.cols) |*c| c.deinit(self.allocator);
        self.allocator.free(self.cols);
        for (self.indexes) |*ix| ix.deinit(self.allocator);
        self.allocator.free(self.indexes);
    }

    /// Find a column by name, or null when absent (schema order).
    pub fn colIndex(self: *const TableSchema, name: []const u8) ?usize {
        for (self.cols, 0..) |*c, i| {
            if (std.mem.eql(u8, c.name, name)) return i;
        }
        return null;
    }
};

pub const ColSchema = struct {
    name: []u8,
    ctype: parse.ColType,
    /// Vector dimensions (>0 iff `ctype == .vector`).
    vec_dims: u16 = 0,
    not_null: bool,
    pk: bool,
    default: ?Value,

    /// Free owned name and default value (if any).
    pub fn deinit(self: *ColSchema, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
        if (self.default) |*d| d.deinit(gpa);
    }
};

/// Secondary index definition (owned). Uniqueness is Postgres-style: rows
/// with any NULL indexed column occupy no entry and never conflict.
/// IVF vector-index options attached to an index (null = plain index).
/// Plain data (no heap): clone/deinit need no extra work.
pub const VectorDef = struct {
    lists: u32,
    nprobe: u32,
    metric: vec_codec.Metric,
    quant: vec_codec.Quant = .none,

    /// Metric tag byte for the catalog image.
    pub fn metricTag(self: VectorDef) u8 {
        return switch (self.metric) {
            .l2 => 1,
            .cosine => 2,
            .ip => 3,
        };
    }

    /// Decode a catalog metric tag back to Metric, or Corruption.
    pub fn metricFromTag(tag: u8) !vec_codec.Metric {
        return switch (tag) {
            1 => .l2,
            2 => .cosine,
            3 => .ip,
            else => error.Corruption,
        };
    }

    /// Quant tag byte for the catalog image.
    pub fn quantTag(self: VectorDef) u8 {
        return @intFromEnum(self.quant);
    }

    /// Decode a catalog quantization tag back to Quant, or Corruption.
    pub fn quantFromTag(tag: u8) !vec_codec.Quant {
        return std.enums.fromInt(vec_codec.Quant, tag) orelse return error.Corruption;
    }
};

pub const IndexDef = struct {
    name: []u8, // globally unique
    cols: [][]u8, // >= 1, no duplicates
    unique: bool,
    /// Non-null iff this is a vector (IVF) index. Single vector column;
    /// never unique (similarity has no equality to enforce).
    vector: ?VectorDef = null,

    /// Free index name and owned column-name strings.
    pub fn deinit(self: *IndexDef, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
        for (self.cols) |c| gpa.free(c);
        gpa.free(self.cols);
    }

    /// Find an indexed column by name, or null when absent.
    pub fn colIndex(self: *const IndexDef, col: []const u8) ?usize {
        for (self.cols, 0..) |c, i| {
            if (std.mem.eql(u8, c, col)) return i;
        }
        return null;
    }
};

// ---- value codec (tag + payload) ----

pub const Tag = enum(u8) {
    null = 0,
    integer = 1,
    real = 2,
    text = 3,
    blob = 4,
    vec = 5,
};

/// Encode a Value as tag + little-endian payload for row storage.
/// Used by row writes and schema default encoding; decoders validate tags.
pub fn encodeValue(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: *const Value) !void {
    switch (v.*) {
        .null => try list.append(gpa, @intFromEnum(Tag.null)),
        .integer => |x| {
            try list.append(gpa, @intFromEnum(Tag.integer));
            var b: [8]u8 = undefined;
            std.mem.writeInt(i64, &b, x, .little);
            try list.appendSlice(gpa, &b);
        },
        .real => |x| {
            try list.append(gpa, @intFromEnum(Tag.real));
            var b: [8]u8 = undefined;
            std.mem.writeInt(u64, &b, @bitCast(x), .little);
            try list.appendSlice(gpa, &b);
        },
        .text => |s| {
            try list.append(gpa, @intFromEnum(Tag.text));
            try util.encodeUvarint(list, gpa, s.len);
            try list.appendSlice(gpa, s);
        },
        .blob => |s| {
            try list.append(gpa, @intFromEnum(Tag.blob));
            try util.encodeUvarint(list, gpa, s.len);
            try list.appendSlice(gpa, s);
        },
        .vec => |s| {
            try list.append(gpa, @intFromEnum(Tag.vec));
            try util.encodeUvarint(list, gpa, s.len);
            try list.appendSlice(gpa, s);
        },
    }
}

/// Decode one tagged Value from `buf`, advancing `pos`; allocations come
/// from `gpa`. Vector bytes are re-validated to reject torn rows.
pub fn decodeValue(gpa: std.mem.Allocator, buf: []const u8, pos: *usize) !Value {
    if (pos.* >= buf.len) return error.Corruption;
    const tag = buf[pos.*];
    pos.* += 1;
    switch (tag) {
        0 => return .null,
        1 => {
            if (pos.* + 8 > buf.len) return error.Corruption;
            const v = std.mem.readInt(i64, buf[pos.*..][0..8], .little);
            pos.* += 8;
            return .{ .integer = v };
        },
        2 => {
            if (pos.* + 8 > buf.len) return error.Corruption;
            const u = std.mem.readInt(u64, buf[pos.*..][0..8], .little);
            pos.* += 8;
            return .{ .real = @bitCast(u) };
        },
        3, 4 => {
            const ln = try util.decodeUvarint(buf[pos.*..]);
            pos.* += ln.len;
            const s = try util.checkedSlice(buf, pos.*, ln.value);
            pos.* += s.len;
            const duped = try gpa.dupe(u8, s);
            return if (tag == 3) .{ .text = duped } else .{ .blob = duped };
        },
        5 => {
            // Vector bytes are re-validated (dims + length): a hostile or
            // torn row must fail here, never produce a malformed vec.
            const ln = try util.decodeUvarint(buf[pos.*..]);
            pos.* += ln.len;
            const s = try util.checkedSlice(buf, pos.*, ln.value);
            pos.* += s.len;
            _ = try vec_codec.decode(s);
            return .{ .vec = try gpa.dupe(u8, s) };
        },
        else => return error.Corruption,
    }
}

// ---- primary-key order-preserving encoding ----

/// Order-preserving body encoding shared by PKs and index columns.
pub fn encodeOrdered(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: *const Value) !void {
    switch (v.*) {
        .integer => |x| {
            const u: u64 = @as(u64, @bitCast(x)) ^ (@as(u64, 1) << 63);
            var b: [8]u8 = undefined;
            std.mem.writeInt(u64, &b, u, .big);
            try list.appendSlice(gpa, &b);
        },
        .real => |x| {
            if (!std.math.isFinite(x)) return error.NonFinite;
            var u: u64 = @bitCast(x);
            if (u >> 63 == 1) {
                u = ~u;
            } else {
                u ^= @as(u64, 1) << 63;
            }
            var b: [8]u8 = undefined;
            std.mem.writeInt(u64, &b, u, .big);
            try list.appendSlice(gpa, &b);
        },
        .text => |s| {
            try util.encodeUvarint(list, gpa, s.len);
            try list.appendSlice(gpa, s);
        },
        .blob => |s| {
            try util.encodeUvarint(list, gpa, s.len);
            try list.appendSlice(gpa, s);
        },
        // Vectors are never order-encoded (no vector PKs, no vector plain
        // indexes): reaching here is an internal invariant violation, loud.
        .vec => return error.TypeMismatch,
        .null => return error.NullPk,
    }
}

/// Encode a PK value so byte order == value order (for prefix scans).
pub fn encodePk(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: *const Value) !void {
    return encodeOrdered(list, gpa, v);
}

pub const index_pfx: []const u8 = "\x00__sql__/x/";

/// Tagged column-value bytes shared by full keys and prefixes: NULL is
/// tag 0x00 alone (sorts first); non-null is 0x01 + ordered body.
pub fn encodeIndexCols(list: *std.ArrayList(u8), gpa: std.mem.Allocator, colvals: []const Value) !void {
    for (colvals) |*v| {
        if (v.* == .null) {
            try list.append(gpa, 0x00);
        } else {
            try list.append(gpa, 0x01);
            try encodeOrdered(list, gpa, v);
        }
    }
}

/// Index entry key: `x/<table>/<iname>/<tagged col vals>/<pkenc>`.
/// The trailing pk encoding disambiguates non-unique duplicates. The entry
/// VALUE carries the full row key, so readers never parse entry keys.
pub fn indexEntryKey(
    gpa: std.mem.Allocator,
    table: []const u8,
    def: *const IndexDef,
    colvals: []const Value,
    pkenc: []const u8,
) ![]u8 {
    std.debug.assert(colvals.len == def.cols.len);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, index_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, def.name);
    try out.append(gpa, '/');
    try encodeIndexCols(&out, gpa, colvals);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, pkenc);
    return out.toOwnedSlice(gpa);
}

/// Prefix for leading indexed columns (planner seeks). NULL has no
/// equality matches (three-valued logic), so planner-side values are
/// always non-null; the error is defense in depth.
pub fn indexPrefix(
    gpa: std.mem.Allocator,
    table: []const u8,
    def: *const IndexDef,
    colvals: []const Value,
) ![]u8 {
    std.debug.assert(colvals.len <= def.cols.len);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, index_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, def.name);
    try out.append(gpa, '/');
    for (colvals) |*v| {
        if (v.* == .null) return error.NullInPrefix;
        try out.append(gpa, 0x01);
        try encodeOrdered(&out, gpa, v);
    }
    return out.toOwnedSlice(gpa);
}

/// Prefix covering every index entry for a table (for scans/cleanup).
/// Owned; callers free the returned bytes.
pub fn indexRowPrefix(gpa: std.mem.Allocator, table: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, index_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    return out.toOwnedSlice(gpa);
}

/// Whether this row occupies an entry under `def`: always, except UNIQUE
/// rows with any NULL indexed column (Postgres NULLs-distinct rule).
pub fn indexHasEntry(def: *const IndexDef, colvals: []const Value) bool {
    if (!def.unique) return true;
    for (colvals) |*v| {
        if (v.* == .null) return false;
    }
    return true;
}

/// Gather a row's values for an index's columns (schema order -> def order).
pub fn indexColVals(gpa: std.mem.Allocator, schema: *const TableSchema, def: *const IndexDef, row: []const Value) ![]Value {
    const out = try gpa.alloc(Value, def.cols.len);
    errdefer gpa.free(out);
    for (def.cols, 0..) |c, i| {
        const ci = schema.colIndex(c) orelse return error.Corruption;
        out[i] = try row[ci].clone(gpa);
    }
    return out;
}

/// Built index entry: full key, row key (entry value), and the colenc
/// prefix length inside the key (for prefix scans and dup detection).
pub const BuiltEntry = struct {
    key: []u8,
    rowkey: []u8,
    pfxlen: usize,

    /// Free owned key and row key of a built index entry.
    pub fn deinit(self: *BuiltEntry, gpa: std.mem.Allocator) void {
        gpa.free(self.key);
        gpa.free(self.rowkey);
    }
};

/// Build one row's entry under one def, or null for UNIQUE-skipped NULLs.
/// Deterministic: insert and delete paths share it, so entries can never
/// strand (same row + def = same key, always).
pub fn buildIndexEntry(
    gpa: std.mem.Allocator,
    table: []const u8,
    schema: *const TableSchema,
    def: *const IndexDef,
    row: []const Value,
) !?BuiltEntry {
    const cvals = try indexColVals(gpa, schema, def, row);
    defer freeValues(gpa, cvals);
    if (!indexHasEntry(def, cvals)) return null;
    const rowkey = try rowKey(gpa, table, &row[schema.pk_index]);
    errdefer gpa.free(rowkey);
    // pkenc starts after "data_pfx + table + '/' " (rowKey's own format).
    const pkenc = rowkey[data_pfx.len + table.len + 1 ..];
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, index_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try out.appendSlice(gpa, def.name);
    try out.append(gpa, '/');
    try encodeIndexCols(&out, gpa, cvals);
    const pfxlen = out.items.len;
    try out.append(gpa, '/');
    try out.appendSlice(gpa, pkenc);
    return .{ .key = try out.toOwnedSlice(gpa), .rowkey = rowkey, .pfxlen = pfxlen };
}
/// Deinitialize and free a slice of owned Values (used after index build).
pub fn freeValues(gpa: std.mem.Allocator, vals: []Value) void {
    for (vals) |*v| v.deinit(gpa);
    gpa.free(vals);
}

/// Build the row key `d/<table>/<pkenc>` for a PK value. Owned bytes.
pub fn rowKey(gpa: std.mem.Allocator, table: []const u8, pk: *const Value) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, data_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    try encodePk(&out, gpa, pk);
    return out.toOwnedSlice(gpa);
}

/// Prefix covering every row of a table (for table scans). Owned bytes.
pub fn rowPrefix(gpa: std.mem.Allocator, table: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, data_pfx);
    try out.appendSlice(gpa, table);
    try out.append(gpa, '/');
    return out.toOwnedSlice(gpa);
}

/// Build the catalog key `c/<table>` holding the table schema. Owned bytes.
pub fn catalogKey(gpa: std.mem.Allocator, table: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.appendSlice(gpa, catalog_pfx);
    try out.appendSlice(gpa, table);
    return out.toOwnedSlice(gpa);
}

// ---- schema codec ----

/// Encode a TableSchema to catalog bytes (columns, indexes, vector defs).
/// Backward-compatible trailing sections keep old DBs readable.
pub fn encodeSchema(gpa: std.mem.Allocator, s: *const TableSchema) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try util.encodeUvarint(&out, gpa, s.cols.len);
    for (s.cols) |*c| {
        try util.encodeUvarint(&out, gpa, c.name.len);
        try out.appendSlice(gpa, c.name);
        const ct: u8 = switch (c.ctype) {
            .integer => 1,
            .real => 2,
            .text => 3,
            .blob => 4,
            .vector => 5,
        };
        try out.append(gpa, ct);
        if (c.ctype == .vector) {
            // Dims ride right behind the tag: old rows (tags 1-4) decode
            // byte-identically; tag 5 is Corruption to old binaries (loud).
            try util.encodeUvarint(&out, gpa, c.vec_dims);
        }
        var flags: u8 = 0;
        if (c.not_null) flags |= 1;
        if (c.pk) flags |= 2;
        try out.append(gpa, flags);
        if (c.default) |*d| {
            try out.append(gpa, 1);
            try encodeValue(&out, gpa, d);
        } else {
            try out.append(gpa, 0);
        }
    }
    // Trailing index section (absent in pre-index databases, which decode
    // as zero indexes below — backward compatible by construction).
    try util.encodeUvarint(&out, gpa, s.indexes.len);
    for (s.indexes) |*ix| {
        try util.encodeUvarint(&out, gpa, ix.name.len);
        try out.appendSlice(gpa, ix.name);
        try out.append(gpa, if (ix.unique) 1 else 0);
        try util.encodeUvarint(&out, gpa, ix.cols.len);
        for (ix.cols) |c| {
            try util.encodeUvarint(&out, gpa, c.len);
            try out.appendSlice(gpa, c);
        }
    }
    // Trailing vector section, written only when at least one vector index
    // exists (otherwise new rows stay byte-identical to old ones).
    var nvec: usize = 0;
    for (s.indexes) |*ix| {
        if (ix.vector != null) nvec += 1;
    }
    if (nvec > 0) {
        try util.encodeUvarint(&out, gpa, nvec);
        for (s.indexes) |*ix| {
            const vd = ix.vector orelse continue;
            try util.encodeUvarint(&out, gpa, ix.name.len);
            try out.appendSlice(gpa, ix.name);
            try util.encodeUvarint(&out, gpa, vd.lists);
            try util.encodeUvarint(&out, gpa, vd.nprobe);
            try out.append(gpa, vd.metricTag());
            // Quant tag is mandatory (not trailing-optional: an optional
            // tail byte would be ambiguous with the next entry's uvarint).
            // The vector catalog has never been released without it, so no
            // backward-tolerance path is needed.
            try out.append(gpa, vd.quantTag());
        }
    }
    return out.toOwnedSlice(gpa);
}

/// Decode catalog bytes into an owned TableSchema; rejects corruption.
/// Missing trailing sections decode as zero indexes for old DBs.
pub fn decodeSchema(gpa: std.mem.Allocator, table: []const u8, buf: []const u8) !TableSchema {
    var pos: usize = 0;
    const n = try util.decodeUvarint(buf);
    pos += n.len;
    var cols: std.ArrayList(ColSchema) = .empty;
    errdefer {
        for (cols.items) |*c| c.deinit(gpa);
        cols.deinit(gpa);
    }
    var pk_index: ?usize = null;
    var i: usize = 0;
    while (i < n.value) : (i += 1) {
        const nl = try util.decodeUvarint(buf[pos..]);
        pos += nl.len;
        const nm = try util.checkedSlice(buf, pos, nl.value);
        pos += nm.len;
        if (pos + 3 > buf.len) return error.Corruption;
        const ct = buf[pos];
        pos += 1;
        const ctype: parse.ColType = switch (ct) {
            1 => .integer,
            2 => .real,
            3 => .text,
            4 => .blob,
            5 => .vector,
            else => return error.Corruption,
        };
        // Dims ride immediately behind the tag (encode order: tag|dims|
        // flags|has_def|default). Old rows (tags 1-4) have no dims field.
        var vec_dims: u16 = 0;
        if (ctype == .vector) {
            const dl = try util.decodeUvarint(buf[pos..]);
            pos += dl.len;
            if (dl.value == 0 or dl.value > vec_codec.max_dims) return error.Corruption;
            vec_dims = @intCast(dl.value);
        }
        if (pos + 2 > buf.len) return error.Corruption;
        const flags = buf[pos];
        pos += 1;
        const has_def = buf[pos];
        pos += 1;
        var def: ?Value = null;
        if (has_def == 1) {
            def = try decodeValue(gpa, buf, &pos);
        } else if (has_def != 0) {
            return error.Corruption;
        }
        const pk = (flags & 2) != 0;
        if (pk) {
            if (pk_index != null) return error.Corruption;
            pk_index = cols.items.len;
        }
        const name = try gpa.dupe(u8, nm);
        errdefer gpa.free(name);
        try cols.append(gpa, .{
            .name = name,
            .ctype = ctype,
            .vec_dims = vec_dims,
            .not_null = (flags & 1) != 0,
            .pk = pk,
            .default = def,
        });
    }
    // Optional trailing index section (missing = zero indexes).
    var indexes: std.ArrayList(IndexDef) = .empty;
    errdefer {
        for (indexes.items) |*ix| ix.deinit(gpa);
        indexes.deinit(gpa);
    }
    if (pos != buf.len) {
        const ni = try util.decodeUvarint(buf[pos..]);
        pos += ni.len;
        var ii: usize = 0;
        while (ii < ni.value) : (ii += 1) {
            const nl = try util.decodeUvarint(buf[pos..]);
            pos += nl.len;
            const nm = try util.checkedSlice(buf, pos, nl.value);
            pos += nm.len;
            if (pos + 1 > buf.len) return error.Corruption;
            if (buf[pos] != 0 and buf[pos] != 1) return error.Corruption;
            const unique = buf[pos] == 1;
            pos += 1;
            const nc = try util.decodeUvarint(buf[pos..]);
            pos += nc.len;
            if (nc.value == 0 or nc.value > 32) return error.Corruption;
            var icols: std.ArrayList([]u8) = .empty;
            errdefer {
                for (icols.items) |c| gpa.free(c);
                icols.deinit(gpa);
            }
            var ci: usize = 0;
            while (ci < nc.value) : (ci += 1) {
                const cl = try util.decodeUvarint(buf[pos..]);
                pos += cl.len;
                const cn = try util.checkedSlice(buf, pos, cl.value);
                pos += cn.len;
                if (cn.len == 0) return error.Corruption;
                try icols.append(gpa, try gpa.dupe(u8, cn));
            }
            // Duplicate columns inside one hostile index: reject.
            var a: usize = 0;
            while (a < icols.items.len) : (a += 1) {
                var bb: usize = a + 1;
                while (bb < icols.items.len) : (bb += 1) {
                    if (std.mem.eql(u8, icols.items[a], icols.items[bb])) return error.Corruption;
                }
            }
            try indexes.append(gpa, .{
                .name = try gpa.dupe(u8, nm),
                .cols = try icols.toOwnedSlice(gpa),
                .unique = unique,
            });
        }
        // Optional trailing vector section (missing = no vector indexes).
        // Old rows end here byte-identically; old binaries hit the strict
        // tail check below on new rows (loud Corruption, never misparse).
        if (pos != buf.len) {
            const nv = try util.decodeUvarint(buf[pos..]);
            pos += nv.len;
            if (nv.value > ni.value) return error.Corruption;
            var vi: usize = 0;
            while (vi < nv.value) : (vi += 1) {
                const vnl = try util.decodeUvarint(buf[pos..]);
                pos += vnl.len;
                const vnm = try util.checkedSlice(buf, pos, vnl.value);
                pos += vnm.len;
                const vl = try util.decodeUvarint(buf[pos..]);
                pos += vl.len;
                const vn = try util.decodeUvarint(buf[pos..]);
                pos += vn.len;
                if (pos + 1 > buf.len) return error.Corruption;
                const metric = try VectorDef.metricFromTag(buf[pos]);
                pos += 1;
                // Quant tag is mandatory (see encodeSchema).
                if (pos + 1 > buf.len) return error.Corruption;
                const quant = try VectorDef.quantFromTag(buf[pos]);
                pos += 1;
                if (vl.value == 0 or vl.value > vec_index.max_lists) return error.Corruption;
                if (vn.value == 0 or vn.value > vl.value) return error.Corruption;
                // Exactly one match by name (unknown/duplicate = corruption).
                var matched = false;
                for (indexes.items) |*ix| {
                    if (!std.mem.eql(u8, ix.name, vnm)) continue;
                    if (matched or ix.vector != null) return error.Corruption;
                    if (ix.unique) return error.Corruption;
                    ix.vector = .{
                        .lists = @intCast(vl.value),
                        .nprobe = @intCast(vn.value),
                        .metric = metric,
                        .quant = quant,
                    };
                    matched = true;
                }
                if (!matched) return error.Corruption;
            }
        }
        if (pos != buf.len) return error.Corruption;
    }
    // Duplicate index names in hostile data: reject.
    var di: usize = 0;
    while (di < indexes.items.len) : (di += 1) {
        var dj: usize = di + 1;
        while (dj < indexes.items.len) : (dj += 1) {
            if (std.mem.eql(u8, indexes.items[di].name, indexes.items[dj].name)) return error.Corruption;
        }
    }
    return .{
        .name = try gpa.dupe(u8, table),
        .cols = try cols.toOwnedSlice(gpa),
        .pk_index = pk_index orelse return error.Corruption,
        .indexes = try indexes.toOwnedSlice(gpa),
        .allocator = gpa,
    };
}

test "value codec roundtrips every variant" {
    const gpa = std.testing.allocator;
    var t = Value{ .text = try gpa.dupe(u8, "hello") };
    defer t.deinit(gpa);
    var b = Value{ .blob = try gpa.dupe(u8, "\x00\xff") };
    defer b.deinit(gpa);
    const cases = [_]Value{ .null, .{ .integer = -42 }, .{ .real = 2.5 }, t, b };
    for (&cases) |*c| {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(gpa);
        try encodeValue(&buf, gpa, c);
        var pos: usize = 0;
        var back = try decodeValue(gpa, buf.items, &pos);
        defer back.deinit(gpa);
        try std.testing.expectEqual(pos, buf.items.len);
        try std.testing.expect(c.eql(&back));
    }
}

test "order-preserving pk encoding sorts like the values" {
    const gpa = std.testing.allocator;
    const vals = [_]Value{ .{ .integer = -5 }, .{ .integer = 0 }, .{ .integer = 7 } };
    var enc: [3][]u8 = undefined;
    defer for (enc) |e| gpa.free(e);
    for (&vals, 0..) |*v, i| {
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(gpa);
        try encodePk(&list, gpa, v);
        enc[i] = try list.toOwnedSlice(gpa);
    }
    try std.testing.expect(std.mem.order(u8, enc[0], enc[1]) == .lt);
    try std.testing.expect(std.mem.order(u8, enc[1], enc[2]) == .lt);
}

test "vector catalog section roundtrips and fails loudly" {
    const gpa = std.testing.allocator;
    // Stack-borrowed schema (encode reads only); heap strings freed once.
    const cname = try gpa.dupe(u8, "id");
    defer gpa.free(cname);
    const vname = try gpa.dupe(u8, "emb");
    defer gpa.free(vname);
    const iname = try gpa.dupe(u8, "iv");
    defer gpa.free(iname);
    const ivec = try gpa.dupe(u8, "emb");
    defer gpa.free(ivec);
    var icol_arr = [_][]u8{ivec};
    var cols = [_]ColSchema{
        .{ .name = cname, .ctype = .integer, .not_null = false, .pk = true, .default = null },
        .{ .name = vname, .ctype = .vector, .vec_dims = 3, .not_null = false, .pk = false, .default = null },
    };
    var idxs = [_]IndexDef{
        .{ .name = iname, .cols = &icol_arr, .unique = false, .vector = .{ .lists = 4, .nprobe = 2, .metric = .cosine } },
    };
    var schema = TableSchema{ .name = try gpa.dupe(u8, "t"), .cols = &cols, .pk_index = 0, .indexes = &idxs, .allocator = gpa };
    defer gpa.free(schema.name);
    const enc = try encodeSchema(gpa, &schema);
    defer gpa.free(enc);
    var back = try decodeSchema(gpa, "t", enc);
    defer back.deinit();
    try std.testing.expectEqual(@as(u16, 3), back.cols[1].vec_dims);
    try std.testing.expectEqual(@as(u32, 4), back.indexes[0].vector.?.lists);
    try std.testing.expectEqual(@as(u32, 2), back.indexes[0].vector.?.nprobe);
    try std.testing.expectEqual(vec_codec.Metric.cosine, back.indexes[0].vector.?.metric);
    // Truncation and bad metric tag fail loudly.
    try std.testing.expectError(error.Corruption, decodeSchema(gpa, "t", enc[0 .. enc.len - 1]));
    const bad = try gpa.dupe(u8, enc);
    defer gpa.free(bad);
    bad[bad.len - 1] = 9;
    if (decodeSchema(gpa, "t", bad)) |c| {
        var m = c;
        m.deinit();
        return error.TestUnexpectedResult;
    } else |_| {}
}
