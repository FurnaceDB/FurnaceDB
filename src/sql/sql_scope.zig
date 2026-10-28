//! SQL row scopes and bindings (leaf-ish module).
//!
//! Verbatim home of the row-scope model: `Binding`/`Scope` plus the pure
//! scope combinators (`rescopeAlias`, `mergeScopes`, `resolveCol`). Depends
//! only on `std` + `sql_value` (the `Value` model) — no parser, no database,
//! no iterators — so scope overlay logic is independently testable. The
//! executor (`sql_exec.zig`) keeps private type aliases and qualifies the
//! three functions as `scope_mod.*`.

const std = @import("std");
const sql_value = @import("sql_value.zig");

const Value = sql_value.Value;

pub const Binding = struct {
    table: []u8, // alias (owned)
    col: []u8, // owned
    val: Value, // owned
};

pub const Scope = struct {
    bindings: []Binding,

    /// Release every owned binding and its value; leaves `self` undefined.
    /// Scopes are built by merge/clone, so every constructed scope must be
    /// deinitialized exactly once by its owner to avoid leaking row memory.
    pub fn deinit(self: *Scope, gpa: std.mem.Allocator) void {
        for (self.bindings) |*b| {
            gpa.free(b.table);
            gpa.free(b.col);
            b.val.deinit(gpa);
        }
        gpa.free(self.bindings);
        self.* = undefined;
    }

    /// Deep-copy a scope so callers can mutate row bindings without aliasing
    /// the source (needed when UPDATE/DELETE re-evaluate rows after changes).
    pub fn clone(self: *const Scope, gpa: std.mem.Allocator) !Scope {
        const out = try gpa.alloc(Binding, self.bindings.len);
        var n: usize = 0;
        errdefer {
            var i: usize = 0;
            while (i < n) : (i += 1) {
                gpa.free(out[i].table);
                gpa.free(out[i].col);
                out[i].val.deinit(gpa);
            }
            gpa.free(out);
        }
        for (self.bindings, 0..) |*b, i| {
            out[i] = .{
                .table = try gpa.dupe(u8, b.table),
                .col = try gpa.dupe(u8, b.col),
                .val = try b.val.clone(gpa),
            };
            n += 1;
        }
        return .{ .bindings = out };
    }
};

/// Retag a single-table scope to an alias (UPDATE/DELETE ... AS).
pub fn rescopeAlias(gpa: std.mem.Allocator, scope: *Scope, alias: []const u8) !void {
    for (scope.bindings) |*b| {
        const nt = try gpa.dupe(u8, alias);
        gpa.free(b.table);
        b.table = nt;
    }
}

/// Combine two scopes into one owned binding list (a then b). Used for
/// JOINs so an unqualified column can resolve only when unambiguous.
pub fn mergeScopes(gpa: std.mem.Allocator, a: *const Scope, b: *const Scope) !Scope {
    const out = try gpa.alloc(Binding, a.bindings.len + b.bindings.len);
    var n: usize = 0;
    errdefer {
        var i: usize = 0;
        while (i < n) : (i += 1) {
            gpa.free(out[i].table);
            gpa.free(out[i].col);
            out[i].val.deinit(gpa);
        }
        gpa.free(out);
    }
    for (a.bindings) |*bd| {
        out[n] = .{ .table = try gpa.dupe(u8, bd.table), .col = try gpa.dupe(u8, bd.col), .val = try bd.val.clone(gpa) };
        n += 1;
    }
    for (b.bindings) |*bd| {
        out[n] = .{ .table = try gpa.dupe(u8, bd.table), .col = try gpa.dupe(u8, bd.col), .val = try bd.val.clone(gpa) };
        n += 1;
    }
    return .{ .bindings = out };
}

/// Resolve `table.name` (table optional) in a scope. Qualified mismatches
/// and unknown names are errors; unqualified ambiguity is an error.
pub fn resolveCol(gpa: std.mem.Allocator, scope: *const Scope, table: ?[]const u8, name: []const u8) !Value {
    var found: ?*const Binding = null;
    for (scope.bindings) |*b| {
        if (table) |t| {
            if (!std.mem.eql(u8, b.table, t)) continue;
            if (!std.mem.eql(u8, b.col, name)) continue;
            return b.val.clone(gpa);
        }
        if (!std.mem.eql(u8, b.col, name)) continue;
        if (found != null) return error.AmbiguousColumn;
        found = b;
    }
    const f = found orelse return error.NoSuchColumn;
    return f.val.clone(gpa);
}
