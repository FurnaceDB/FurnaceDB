//! SQL three-valued expression evaluation (pure functions).
//!
//! Verbatim home of the evaluator: `evalExpr`/`evalWhere`, three-valued
//! logic, comparison/arithmetic/LIKE/IN, scalar functions (including the
//! vector distances) and literal coercion. Depends on `std` + `sql_parse`
//! (AST) + `sql_scope` (row scopes) + `sql_value`/`vec_codec` (data) —
//! never on a database or transaction — so every semantic rule here is
//! unit-testable without opening a DB. The executor qualifies these as
//! `eval_mod.*`.

const std = @import("std");
const parse = @import("sql_parse.zig");
const scope_mod = @import("sql_scope.zig");
const sql_value = @import("sql_value.zig");
const vec_codec = @import("../vec/vec_codec.zig");

const Value = sql_value.Value;
const Scope = scope_mod.Scope;

/// evalWhere: reduce an expression to a definite boolean for filtering.
/// NULL/unknown predicates become false (WHERE semantics), so a row is kept
/// only when the predicate is definitely true. `gpa` owns temporaries and
/// `scope` supplies row bindings; type/overflow errors propagate.
pub fn evalWhere(gpa: std.mem.Allocator, e: *parse.Expr, scope: *const Scope) !bool {
    var v = try evalExpr(gpa, e, scope);
    defer v.deinit(gpa);
    return (try toBool(&v)) orelse false;
}

/// Truthiness for WHERE: integers/reals (0=false), null=unknown.
/// Text/blob/vec conditions are rejected (silent coercion is a bug farm).
pub fn toBool(v: *const Value) !?bool {
    return switch (v.*) {
        .null => null,
        .integer => |x| x != 0,
        .real => |x| x != 0,
        .text, .blob, .vec => error.TypeMismatch,
    };
}

/// evalExpr: evaluate an AST expression to an owned Value.
/// Pure over `scope` (no DB/txn), so every semantic rule is unit-testable.
/// Callers own the returned value; errors propagate type/arity/overflow.
pub fn evalExpr(gpa: std.mem.Allocator, e: *parse.Expr, scope: *const Scope) anyerror!Value {
    switch (e.*) {
        .literal => |*lit| return valueFromLiteral(gpa, lit),
        .column => |*c| return scope_mod.resolveCol(gpa, scope, c.table, c.name),
        .star, .table_star => return error.UnexpectedStar,
        .unary => |*u| {
            var v = try evalExpr(gpa, u.e, scope);
            defer v.deinit(gpa);
            switch (u.op) {
                .not => {
                    const b = try toBool(&v);
                    if (b == null) return .null;
                    return .{ .integer = if (b.?) 0 else 1 };
                },
                .neg => switch (v) {
                    .integer => |x| return .{ .integer = try std.math.negate(x) },
                    .real => |x| return .{ .real = -x },
                    .null => return .null,
                    else => return error.TypeMismatch,
                },
            }
        },
        .binary => |*b| return evalBinary(gpa, b.op, b.l, b.r, scope),
        .is_null => |inner| {
            var v = try evalExpr(gpa, inner, scope);
            defer v.deinit(gpa);
            return .{ .integer = if (v == .null) 1 else 0 };
        },
        .is_not_null => |inner| {
            var v = try evalExpr(gpa, inner, scope);
            defer v.deinit(gpa);
            return .{ .integer = if (v == .null) 0 else 1 };
        },
        .between => |*bw| {
            var v = try evalExpr(gpa, bw.e, scope);
            defer v.deinit(gpa);
            var lo = try evalExpr(gpa, bw.lo, scope);
            defer lo.deinit(gpa);
            var hi = try evalExpr(gpa, bw.hi, scope);
            defer hi.deinit(gpa);
            const ge = try cmpValues(&v, &lo, .gte);
            const le = try cmpValues(&v, &hi, .lte);
            const r = and3(ge, le);
            if (r == null) return .null;
            return .{ .integer = if (r.? != bw.not) 1 else 0 };
        },
        .in_list => |*il| return evalIn(gpa, il.e, il.list, il.not, scope),
        .func => |*f| return evalFunc(gpa, f.name, f.args, scope),
        .agg => return error.UnexpectedAggregate,
    }
}

/// and3: three-valued AND over nullable booleans (Postgres truth table).
/// False short-circuits; null stays unknown until a definite false appears.
pub fn and3(a: ?bool, b: ?bool) ?bool {
    if (a != null and !a.?) return false;
    if (b != null and !b.?) return false;
    if (a == null or b == null) return null;
    return true;
}

/// or3: three-valued OR over nullable booleans (Postgres truth table).
/// True short-circuits; null stays unknown until a definite true appears.
pub fn or3(a: ?bool, b: ?bool) ?bool {
    if (a != null and a.?) return true;
    if (b != null and b.?) return true;
    if (a == null or b == null) return null;
    return false;
}

/// evalBinary: evaluate a binary operator (logic, arithmetic, comparison,
/// LIKE, concatenation). Both sides are evaluated (pure, no side effects)
/// and either side's error surfaces deterministically.
pub fn evalBinary(gpa: std.mem.Allocator, op: parse.BinOp, l: *parse.Expr, r: *parse.Expr, scope: *const Scope) !Value {
    // Both sides are pure (no side effects): evaluate both, then combine.
    // Errors (e.g. TypeMismatch) surface from either side deterministically.
    if (op == .and_op or op == .or_op) {
        var lv = try evalExpr(gpa, l, scope);
        defer lv.deinit(gpa);
        var rv = try evalExpr(gpa, r, scope);
        defer rv.deinit(gpa);
        const out = if (op == .and_op) and3(try toBool(&lv), try toBool(&rv)) else or3(try toBool(&lv), try toBool(&rv));
        if (out == null) return .null;
        return .{ .integer = if (out.?) 1 else 0 };
    }
    var lv = try evalExpr(gpa, l, scope);
    defer lv.deinit(gpa);
    var rv = try evalExpr(gpa, r, scope);
    defer rv.deinit(gpa);
    switch (op) {
        .add, .sub, .mul, .div, .mod => return evalArith(op, &lv, &rv),
        .concat => {
            if (lv == .null or rv == .null) return .null;
            if (lv != .text or rv != .text) return error.TypeMismatch;
            var out: std.ArrayList(u8) = .empty;
            errdefer out.deinit(gpa);
            try out.appendSlice(gpa, lv.text);
            try out.appendSlice(gpa, rv.text);
            return .{ .text = try out.toOwnedSlice(gpa) };
        },
        .eq, .neq, .lt, .lte, .gt, .gte => {
            const b = try cmpValues(&lv, &rv, op);
            if (b == null) return .null;
            return .{ .integer = if (b.?) 1 else 0 };
        },
        .like, .not_like => {
            if (lv == .null or rv == .null) return .null;
            if (lv != .text or rv != .text) return error.TypeMismatch;
            const m = likeMatch(lv.text, rv.text);
            return .{ .integer = if ((op == .like) == m) 1 else 0 };
        },
        else => return error.UnsupportedOperator,
    }
}

/// Comparison with three-valued result: null in -> null. int/real mix
/// numerically; identical types natively; anything else is TypeMismatch.
pub fn cmpValues(a: *const Value, b: *const Value, op: parse.BinOp) !?bool {
    if (a.* == .null or b.* == .null) return null;
    const ord: std.math.Order = blk: {
        if (a.* == .integer and b.* == .integer) {
            break :blk std.math.order(a.integer, b.integer);
        }
        if ((a.* == .integer or a.* == .real) and (b.* == .integer or b.* == .real)) {
            const x: f64 = if (a.* == .integer) @floatFromInt(a.integer) else a.real;
            const y: f64 = if (b.* == .integer) @floatFromInt(b.integer) else b.real;
            break :blk std.math.order(x, y);
        }
        if (a.* == .text and b.* == .text) break :blk std.mem.order(u8, a.text, b.text);
        if (a.* == .blob and b.* == .blob) break :blk std.mem.order(u8, a.blob, b.blob);
        return error.TypeMismatch;
    };
    return switch (op) {
        .eq => ord == .eq,
        .neq => ord != .eq,
        .lt => ord == .lt,
        .lte => ord == .lt or ord == .eq,
        .gt => ord == .gt,
        .gte => ord == .gt or ord == .eq,
        else => error.UnsupportedOperator,
    };
}

/// ORDER BY / DISTINCT total order: null sorts first on ASC (SQLite
/// convention; DESC reverses at the sort site).
pub fn compareValues(a: *const Value, b: *const Value) std.math.Order {
    if (a.* == .null and b.* == .null) return .eq;
    if (a.* == .null) return .lt;
    if (b.* == .null) return .gt;
    if (a.* == .integer and b.* == .integer) return std.math.order(a.integer, b.integer);
    if ((a.* == .integer or a.* == .real) and (b.* == .integer or b.* == .real)) {
        const x: f64 = if (a.* == .integer) @floatFromInt(a.integer) else a.real;
        const y: f64 = if (b.* == .integer) @floatFromInt(b.integer) else b.real;
        return std.math.order(x, y);
    }
    if (a.* == .text and b.* == .text) return std.mem.order(u8, a.text, b.text);
    if (a.* == .blob and b.* == .blob) return std.mem.order(u8, a.blob, b.blob);
    // Deterministic byte order (GROUP BY / DISTINCT need totality, not
    // meaning); cross-type falls through to typeRank below.
    if (a.* == .vec and b.* == .vec) return std.mem.order(u8, a.vec, b.vec);
    return std.math.order(typeRank(a), typeRank(b));
}

/// typeRank: total-order type rank used as the cross-type fallback in
/// compareValues, so GROUP BY/DISTINCT always have a deterministic order.
pub fn typeRank(v: *const Value) u8 {
    return switch (v.*) {
        .null => 0,
        .integer, .real => 1,
        .text => 2,
        .blob => 3,
        .vec => 4,
    };
}

/// evalArith: evaluate arithmetic with integer overflow/division-by-zero as
/// errors (not NULL) and int/real promotion to real when either side is real.
pub fn evalArith(op: parse.BinOp, a: *const Value, b: *const Value) !Value {
    if (a.* == .null or b.* == .null) return .null;
    if (a.* != .real and b.* != .real) {
        if (a.* != .integer or b.* != .integer) return error.TypeMismatch;
        const x = a.integer;
        const y = b.integer;
        return switch (op) {
            .add => .{ .integer = try std.math.add(i64, x, y) },
            .sub => .{ .integer = try std.math.sub(i64, x, y) },
            .mul => .{ .integer = try std.math.mul(i64, x, y) },
            .div => {
                if (y == 0) return error.DivisionByZero;
                if (x == std.math.minInt(i64) and y == -1) return error.NumericOverflow;
                return .{ .integer = @divTrunc(x, y) };
            },
            .mod => {
                if (y == 0) return error.DivisionByZero;
                if (x == std.math.minInt(i64) and y == -1) return error.NumericOverflow;
                return .{ .integer = @mod(x, y) };
            },
            else => error.UnsupportedOperator,
        };
    }
    const x: f64 = switch (a.*) {
        .integer => |v| @floatFromInt(v),
        .real => |v| v,
        else => return error.TypeMismatch,
    };
    const y: f64 = switch (b.*) {
        .integer => |v| @floatFromInt(v),
        .real => |v| v,
        else => return error.TypeMismatch,
    };
    return switch (op) {
        .add => .{ .real = x + y },
        .sub => .{ .real = x - y },
        .mul => .{ .real = x * y },
        .div => {
            if (y == 0) return error.DivisionByZero;
            return .{ .real = x / y };
        },
        .mod => error.TypeMismatch,
        else => error.UnsupportedOperator,
    };
}

/// SQL LIKE: `%` any run, `_` one byte. No ESCAPE clause (documented).
pub fn likeMatch(s: []const u8, pat: []const u8) bool {
    var si: usize = 0;
    var pi: usize = 0;
    var star: ?usize = null;
    var match: usize = 0;
    while (si < s.len) {
        if (pi < pat.len and (pat[pi] == '_' or pat[pi] == s[si])) {
            si += 1;
            pi += 1;
        } else if (pi < pat.len and pat[pi] == '%') {
            star = pi;
            match = si;
            pi += 1;
        } else if (star != null) {
            pi = star.? + 1;
            match += 1;
            si = match;
        } else return false;
    }
    while (pi < pat.len and pat[pi] == '%') pi += 1;
    return pi == pat.len;
}

/// evalIn: evaluate `x IN (...)` / `NOT IN` with three-valued semantics.
/// A definite equality wins; otherwise NULL if any operand was NULL, else false.
pub fn evalIn(
    gpa: std.mem.Allocator,
    e: *parse.Expr,
    list: []*parse.Expr,
    not: bool,
    scope: *const Scope,
) !Value {
    var v = try evalExpr(gpa, e, scope);
    defer v.deinit(gpa);
    var null_seen = (v == .null);
    for (list) |item| {
        var iv = try evalExpr(gpa, item, scope);
        defer iv.deinit(gpa);
        if (iv == .null) {
            null_seen = true;
            continue;
        }
        if (v == .null) continue;
        const eq = try cmpValues(&v, &iv, .eq);
        if (eq != null and eq.?) {
            return .{ .integer = if (not) 0 else 1 };
        }
    }
    // No definite match: null if any unknown participated (`2 IN (1,
    // NULL)` is NULL, not false), else the opposite verdict.
    if (null_seen) return .null;
    return .{ .integer = if (not) 1 else 0 };
}

/// evalFunc: evaluate a function-call expression by evaluating args first,
/// then dispatching to evalScalarFunc. Arg lifetimes are owned internally.
pub fn evalFunc(gpa: std.mem.Allocator, name: []const u8, args: []*parse.Expr, scope: *const Scope) !Value {
    var evaled: std.ArrayList(Value) = .empty;
    defer {
        for (evaled.items) |*v| v.deinit(gpa);
        evaled.deinit(gpa);
    }
    for (args) |a| try evaled.append(gpa, try evalExpr(gpa, a, scope));
    return evalScalarFunc(gpa, name, evaled.items);
}

/// Pure scalar functions over evaluated args (shared by row and group
/// evaluation so semantics cannot drift between the two paths).
pub fn evalScalarFunc(gpa: std.mem.Allocator, name: []const u8, items: []Value) !Value {
    if (std.ascii.eqlIgnoreCase(name, "coalesce")) {
        if (items.len == 0) return error.ArityMismatch;
        for (items) |*v| {
            if (v.* != .null) return v.clone(gpa);
        }
        return .null;
    }
    if (std.ascii.eqlIgnoreCase(name, "length")) {
        if (items.len != 1) return error.ArityMismatch;
        return switch (items[0]) {
            .null => .null,
            .text => |s| .{ .integer = @intCast(s.len) },
            .blob => |s| .{ .integer = @intCast(s.len) },
            else => error.TypeMismatch,
        };
    }
    if (std.ascii.eqlIgnoreCase(name, "upper") or std.ascii.eqlIgnoreCase(name, "lower")) {
        if (items.len != 1) return error.ArityMismatch;
        if (items[0] == .null) return .null;
        if (items[0] != .text) return error.TypeMismatch;
        const lower = std.ascii.eqlIgnoreCase(name, "lower");
        const out = try gpa.dupe(u8, items[0].text);
        errdefer gpa.free(out);
        for (out) |*c| c.* = if (lower) std.ascii.toLower(c.*) else std.ascii.toUpper(c.*);
        return .{ .text = out };
    }
    if (std.ascii.eqlIgnoreCase(name, "abs")) {
        if (items.len != 1) return error.ArityMismatch;
        return switch (items[0]) {
            .null => .null,
            .integer => |x| .{ .integer = if (x < 0) try std.math.negate(x) else x },
            .real => |x| .{ .real = @abs(x) },
            else => error.TypeMismatch,
        };
    }
    // Vector distances: l2_distance / cosine_distance / inner_product.
    // Operands are vec values or '[..]' text literals (parsed here, so
    // queries can inline the probe vector); NULL propagates; dim mismatch,
    // garbage bytes and zero-norm cosine all fail loudly. All three are
    // distances (smaller = closer), so ORDER BY ASC is uniform. Note
    // l2_distance is the true Euclidean distance (sqrt); the codec's l2sq
    // is monotone-equivalent and used internally where sqrt is waste.
    if (vecDistanceFunc(name)) |metric| {
        if (items.len != 2) return error.ArityMismatch;
        if (items[0] == .null or items[1] == .null) return .null;
        const a = try vecOperand(gpa, &items[0], null);
        defer gpa.free(a);
        const ad = try vec_codec.decode(a);
        const b = try vecOperand(gpa, &items[1], ad.dims);
        defer gpa.free(b);
        const d = try metric.distance(a, b);
        return .{ .real = if (metric == .l2) @sqrt(d) else d };
    }
    return error.UnknownFunction;
}

/// Map a function name to its vector metric, or null when unrelated.
pub fn vecDistanceFunc(name: []const u8) ?vec_codec.Metric {
    if (std.ascii.eqlIgnoreCase(name, "l2_distance") or std.ascii.eqlIgnoreCase(name, "l2sq_distance")) return .l2;
    if (std.ascii.eqlIgnoreCase(name, "cosine_distance")) return .cosine;
    if (std.ascii.eqlIgnoreCase(name, "inner_product") or std.ascii.eqlIgnoreCase(name, "dot_product")) return .ip;
    return null;
}

/// Coerce one distance operand to owned canonical bytes: vec passes
/// through (re-validated), text is parsed (dims checked against the peer
/// when known), anything else is a loud TypeMismatch.
pub fn vecOperand(gpa: std.mem.Allocator, v: *const Value, expect_dims: ?u16) ![]u8 {
    switch (v.*) {
        .vec => |s| {
            const d = try vec_codec.decode(s);
            if (expect_dims) |ed| {
                if (d.dims != ed) return error.DimensionMismatch;
            }
            return gpa.dupe(u8, s);
        },
        .text => |s| return vec_codec.parseText(gpa, s, expect_dims),
        else => return error.TypeMismatch,
    }
}

/// valueFromLiteral: convert a parsed literal to an owned runtime Value
/// (text/blob payloads are duplicated into `gpa`-owned memory).
pub fn valueFromLiteral(gpa: std.mem.Allocator, lit: *const parse.Literal) !Value {
    return switch (lit.*) {
        .null => .null,
        .integer => |v| .{ .integer = v },
        .real => |v| .{ .real = v },
        .text => |s| .{ .text = try gpa.dupe(u8, s) },
        .blob => |s| .{ .blob = try gpa.dupe(u8, s) },
    };
}

test "three-valued logic truth tables" {
    try std.testing.expectEqual(@as(?bool, true), and3(true, true));
    try std.testing.expectEqual(@as(?bool, false), and3(false, null));
    try std.testing.expectEqual(@as(?bool, null), and3(true, null));
    try std.testing.expectEqual(@as(?bool, true), or3(false, true));
    try std.testing.expectEqual(@as(?bool, true), or3(true, null));
    try std.testing.expectEqual(@as(?bool, null), or3(false, null));
    const gpa = std.testing.allocator;
    var t = Value{ .integer = 1 };
    defer t.deinit(gpa);
    var z = Value{ .integer = 0 };
    defer z.deinit(gpa);
    var n: Value = .null;
    defer n.deinit(gpa);
    try std.testing.expectEqual(@as(?bool, true), try toBool(&t));
    try std.testing.expectEqual(@as(?bool, false), try toBool(&z));
    try std.testing.expect(try toBool(&n) == null);
}

test "scalar functions without a database" {
    const gpa = std.testing.allocator;
    var hello = Value{ .text = try gpa.dupe(u8, "hello") };
    defer hello.deinit(gpa);
    var up = try evalScalarFunc(gpa, "upper", @constCast(&[_]Value{hello}));
    defer up.deinit(gpa);
    try std.testing.expectEqualStrings("HELLO", up.text);
    var num = Value{ .integer = 41 };
    defer num.deinit(gpa);
    var plus = try evalScalarFunc(gpa, "abs", @constCast(&[_]Value{num}));
    defer plus.deinit(gpa);
    try std.testing.expectEqual(@as(i64, 41), plus.integer);
    try std.testing.expectError(error.ArityMismatch, evalScalarFunc(gpa, "abs", &.{}));
    try std.testing.expectError(error.UnknownFunction, evalScalarFunc(gpa, "frobnicate", &.{}));
}

test "like matching basics" {
    try std.testing.expect(likeMatch("abc", "a%"));
    try std.testing.expect(!likeMatch("abc", "a_d"));
    try std.testing.expect(likeMatch("abc", "%"));
    try std.testing.expect(likeMatch("", "%"));
    try std.testing.expect(!likeMatch("", "_"));
}
