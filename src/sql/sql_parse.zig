//! SQL parser: token stream -> AST (recursive descent + precedence chain).
//!
//! Supported grammar (deliberate subset, everything else is a parse error):
//! * `CREATE TABLE [IF NOT EXISTS] t (col TYPE [PRIMARY KEY] [NOT NULL|NULL]
//!   [DEFAULT lit], ... [, PRIMARY KEY (col)])`
//! * `DROP TABLE [IF EXISTS] t`
//! * `INSERT INTO t [(cols)] VALUES (...), ...` | `INSERT INTO t [(cols)] SELECT ...`
//! * `UPDATE t [[AS] a] SET c = e, ... [WHERE e]`
//! * `DELETE FROM t [[AS] a] [WHERE e]`
//! * `SELECT [DISTINCT] items FROM t [[AS] a] ([INNER] JOIN t2 [[AS] b] ON e)*
//!   [, ...] [WHERE e] [GROUP BY e, ...] [HAVING e]
//!   [ORDER BY e [ASC|DESC], ...] [LIMIT n [OFFSET m | , m]]`
//!
//! All AST memory comes from one arena (`Parsed.arena`): a single `deinit`
//! frees the whole tree. The executor copies anything it persists.

const std = @import("std");
const lex = @import("sql_lex.zig");
const vec_codec = @import("../vec/vec_codec.zig");
const vec_index = @import("../vec/vec_index.zig");

pub const ParseError = error{
    UnexpectedToken,
    UnexpectedEof,
    BadLiteral,
    EmptyStatement,
    OutOfMemory,
};

/// Full parser error set (explicit annotation breaks the parseOr <->
/// parsePrimary inference cycle from parenthesized expressions).
pub const Error = ParseError || lex.LexError;

/// Column storage types (with common synonyms folded at parse time).
pub const ColType = enum {
    integer,
    real,
    text,
    blob,
    vector,
};

/// Literal value (owned text/blob live in the parse arena).
pub const Literal = union(enum) {
    null,
    integer: i64,
    real: f64,
    text: []u8,
    blob: []u8,
};

/// Column definition (owned name/default live in the parse arena).
pub const ColDef = struct {
    name: []u8,
    ctype: ColType,
    /// Vector dimensions (>0 iff `ctype == .vector`).
    vec_dims: u16 = 0,
    not_null: bool,
    pk: bool,
    default: ?Literal,
};

pub const BinOp = enum {
    add,
    sub,
    mul,
    div,
    mod,
    concat,
    eq,
    neq,
    lt,
    lte,
    gt,
    gte,
    and_op,
    or_op,
    like,
    not_like,
};

pub const UnOp = enum {
    neg,
    not,
};

pub const AggFunc = enum {
    count,
    sum,
    min,
    max,
    avg,
};

/// Expression node (arena-owned; children are arena pointers).
pub const Expr = union(enum) {
    literal: Literal,
    column: ColumnRef,
    star,
    table_star: []u8,
    unary: struct {
        op: UnOp,
        e: *Expr,
    },
    binary: struct {
        op: BinOp,
        l: *Expr,
        r: *Expr,
    },
    is_null: *Expr,
    is_not_null: *Expr,
    between: struct {
        e: *Expr,
        lo: *Expr,
        hi: *Expr,
        not: bool,
    },
    in_list: struct {
        e: *Expr,
        list: []*Expr,
        not: bool,
    },
    func: struct {
        name: []u8,
        args: []*Expr,
    },
    agg: AggExpr,
};

/// Aggregate call: `COUNT(*)` has arg=null + star=true; others one arg.
pub const AggExpr = struct {
    func: AggFunc,
    arg: ?*Expr, // null iff COUNT(*)
    star: bool,
};

/// Possibly-qualified column reference (owned parts live in the arena).
pub const ColumnRef = struct {
    table: ?[]u8,
    name: []u8,
};

pub const SelectItem = union(enum) {
    star,
    table_star: []u8,
    expr: struct {
        e: *Expr,
        alias: ?[]u8,
    },
};

pub const Join = struct {
    table: []u8,
    alias: ?[]u8,
    on: *Expr,
};

pub const TableRef = struct {
    table: []u8,
    alias: ?[]u8,
    joins: []Join,
};

pub const OrderItem = struct {
    e: *Expr,
    desc: bool,
};

/// Full SELECT (also used as INSERT..SELECT source).
pub const Select = struct {
    distinct: bool,
    items: []SelectItem,
    from: []TableRef,
    where_clause: ?*Expr,
    group_by: []*Expr,
    having: ?*Expr,
    order_by: []OrderItem,
    limit: ?i64,
    offset: ?i64,
    for_update: bool,
};

pub const CreateTable = struct {
    name: []u8,
    cols: []ColDef,
    if_not_exists: bool,
};

pub const Insert = struct {
    table: []u8,
    cols: ?[][]u8,
    rows: [][]*Expr,
    select: ?*Select,
};

pub const Update = struct {
    table: []u8,
    alias: ?[]u8,
    sets: []SetClause,
    where_clause: ?*Expr,
};

pub const SetClause = struct {
    col: []u8,
    e: *Expr,
};

pub const Delete = struct {
    table: []u8,
    alias: ?[]u8,
    where_clause: ?*Expr,
};

pub const DropTable = struct {
    name: []u8,
    if_exists: bool,
};

pub const CreateIndex = struct {
    unique: bool,
    name: []u8,
    table: []u8,
    cols: [][]u8,
    if_not_exists: bool,
};

pub const DropIndex = struct {
    name: []u8,
    if_exists: bool,
};

/// EXPLAIN target: planned SELECT plus whether to actually execute it.
pub const Explain = struct {
    sel: *Select,
    analyze: bool,
};

/// IVF vector index definition (single vector column; never unique).
pub const CreateVectorIndex = struct {
    name: []u8,
    table: []u8,
    col: []u8,
    lists: u32,
    nprobe: u32,
    metric: vec_codec.Metric,
    quant: vec_codec.Quant,
    if_not_exists: bool,
};

pub const Stmt = union(enum) {
    create_table: CreateTable,
    drop_table: DropTable,
    begin,
    commit,
    rollback,
    savepoint: []u8,
    rollback_to: []u8,
    release_sp: []u8,
    create_index: CreateIndex,
    drop_index: DropIndex,
    create_vector_index: CreateVectorIndex,
    reindex: Reindex,
    explain: Explain,
    insert: Insert,
    update: Update,
    delete: Delete,
    select: Select,
};

/// One parsed statement; `deinit` frees the entire AST arena.
pub const Parsed = struct {
    arena: std.heap.ArenaAllocator,
    stmt: Stmt,

    /// Release the entire AST arena in one shot; after this `self` is
    /// undefined and must not be used. Keeping one arena per statement
    /// makes parse cleanup O(1) and avoids partial frees on error paths.
    pub fn deinit(self: *Parsed) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

const Parser = struct {
    al: std.mem.Allocator, // parse arena
    toks: []const lex.Token,
    pos: usize,

    fn peek(self: *Parser) lex.Token {
        return self.toks[self.pos];
    }

    fn next(self: *Parser) lex.Token {
        const t = self.toks[self.pos];
        if (t.kind != .eof) self.pos += 1;
        return t;
    }

    fn at(self: *Parser, k: lex.Kind) bool {
        return self.peek().kind == k;
    }

    fn eat(self: *Parser, k: lex.Kind) bool {
        if (self.at(k)) {
            self.pos += 1;
            return true;
        }
        return false;
    }

    fn expect(self: *Parser, k: lex.Kind) !lex.Token {
        if (self.peek().kind == .eof) return ParseError.UnexpectedEof;
        if (self.peek().kind != k) return ParseError.UnexpectedToken;
        return self.next();
    }

    fn dupe(self: *Parser, s: []const u8) ![]u8 {
        return self.al.dupe(u8, s);
    }

    fn box(self: *Parser, e: Expr) !*Expr {
        const p = try self.al.create(Expr);
        p.* = e;
        return p;
    }

    /// Bare identifier (keywords rejected: use quotes for weird names).
    fn parseIdent(self: *Parser) ![]u8 {
        const t = try self.expect(.ident);
        return self.dupe(t.span);
    }

    /// Optional `AS alias` or bare alias (ident token only).
    fn parseOptAlias(self: *Parser) !?[]u8 {
        if (self.eat(.kw_as)) return try self.parseIdent();
        if (self.at(.ident)) return try self.dupe(self.next().span);
        return null;
    }
};

/// Parse one statement from `sql` (trailing `;` allowed, nothing after).
pub fn parse(gpa: std.mem.Allocator, sql: []const u8) !Parsed {
    var toks: std.ArrayList(lex.Token) = .empty;
    defer toks.deinit(gpa);
    try lex.lex(gpa, sql, &toks);
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    var p = Parser{ .al = arena.allocator(), .toks = toks.items, .pos = 0 };
    if (p.at(.eof) or p.at(.semicolon)) return ParseError.EmptyStatement;
    const stmt = try parseStmt(&p);
    _ = p.eat(.semicolon);
    if (!p.at(.eof)) return ParseError.UnexpectedToken;
    return .{ .arena = arena, .stmt = stmt };
}

/// Parse one statement, leaving trailing tokens (for `;`-separated scripts).
pub fn parseOne(gpa: std.mem.Allocator, toks: []const lex.Token, pos: *usize) !Parsed {
    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    var p = Parser{ .al = arena.allocator(), .toks = toks, .pos = pos.* };
    if (p.at(.eof)) return ParseError.EmptyStatement;
    const stmt = try parseStmt(&p);
    pos.* = p.pos;
    return .{ .arena = arena, .stmt = stmt };
}

fn parseStmt(p: *Parser) !Stmt {
    const t = p.peek();
    return switch (t.kind) {
        .kw_create => blk: {
            // CREATE [UNIQUE] INDEX ... vs CREATE TABLE ...
            if (p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_unique) {
                _ = p.next();
                _ = p.next();
                break :blk .{ .create_index = try parseCreateIndex(p, true) };
            }
            if (p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_index) {
                _ = p.next();
                break :blk .{ .create_index = try parseCreateIndex(p, false) };
            }
            // CREATE VECTOR INDEX ... (both contextual idents, no keywords).
            if (p.pos + 2 < p.toks.len and p.toks[p.pos + 1].kind == .ident and
                !p.toks[p.pos + 1].quoted and std.ascii.eqlIgnoreCase(p.toks[p.pos + 1].span, "vector") and
                p.toks[p.pos + 2].kind == .kw_index)
            {
                _ = p.next();
                break :blk .{ .create_vector_index = try parseCreateVectorIndex(p) };
            }
            break :blk .{ .create_table = try parseCreateTable(p) };
        },
        .kw_drop => blk: {
            if (p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_index) {
                break :blk .{ .drop_index = try parseDropIndex(p) };
            }
            break :blk .{ .drop_table = try parseDropTable(p) };
        },
        .kw_insert => .{ .insert = try parseInsert(p) },
        .kw_update => .{ .update = try parseUpdate(p) },
        .kw_delete => .{ .delete = try parseDelete(p) },
        .kw_begin => {
            _ = p.next();
            _ = p.eat(.kw_transaction); // optional TRANSACTION
            return .begin;
        },
        .kw_commit => {
            _ = p.next();
            _ = p.eat(.kw_transaction);
            return .commit;
        },
        .kw_rollback => {
            _ = p.next();
            if (p.peek().kind == .ident and std.ascii.eqlIgnoreCase(p.peek().span, "to")) {
                _ = p.next();
                return .{ .rollback_to = try p.parseIdent() };
            }
            _ = p.eat(.kw_transaction);
            return .rollback;
        },
        .kw_savepoint => {
            _ = p.next();
            return .{ .savepoint = try p.parseIdent() };
        },
        .kw_explain => {
            _ = p.next();
            // Optional contextual ANALYZE (not a keyword: `EXPLAIN ANALYZE
            // SELECT ...` executes the query and reports actuals).
            var analyze = false;
            if (p.peek().kind == .ident and !p.peek().quoted and std.ascii.eqlIgnoreCase(p.peek().span, "analyze")) {
                _ = p.next();
                analyze = true;
            }
            const s = try parseSelect(p);
            const sp = try p.al.create(Select);
            sp.* = s;
            return .{ .explain = .{ .sel = sp, .analyze = analyze } };
        },
        .kw_release => {
            _ = p.next();
            // Optional SAVEPOINT keyword (Postgres-compatible).
            if (p.peek().kind == .kw_savepoint) _ = p.next();
            return .{ .release_sp = try p.parseIdent() };
        },
        .kw_select, .lparen => .{ .select = try parseSelect(p) },
        // REINDEX is a contextual keyword (plain ident): `REINDEX INDEX name`.
        .ident => blk: {
            if (!std.ascii.eqlIgnoreCase(t.span, "reindex")) break :blk ParseError.UnexpectedToken;
            _ = p.next();
            break :blk .{ .reindex = try parseReindex(p) };
        },
        else => ParseError.UnexpectedToken,
    };
}

/// Parsed column type plus vector dimensions (0 unless vector).
pub const ParsedColType = struct {
    ctype: ColType,
    vec_dims: u16 = 0,
};

fn parseColType(p: *Parser) !ParsedColType {
    const t = try p.expect(.ident);
    if (std.ascii.eqlIgnoreCase(t.span, "integer") or std.ascii.eqlIgnoreCase(t.span, "int")) return .{ .ctype = .integer };
    if (std.ascii.eqlIgnoreCase(t.span, "real") or std.ascii.eqlIgnoreCase(t.span, "float") or
        std.ascii.eqlIgnoreCase(t.span, "double")) return .{ .ctype = .real };
    if (std.ascii.eqlIgnoreCase(t.span, "text") or std.ascii.eqlIgnoreCase(t.span, "varchar") or
        std.ascii.eqlIgnoreCase(t.span, "char") or std.ascii.eqlIgnoreCase(t.span, "string")) return .{ .ctype = .text };
    if (std.ascii.eqlIgnoreCase(t.span, "blob")) return .{ .ctype = .blob };
    if (std.ascii.eqlIgnoreCase(t.span, "vector")) {
        // VECTOR(n): dimensions are mandatory and range-checked here so a
        // bare VECTOR or VECTOR(0) fails at parse time, loudly.
        _ = try p.expect(.lparen);
        const dt = try p.expect(.integer);
        const dims = std.fmt.parseInt(u32, dt.span, 10) catch return ParseError.BadLiteral;
        _ = try p.expect(.rparen);
        if (dims == 0 or dims > vec_codec.max_dims) return ParseError.BadLiteral;
        return .{ .ctype = .vector, .vec_dims = @intCast(dims) };
    }
    return ParseError.UnexpectedToken;
}

fn parseLiteral(p: *Parser) !Literal {
    const t = p.next();
    return switch (t.kind) {
        .kw_null => .null,
        .integer => .{ .integer = std.fmt.parseInt(i64, t.span, 10) catch return ParseError.BadLiteral },
        .real => .{ .real = std.fmt.parseFloat(f64, t.span) catch return ParseError.BadLiteral },
        .text => .{ .text = try lex.unescapeText(p.al, t.span) },
        .blob => .{ .blob = try lex.decodeBlob(p.al, t.span) },
        else => ParseError.UnexpectedToken,
    };
}

fn isLiteralStart(k: lex.Kind) bool {
    return k == .kw_null or k == .integer or k == .real or k == .text or k == .blob;
}

fn parseCreateIndex(p: *Parser, unique: bool) !CreateIndex {
    // CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (cols).
    // (Dispatcher already consumed CREATE [+ UNIQUE].)
    _ = try p.expect(.kw_index);
    var ine = false;
    if (p.peek().kind == .ident and !p.peek().quoted and std.ascii.eqlIgnoreCase(p.peek().span, "if")) {
        _ = p.next();
        _ = try p.expect(.kw_not);
        const ex = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(ex.span, "exists")) return ParseError.UnexpectedToken;
        ine = true;
    }
    const name = try p.parseIdent();
    // ON is a keyword (JOIN ... ON); accept it directly.
    if (!p.eat(.kw_on)) {
        const on = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(on.span, "on")) return ParseError.UnexpectedToken;
    }
    const table = try p.parseIdent();
    _ = try p.expect(.lparen);
    var cols: std.ArrayList([]u8) = .empty;
    errdefer cols.deinit(p.al);
    while (true) {
        try cols.append(p.al, try p.parseIdent());
        if (!p.eat(.comma)) break;
    }
    _ = try p.expect(.rparen);
    if (cols.items.len == 0 or cols.items.len > 32) return ParseError.UnexpectedToken;
    // Duplicate columns rejected (ambiguous prefix semantics).
    var a: usize = 0;
    while (a < cols.items.len) : (a += 1) {
        var b2: usize = a + 1;
        while (b2 < cols.items.len) : (b2 += 1) {
            if (std.mem.eql(u8, cols.items[a], cols.items[b2])) return ParseError.UnexpectedToken;
        }
    }
    return .{
        .unique = unique,
        .name = name,
        .table = table,
        .cols = try cols.toOwnedSlice(p.al),
        .if_not_exists = ine,
    };
}

/// Eat a contextual (unquoted ident) keyword, case-insensitively.
fn eatWord(p: *Parser, word: []const u8) bool {
    const t = p.peek();
    if (t.kind != .ident or t.quoted) return false;
    if (!std.ascii.eqlIgnoreCase(t.span, word)) return false;
    _ = p.next();
    return true;
}

fn parseCreateVectorIndex(p: *Parser) !CreateVectorIndex {
    // CREATE VECTOR INDEX [IF NOT EXISTS] name ON table (col)
    //   [LISTS n] [METRIC name] [NPROBE k]
    // (Dispatcher already consumed CREATE; VECTOR/INDEX are contextual.)
    if (!eatWord(p, "vector")) return ParseError.UnexpectedToken;
    _ = try p.expect(.kw_index);
    var ine = false;
    if (eatWord(p, "if")) {
        _ = try p.expect(.kw_not);
        const ex = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(ex.span, "exists")) return ParseError.UnexpectedToken;
        ine = true;
    }
    const name = try p.parseIdent();
    if (!p.eat(.kw_on)) {
        const on = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(on.span, "on")) return ParseError.UnexpectedToken;
    }
    const table = try p.parseIdent();
    _ = try p.expect(.lparen);
    const col = try p.parseIdent();
    _ = try p.expect(.rparen);
    // Single vector column only (multi-column similarity is out of scope).
    var lists: u32 = 8;
    var nprobe: ?u32 = null;
    var metric: vec_codec.Metric = .l2;
    var quant: vec_codec.Quant = .none;
    var seen_lists = false;
    var seen_metric = false;
    var seen_nprobe = false;
    var seen_quant = false;
    while (true) {
        if (eatWord(p, "lists")) {
            if (seen_lists) return ParseError.UnexpectedToken;
            seen_lists = true;
            const t = try p.expect(.integer);
            const n = std.fmt.parseInt(u32, t.span, 10) catch return ParseError.BadLiteral;
            if (n == 0 or n > vec_index.max_lists) return ParseError.BadLiteral;
            lists = n;
        } else if (eatWord(p, "metric")) {
            if (seen_metric) return ParseError.UnexpectedToken;
            seen_metric = true;
            const t = try p.expect(.ident);
            metric = vec_codec.Metric.parse(t.span) orelse return ParseError.BadLiteral;
        } else if (eatWord(p, "nprobe")) {
            if (seen_nprobe) return ParseError.UnexpectedToken;
            seen_nprobe = true;
            const t = try p.expect(.integer);
            nprobe = std.fmt.parseInt(u32, t.span, 10) catch return ParseError.BadLiteral;
        } else if (eatWord(p, "quantize")) {
            if (seen_quant) return ParseError.UnexpectedToken;
            seen_quant = true;
            const t = try p.expect(.ident);
            quant = vec_codec.Quant.parse(t.span) orelse return ParseError.BadLiteral;
        } else break;
    }
    const np = nprobe orelse @min(lists, 4);
    if (np == 0 or np > lists) return ParseError.BadLiteral;
    return .{
        .name = name,
        .table = table,
        .col = col,
        .lists = lists,
        .nprobe = np,
        .metric = metric,
        .quant = quant,
        .if_not_exists = ine,
    };
}

/// REINDEX target: rebuild one vector index's centroids + postings over
/// current rows (same params, fresh training). Plain indexes need no
/// rebuild (they track writes exactly), so only vector names qualify.
pub const Reindex = struct {
    name: []u8,
};

fn parseReindex(p: *Parser) !Reindex {
    // REINDEX INDEX name (INDEX is the real keyword here).
    _ = try p.expect(.kw_index);
    return .{ .name = try p.parseIdent() };
}

fn parseDropIndex(p: *Parser) !DropIndex {
    _ = try p.expect(.kw_drop);
    _ = try p.expect(.kw_index);
    var ie = false;
    if (p.peek().kind == .ident and !p.peek().quoted and std.ascii.eqlIgnoreCase(p.peek().span, "if")) {
        _ = p.next();
        const ex = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(ex.span, "exists")) return ParseError.UnexpectedToken;
        ie = true;
    }
    return .{ .name = try p.parseIdent(), .if_exists = ie };
}

fn parseCreateTable(p: *Parser) !CreateTable {
    _ = try p.expect(.kw_create);
    _ = try p.expect(.kw_table);
    // Optional IF NOT EXISTS (EXISTS lexes as a plain ident; quoted
    // "if" stays a table name).
    var ine = false;
    if (p.peek().kind == .ident and !p.peek().quoted and std.ascii.eqlIgnoreCase(p.peek().span, "if")) {
        _ = p.next();
        _ = try p.expect(.kw_not);
        const ex = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(ex.span, "exists")) return ParseError.UnexpectedToken;
        ine = true;
    }
    const name = try p.parseIdent();
    _ = try p.expect(.lparen);
    var cols: std.ArrayList(ColDef) = .empty;
    errdefer cols.deinit(p.al);
    var table_pk: ?[]u8 = null;
    var first = true;
    while (!p.eat(.rparen)) {
        if (!first) _ = try p.expect(.comma);
        first = false;
        if (p.at(.kw_primary)) {
            // Table-level PRIMARY KEY (col).
            _ = p.next();
            _ = try p.expect(.kw_key);
            _ = try p.expect(.lparen);
            if (table_pk != null) return ParseError.UnexpectedToken;
            table_pk = try p.parseIdent();
            _ = try p.expect(.rparen);
            continue;
        }
        const cname = try p.parseIdent();
        const ctype = try parseColType(p);
        var not_null = false;
        var pk = false;
        var def: ?Literal = null;
        while (true) {
            if (p.eat(.kw_primary)) {
                _ = try p.expect(.kw_key);
                pk = true;
                not_null = true;
            } else if (p.eat(.kw_not)) {
                _ = try p.expect(.kw_null);
                not_null = true;
            } else if (p.at(.kw_null)) {
                _ = p.next(); // explicit NULL = nullable, the default
            } else if (p.eat(.kw_default)) {
                if (!isLiteralStart(p.peek().kind)) return ParseError.UnexpectedToken;
                // Unary minus on numeric defaults: -5.
                if (p.at(.minus)) {
                    _ = p.next();
                    const lt = p.next();
                    if (lt.kind == .integer) {
                        const v = std.fmt.parseInt(i64, lt.span, 10) catch return ParseError.BadLiteral;
                        def = .{ .integer = std.math.negate(v) catch return ParseError.BadLiteral };
                    } else if (lt.kind == .real) {
                        const v = std.fmt.parseFloat(f64, lt.span) catch return ParseError.BadLiteral;
                        def = .{ .real = -v };
                    } else return ParseError.UnexpectedToken;
                } else {
                    def = try parseLiteral(p);
                }
            } else break;
        }
        try cols.append(p.al, .{ .name = cname, .ctype = ctype.ctype, .vec_dims = ctype.vec_dims, .not_null = not_null, .pk = pk, .default = def });
    }
    // Fold table-level PK into the column.
    if (table_pk) |pkname| {
        var found = false;
        for (cols.items) |*c| {
            if (std.mem.eql(u8, c.name, pkname)) {
                if (c.pk) return ParseError.UnexpectedToken; // dual PK
                c.pk = true;
                c.not_null = true;
                found = true;
            }
        }
        if (!found) return ParseError.UnexpectedToken;
    }
    if (cols.items.len == 0) return ParseError.UnexpectedToken;
    return .{ .name = name, .cols = try cols.toOwnedSlice(p.al), .if_not_exists = ine };
}

fn parseDropTable(p: *Parser) !DropTable {
    _ = try p.expect(.kw_drop);
    _ = try p.expect(.kw_table);
    var ie = false;
    if (p.peek().kind == .ident and !p.peek().quoted and std.ascii.eqlIgnoreCase(p.peek().span, "if")) {
        _ = p.next();
        // EXISTS removed from keywords, so accept ident "exists" here.
        const t = try p.expect(.ident);
        if (!std.ascii.eqlIgnoreCase(t.span, "exists")) return ParseError.UnexpectedToken;
        ie = true;
    }
    return .{ .name = try p.parseIdent(), .if_exists = ie };
}

fn parseInsert(p: *Parser) !Insert {
    _ = try p.expect(.kw_insert);
    _ = try p.expect(.kw_into);
    const table = try p.parseIdent();
    var cols: ?[][]u8 = null;
    if (p.eat(.lparen)) {
        var list: std.ArrayList([]u8) = .empty;
        errdefer list.deinit(p.al);
        if (!p.at(.rparen)) {
            while (true) {
                try list.append(p.al, try p.parseIdent());
                if (!p.eat(.comma)) break;
            }
        }
        _ = try p.expect(.rparen);
        cols = try list.toOwnedSlice(p.al);
    }
    // INSERT..SELECT or VALUES.
    if (p.at(.kw_select)) {
        const s = try parseSelect(p);
        const sp = try p.al.create(Select);
        sp.* = s;
        return .{ .table = table, .cols = cols, .rows = &.{}, .select = sp };
    }
    _ = try p.expect(.kw_values);
    var rows: std.ArrayList([]*Expr) = .empty;
    errdefer rows.deinit(p.al);
    while (true) {
        _ = try p.expect(.lparen);
        var vals: std.ArrayList(*Expr) = .empty;
        errdefer vals.deinit(p.al);
        if (!p.at(.rparen)) {
            while (true) {
                try vals.append(p.al, try parseOr(p));
                if (!p.eat(.comma)) break;
            }
        }
        _ = try p.expect(.rparen);
        try rows.append(p.al, try vals.toOwnedSlice(p.al));
        if (!p.eat(.comma)) break;
    }
    return .{ .table = table, .cols = cols, .rows = try rows.toOwnedSlice(p.al), .select = null };
}

fn parseUpdate(p: *Parser) !Update {
    _ = try p.expect(.kw_update);
    const table = try p.parseIdent();
    const alias = try p.parseOptAlias();
    _ = try p.expect(.kw_set);
    var sets: std.ArrayList(SetClause) = .empty;
    errdefer sets.deinit(p.al);
    while (true) {
        const col = try p.parseIdent();
        _ = try p.expect(.eq);
        const e = try parseOr(p);
        try sets.append(p.al, .{ .col = col, .e = e });
        if (!p.eat(.comma)) break;
    }
    if (sets.items.len == 0) return ParseError.UnexpectedToken;
    var where_clause: ?*Expr = null;
    if (p.eat(.kw_where)) where_clause = try parseOr(p);
    return .{ .table = table, .alias = alias, .sets = try sets.toOwnedSlice(p.al), .where_clause = where_clause };
}

fn parseDelete(p: *Parser) !Delete {
    _ = try p.expect(.kw_delete);
    _ = try p.expect(.kw_from);
    const table = try p.parseIdent();
    const alias = try p.parseOptAlias();
    var where_clause: ?*Expr = null;
    if (p.eat(.kw_where)) where_clause = try parseOr(p);
    return .{ .table = table, .alias = alias, .where_clause = where_clause };
}

fn parseSelect(p: *Parser) !Select {
    _ = try p.expect(.kw_select);
    const distinct = p.eat(.kw_distinct);
    var items: std.ArrayList(SelectItem) = .empty;
    errdefer items.deinit(p.al);
    while (true) {
        if (p.eat(.star)) {
            try items.append(p.al, .star);
        } else if (p.at(.ident) and p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .dot) {
            // Could be t.* or t.col: ident DOT (star|ident).
            const tname = try p.dupe(p.next().span);
            _ = try p.expect(.dot);
            if (p.eat(.star)) {
                try items.append(p.al, .{ .table_star = tname });
            } else {
                const cname = try p.parseIdent();
                const cref = try p.box(.{ .column = .{ .table = tname, .name = cname } });
                const alias = try p.parseOptAlias();
                try items.append(p.al, .{ .expr = .{ .e = wrapSelectExpr(p, cref), .alias = alias } });
            }
        } else {
            const e = try parseOr(p);
            const alias = try p.parseOptAlias();
            try items.append(p.al, .{ .expr = .{ .e = e, .alias = alias } });
        }
        if (!p.eat(.comma)) break;
    }
    if (items.items.len == 0) return ParseError.UnexpectedToken;
    var from: std.ArrayList(TableRef) = .empty;
    errdefer from.deinit(p.al);
    if (p.eat(.kw_from)) {
        while (true) {
            try from.append(p.al, try parseTableRef(p));
            if (!p.eat(.comma)) break;
        }
    }
    var where_clause: ?*Expr = null;
    if (p.eat(.kw_where)) where_clause = try parseOr(p);
    var group_by: []*Expr = &.{};
    if (p.eat(.kw_group)) {
        _ = try p.expect(.kw_by);
        var gb: std.ArrayList(*Expr) = .empty;
        errdefer gb.deinit(p.al);
        while (true) {
            try gb.append(p.al, try parseOr(p));
            if (!p.eat(.comma)) break;
        }
        group_by = try gb.toOwnedSlice(p.al);
    }
    var having: ?*Expr = null;
    if (p.eat(.kw_having)) having = try parseOr(p);
    var order_by: []OrderItem = &.{};
    if (p.eat(.kw_order)) {
        _ = try p.expect(.kw_by);
        var ob: std.ArrayList(OrderItem) = .empty;
        errdefer ob.deinit(p.al);
        while (true) {
            const e = try parseOr(p);
            var desc = false;
            if (p.eat(.kw_desc)) {
                desc = true;
            } else _ = p.eat(.kw_asc);
            try ob.append(p.al, .{ .e = e, .desc = desc });
            if (!p.eat(.comma)) break;
        }
        order_by = try ob.toOwnedSlice(p.al);
    }
    var limit: ?i64 = null;
    var offset: ?i64 = null;
    if (p.eat(.kw_limit)) {
        limit = try parseLimitInt(p);
        if (p.eat(.comma)) {
            // MySQL form: LIMIT offset, count.
            offset = limit;
            limit = try parseLimitInt(p);
        } else if (p.eat(.kw_offset)) {
            offset = try parseLimitInt(p);
        }
    } else if (p.eat(.kw_offset)) {
        offset = try parseLimitInt(p);
    }
    var for_update = false;
    if (p.eat(.kw_for)) {
        _ = try p.expect(.kw_update);
        for_update = true;
    }
    return .{
        .distinct = distinct,
        .items = try items.toOwnedSlice(p.al),
        .from = try from.toOwnedSlice(p.al),
        .where_clause = where_clause,
        .group_by = group_by,
        .having = having,
        .order_by = order_by,
        .limit = limit,
        .offset = offset,
        .for_update = for_update,
    };
}

/// Identity wrapper (keeps select-item construction uniform).
fn wrapSelectExpr(_: *Parser, e: *Expr) *Expr {
    return e;
}

fn parseLimitInt(p: *Parser) !i64 {
    var neg = false;
    if (p.eat(.minus)) neg = true;
    const t = try p.expect(.integer);
    const v = std.fmt.parseInt(i64, t.span, 10) catch return ParseError.BadLiteral;
    return if (neg) std.math.negate(v) catch return ParseError.BadLiteral else v;
}

fn parseTableRef(p: *Parser) !TableRef {
    const table = try p.parseIdent();
    const alias = try p.parseOptAlias();
    var joins: std.ArrayList(Join) = .empty;
    errdefer joins.deinit(p.al);
    while (true) {
        _ = p.eat(.kw_inner); // optional INNER
        if (!p.eat(.kw_join)) break;
        const jt = try p.parseIdent();
        const ja = try p.parseOptAlias();
        _ = try p.expect(.kw_on);
        const on = try parseOr(p);
        try joins.append(p.al, .{ .table = jt, .alias = ja, .on = on });
    }
    return .{ .table = table, .alias = alias, .joins = try joins.toOwnedSlice(p.al) };
}

// ---- expression precedence chain ----
// or -> and -> NOT -> predicate -> concat -> add -> mul -> unary -> primary

fn parseOr(p: *Parser) Error!*Expr {
    var l = try parseAnd(p);
    while (p.eat(.kw_or)) {
        const r = try parseAnd(p);
        l = try p.box(.{ .binary = .{ .op = .or_op, .l = l, .r = r } });
    }
    return l;
}

fn parseAnd(p: *Parser) !*Expr {
    var l = try parseNot(p);
    while (p.eat(.kw_and)) {
        const r = try parseNot(p);
        l = try p.box(.{ .binary = .{ .op = .and_op, .l = l, .r = r } });
    }
    return l;
}

fn parseNot(p: *Parser) !*Expr {
    if (p.eat(.kw_not)) {
        const e = try parseNot(p);
        return p.box(.{ .unary = .{ .op = .not, .e = e } });
    }
    return parsePredicate(p);
}

fn parsePredicate(p: *Parser) !*Expr {
    var l = try parseConcat(p);
    while (true) {
        if (p.eat(.eq)) {
            l = try p.box(.{ .binary = .{ .op = .eq, .l = l, .r = try parseConcat(p) } });
        } else if (p.eat(.neq)) {
            l = try p.box(.{ .binary = .{ .op = .neq, .l = l, .r = try parseConcat(p) } });
        } else if (p.eat(.lt)) {
            // `< =` spaced pair (the lexer usually folds `<=` already).
            if (p.eat(.eq)) {
                l = try p.box(.{ .binary = .{ .op = .lte, .l = l, .r = try parseConcat(p) } });
            } else {
                l = try p.box(.{ .binary = .{ .op = .lt, .l = l, .r = try parseConcat(p) } });
            }
        } else if (p.eat(.lte)) {
            l = try p.box(.{ .binary = .{ .op = .lte, .l = l, .r = try parseConcat(p) } });
        } else if (p.eat(.gt)) {
            if (p.eat(.eq)) {
                l = try p.box(.{ .binary = .{ .op = .gte, .l = l, .r = try parseConcat(p) } });
            } else {
                l = try p.box(.{ .binary = .{ .op = .gt, .l = l, .r = try parseConcat(p) } });
            }
        } else if (p.eat(.gte)) {
            l = try p.box(.{ .binary = .{ .op = .gte, .l = l, .r = try parseConcat(p) } });
        } else if (p.eat(.kw_is)) {
            const not = p.eat(.kw_not);
            // IS [NOT] NULL only (no IS TRUE/FALSE/DISTINCT FROM).
            _ = try p.expect(.kw_null);
            l = if (not) try p.box(.{ .is_not_null = l }) else try p.box(.{ .is_null = l });
        } else if (p.at(.kw_like) or (p.at(.kw_not) and p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_like)) {
            var not = false;
            if (p.eat(.kw_not)) not = true;
            _ = try p.expect(.kw_like);
            const pat = try parseConcat(p);
            l = try p.box(.{ .binary = .{
                .op = if (not) .not_like else .like,
                .l = l,
                .r = pat,
            } });
        } else if (p.at(.kw_between) or (p.at(.kw_not) and p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_between)) {
            var not = false;
            if (p.eat(.kw_not)) not = true;
            _ = try p.expect(.kw_between);
            const lo = try parseConcat(p);
            _ = try p.expect(.kw_and);
            const hi = try parseConcat(p);
            l = try p.box(.{ .between = .{ .e = l, .lo = lo, .hi = hi, .not = not } });
        } else if (p.at(.kw_in) or (p.at(.kw_not) and p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .kw_in)) {
            var not = false;
            if (p.eat(.kw_not)) not = true;
            _ = try p.expect(.kw_in);
            _ = try p.expect(.lparen);
            var list: std.ArrayList(*Expr) = .empty;
            errdefer list.deinit(p.al);
            if (!p.at(.rparen)) {
                while (true) {
                    try list.append(p.al, try parseConcat(p));
                    if (!p.eat(.comma)) break;
                }
            }
            _ = try p.expect(.rparen);
            l = try p.box(.{ .in_list = .{ .e = l, .list = try list.toOwnedSlice(p.al), .not = not } });
        } else break;
    }
    return l;
}

fn parseConcat(p: *Parser) !*Expr {
    var l = try parseAdd(p);
    while (p.eat(.concat)) {
        const r = try parseAdd(p);
        l = try p.box(.{ .binary = .{ .op = .concat, .l = l, .r = r } });
    }
    return l;
}

fn parseAdd(p: *Parser) !*Expr {
    var l = try parseMul(p);
    while (true) {
        if (p.eat(.plus)) {
            l = try p.box(.{ .binary = .{ .op = .add, .l = l, .r = try parseMul(p) } });
        } else if (p.eat(.minus)) {
            l = try p.box(.{ .binary = .{ .op = .sub, .l = l, .r = try parseMul(p) } });
        } else break;
    }
    return l;
}

fn parseMul(p: *Parser) !*Expr {
    var l = try parseUnary(p);
    while (true) {
        if (p.eat(.star)) {
            l = try p.box(.{ .binary = .{ .op = .mul, .l = l, .r = try parseUnary(p) } });
        } else if (p.eat(.slash)) {
            l = try p.box(.{ .binary = .{ .op = .div, .l = l, .r = try parseUnary(p) } });
        } else if (p.eat(.percent)) {
            l = try p.box(.{ .binary = .{ .op = .mod, .l = l, .r = try parseUnary(p) } });
        } else break;
    }
    return l;
}

fn parseUnary(p: *Parser) !*Expr {
    if (p.eat(.minus)) {
        const e = try parseUnary(p);
        return p.box(.{ .unary = .{ .op = .neg, .e = e } });
    }
    if (p.eat(.plus)) return parseUnary(p);
    return parsePrimary(p);
}

fn parsePrimary(p: *Parser) !*Expr {
    const t = p.peek();
    switch (t.kind) {
        .kw_null, .integer, .real, .text, .blob => {
            return p.box(.{ .literal = try parseLiteral(p) });
        },
        .lparen => {
            _ = p.next();
            const e = try parseOr(p);
            _ = try p.expect(.rparen);
            return e;
        },
        .star => {
            _ = p.next();
            return p.box(.star);
        },
        .ident => {
            // Function call, aggregate, or column ref.
            if (p.pos + 1 < p.toks.len and p.toks[p.pos + 1].kind == .lparen) {
                return parseCall(p);
            }
            const name = try p.dupe(p.next().span);
            if (p.eat(.dot)) {
                if (p.at(.star)) {
                    _ = p.next();
                    return p.box(.{ .table_star = name });
                }
                const col = try p.parseIdent();
                return p.box(.{ .column = .{ .table = name, .name = col } });
            }
            return p.box(.{ .column = .{ .table = null, .name = name } });
        },
        else => return ParseError.UnexpectedToken,
    }
}

fn isAggName(name: []const u8) ?AggFunc {
    if (std.ascii.eqlIgnoreCase(name, "count")) return .count;
    if (std.ascii.eqlIgnoreCase(name, "sum")) return .sum;
    if (std.ascii.eqlIgnoreCase(name, "min")) return .min;
    if (std.ascii.eqlIgnoreCase(name, "max")) return .max;
    if (std.ascii.eqlIgnoreCase(name, "avg")) return .avg;
    return null;
}

fn parseCall(p: *Parser) !*Expr {
    const name = try p.dupe(p.next().span);
    _ = try p.expect(.lparen);
    // COUNT(*) special form.
    if (isAggName(name) != null and p.eat(.star)) {
        _ = try p.expect(.rparen);
        const f = isAggName(name).?;
        if (f != .count) return ParseError.UnexpectedToken; // only COUNT(*)
        return p.box(.{ .agg = .{ .func = .count, .arg = null, .star = true } });
    }
    var args: std.ArrayList(*Expr) = .empty;
    errdefer args.deinit(p.al);
    if (!p.at(.rparen)) {
        while (true) {
            try args.append(p.al, try parseOr(p));
            if (!p.eat(.comma)) break;
        }
    }
    _ = try p.expect(.rparen);
    const arglist = try args.toOwnedSlice(p.al);
    if (isAggName(name)) |f| {
        if (arglist.len != 1) return ParseError.UnexpectedToken;
        return p.box(.{ .agg = .{ .func = f, .arg = arglist[0], .star = false } });
    }
    return p.box(.{ .func = .{ .name = name, .args = arglist } });
}

test "parse create/drop table" {
    const gpa = std.testing.allocator;
    var ps = try parse(gpa, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL DEFAULT 1.5);");
    defer ps.deinit();
    const ct = ps.stmt.create_table;
    try std.testing.expectEqualStrings("users", ct.name);
    try std.testing.expectEqual(@as(usize, 3), ct.cols.len);
    try std.testing.expect(ct.cols[0].pk and ct.cols[0].not_null);
    try std.testing.expect(ct.cols[1].not_null and !ct.cols[1].pk);
    try std.testing.expectEqual(ColType.real, ct.cols[2].ctype);
    try std.testing.expect(ct.cols[2].default != null);

    var ps2 = try parse(gpa, "DROP TABLE IF EXISTS t;");
    defer ps2.deinit();
    try std.testing.expect(ps2.stmt.drop_table.if_exists);
}

test "parse vector column types" {
    const gpa = std.testing.allocator;
    var ps = try parse(gpa, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(128));");
    defer ps.deinit();
    const ct = ps.stmt.create_table;
    try std.testing.expectEqual(ColType.vector, ct.cols[1].ctype);
    try std.testing.expectEqual(@as(u16, 128), ct.cols[1].vec_dims);
    try std.testing.expectEqual(@as(u16, 0), ct.cols[0].vec_dims);
    // Case-insensitive keyword, dims mandatory and range-checked.
    var ps2 = try parse(gpa, "CREATE TABLE d2 (id INTEGER PRIMARY KEY, e vector(3));");
    defer ps2.deinit();
    try std.testing.expectEqual(@as(u16, 3), ps2.stmt.create_table.cols[1].vec_dims);
    const bad = [_][]const u8{
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(5000));",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(x));",
    };
    for (bad) |stmt| {
        var pb = parse(gpa, stmt) catch continue;
        pb.deinit();
        return error.TestUnexpectedResult;
    }
}

test "parse select shapes" {
    const gpa = std.testing.allocator;
    var ps = try parse(gpa,
        \\SELECT DISTINCT u.name AS n, COUNT(*) FROM users AS u INNER JOIN orders o ON o.uid = u.id
        \\WHERE u.age >= 18 AND u.name LIKE 'A%' GROUP BY u.name HAVING COUNT(*) > 1
        \\ORDER BY n DESC LIMIT 10 OFFSET 5;
    );
    defer ps.deinit();
    const s = ps.stmt.select;
    try std.testing.expect(s.distinct);
    try std.testing.expectEqual(@as(usize, 2), s.items.len);
    try std.testing.expectEqual(@as(usize, 1), s.from.len);
    try std.testing.expectEqual(@as(usize, 1), s.from[0].joins.len);
    try std.testing.expect(s.where_clause != null);
    try std.testing.expectEqual(@as(usize, 1), s.group_by.len);
    try std.testing.expect(s.having != null);
    try std.testing.expectEqual(@as(usize, 1), s.order_by.len);
    try std.testing.expect(s.order_by[0].desc);
    try std.testing.expectEqual(@as(?i64, 10), s.limit);
    try std.testing.expectEqual(@as(?i64, 5), s.offset);
}

test "parse dml shapes and precedence" {
    const gpa = std.testing.allocator;
    var pi = try parse(gpa, "INSERT INTO t (a, b) VALUES (1, 'x'), (2, NULL);");
    defer pi.deinit();
    try std.testing.expectEqual(@as(usize, 2), pi.stmt.insert.rows.len);

    var pu = try parse(gpa, "UPDATE t SET a = a + 1, b = 'y' WHERE NOT a = 1 OR b IS NULL;");
    defer pu.deinit();
    try std.testing.expectEqual(@as(usize, 2), pu.stmt.update.sets.len);

    var pd = try parse(gpa, "DELETE FROM t WHERE a BETWEEN 1 AND 5 AND b NOT IN ('x');");
    defer pd.deinit();
    try std.testing.expect(pd.stmt.delete.where_clause != null);

    // NOT binds looser than =: `NOT a = 1 OR ...` parses as OR(NOT(=), ...).
    const w = pu.stmt.update.where_clause.?;
    try std.testing.expect(w.* == .binary and w.binary.op == .or_op);
    try std.testing.expect(w.binary.l.* == .unary);
}

test "parse transaction statements" {
    const gpa = std.testing.allocator;
    var b = try parse(gpa, "BEGIN;");
    defer b.deinit();
    try std.testing.expect(b.stmt == .begin);
    var bt = try parse(gpa, "BEGIN TRANSACTION;");
    defer bt.deinit();
    try std.testing.expect(bt.stmt == .begin);
    var c = try parse(gpa, "COMMIT;");
    defer c.deinit();
    try std.testing.expect(c.stmt == .commit);
    var r = try parse(gpa, "ROLLBACK;");
    defer r.deinit();
    try std.testing.expect(r.stmt == .rollback);
    var f = try parse(gpa, "SELECT a FROM t WHERE a > 1 ORDER BY a LIMIT 2 FOR UPDATE;");
    defer f.deinit();
    try std.testing.expect(f.stmt.select.for_update);
    var nf = try parse(gpa, "SELECT a FROM t;");
    defer nf.deinit();
    try std.testing.expect(!nf.stmt.select.for_update);
    var sp = try parse(gpa, "SAVEPOINT s1;");
    defer sp.deinit();
    try std.testing.expectEqualStrings("s1", sp.stmt.savepoint);
    var rt = try parse(gpa, "ROLLBACK TO s1;");
    defer rt.deinit();
    try std.testing.expectEqualStrings("s1", rt.stmt.rollback_to);
    var rel = try parse(gpa, "RELEASE SAVEPOINT s1;");
    defer rel.deinit();
    try std.testing.expectEqualStrings("s1", rel.stmt.release_sp);
}

test "parse index ddl and explain" {
    const gpa = std.testing.allocator;
    var c = try parse(gpa, "CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (a, b);");
    defer c.deinit();
    try std.testing.expect(c.stmt.create_index.unique);
    try std.testing.expect(c.stmt.create_index.if_not_exists);
    try std.testing.expectEqual(@as(usize, 2), c.stmt.create_index.cols.len);
    var c2 = try parse(gpa, "CREATE INDEX ix ON t (a);");
    defer c2.deinit();
    try std.testing.expect(!c2.stmt.create_index.unique);
    var d = try parse(gpa, "DROP INDEX IF EXISTS ux;");
    defer d.deinit();
    try std.testing.expect(d.stmt.drop_index.if_exists);
    var e = try parse(gpa, "EXPLAIN SELECT a FROM t WHERE a = 1;");
    defer e.deinit();
    try std.testing.expect(e.stmt.explain.sel.items.len == 1);
    try std.testing.expect(!e.stmt.explain.analyze);
    var e2 = try parse(gpa, "explain analyze SELECT a FROM t;");
    defer e2.deinit();
    try std.testing.expect(e2.stmt.explain.analyze);
    try std.testing.expect(e2.stmt.explain.sel.items.len == 1);
    // Duplicate index columns rejected at parse time.
    var bad = parse(gpa, "CREATE INDEX i ON t (a, a);") catch null;
    if (bad) |*x| {
        x.deinit();
        try std.testing.expect(false);
    }
}

test "parse errors" {
    const gpa = std.testing.allocator;
    // Unknown statement.
    var p1 = parse(gpa, "FROBNICATE") catch null;
    if (p1) |*x| {
        x.deinit();
        try std.testing.expect(false);
    }
    // Trailing garbage.
    var p2 = parse(gpa, "SELECT 1 2") catch null;
    if (p2) |*x| {
        x.deinit();
        try std.testing.expect(false);
    }
    // Empty.
    try std.testing.expectError(error.EmptyStatement, parse(gpa, "  ;  "));
}

test "parse vector index options and reindex" {
    const gpa = std.testing.allocator;
    var ps = try parse(gpa, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine NPROBE 2 QUANTIZE sq8;");
    defer ps.deinit();
    const ci = ps.stmt.create_vector_index;
    try std.testing.expectEqualStrings("iv", ci.name);
    try std.testing.expectEqual(@as(u32, 4), ci.lists);
    try std.testing.expectEqual(@as(u32, 2), ci.nprobe);
    try std.testing.expectEqual(vec_codec.Metric.cosine, ci.metric);
    try std.testing.expectEqual(vec_codec.Quant.sq8, ci.quant);
    var ps2 = try parse(gpa, "REINDEX INDEX iv;");
    defer ps2.deinit();
    try std.testing.expectEqualStrings("iv", ps2.stmt.reindex.name);
    // Duplicates, unknown options and bad shapes fail loudly.
    const bad = [_][]const u8{
        "CREATE VECTOR INDEX i ON d (e) LISTS 4 LISTS 4;",
        "CREATE VECTOR INDEX i ON d (e) QUANTIZE pq;",
        "CREATE VECTOR INDEX i ON d (e) METRIC manhattan;",
        "CREATE VECTOR INDEX i ON d (e) NPROBE 9 LISTS 4;",
        "REINDEX TABLE t;",
        "REINDEX;",
    };
    for (bad) |stmt| {
        var pb = parse(gpa, stmt) catch continue;
        pb.deinit();
        return error.TestUnexpectedResult;
    }
}
