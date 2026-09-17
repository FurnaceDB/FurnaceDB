//! SQL lexer: source text -> token stream.
//!
//! Tokens borrow the input (no allocation); keywords match ASCII
//! case-insensitively, identifiers are case-sensitive and support
//! `"double"`, `` `backtick` `` and `[bracket]` quoting. String literals
//! use `'it''s'` doubling. `--` line comments and `/* */` blocks skipped.
//! Numbers: `123` (i64, overflow is a lex error), `1.5` / `1e3` (f64).

const std = @import("std");

/// Token kinds. Keywords are folded at lex time (ASCII case-insensitive).
pub const Kind = enum {
    eof,
    ident, // bare or quoted identifier (quoted flag set)
    integer,
    real,
    text, // '...' with '' unescaped at lex time? No: raw span, unescaped by parser
    blob, // X'AB12'
    // keywords
    kw_select,
    kw_from,
    kw_where,
    kw_insert,
    kw_into,
    kw_values,
    kw_update,
    kw_set,
    kw_delete,
    kw_create,
    kw_table,
    kw_drop,
    kw_primary,
    kw_key,
    kw_not,
    kw_null,
    kw_default,
    kw_and,
    kw_or,
    kw_as,
    kw_order,
    kw_by,
    kw_limit,
    kw_offset,
    kw_asc,
    kw_desc,
    kw_join,
    kw_inner,
    kw_on,
    kw_group,
    kw_having,
    kw_distinct,
    kw_is,
    kw_in,
    kw_like,
    kw_between,
    kw_begin,
    kw_commit,
    kw_rollback,
    kw_transaction,
    kw_for,
    kw_savepoint,
    kw_release,
    kw_index,
    kw_unique,
    kw_explain,
    // symbols
    lparen,
    rparen,
    comma,
    semicolon,
    dot,
    star,
    eq, // =
    neq, // != and <>
    lt,
    lte,
    gt,
    gte,
    plus,
    minus,
    slash,
    percent,
    concat, // ||
};

/// One token: kind + source span. `quoted` marks quoted identifiers.
pub const Token = struct {
    kind: Kind,
    span: []const u8,
    quoted: bool = false,
};

const Keyword = struct {
    word: []const u8,
    kind: Kind,
};

const keywords: []const Keyword = &.{
    .{ .word = "select", .kind = .kw_select },
    .{ .word = "from", .kind = .kw_from },
    .{ .word = "where", .kind = .kw_where },
    .{ .word = "insert", .kind = .kw_insert },
    .{ .word = "into", .kind = .kw_into },
    .{ .word = "values", .kind = .kw_values },
    .{ .word = "update", .kind = .kw_update },
    .{ .word = "set", .kind = .kw_set },
    .{ .word = "delete", .kind = .kw_delete },
    .{ .word = "create", .kind = .kw_create },
    .{ .word = "table", .kind = .kw_table },
    .{ .word = "drop", .kind = .kw_drop },
    .{ .word = "primary", .kind = .kw_primary },
    .{ .word = "key", .kind = .kw_key },
    .{ .word = "not", .kind = .kw_not },
    .{ .word = "null", .kind = .kw_null },
    .{ .word = "default", .kind = .kw_default },
    .{ .word = "and", .kind = .kw_and },
    .{ .word = "or", .kind = .kw_or },
    .{ .word = "as", .kind = .kw_as },
    .{ .word = "order", .kind = .kw_order },
    .{ .word = "by", .kind = .kw_by },
    .{ .word = "limit", .kind = .kw_limit },
    .{ .word = "offset", .kind = .kw_offset },
    .{ .word = "asc", .kind = .kw_asc },
    .{ .word = "desc", .kind = .kw_desc },
    .{ .word = "join", .kind = .kw_join },
    .{ .word = "inner", .kind = .kw_inner },
    .{ .word = "on", .kind = .kw_on },
    .{ .word = "group", .kind = .kw_group },
    .{ .word = "having", .kind = .kw_having },
    .{ .word = "distinct", .kind = .kw_distinct },
    .{ .word = "is", .kind = .kw_is },
    .{ .word = "in", .kind = .kw_in },
    .{ .word = "like", .kind = .kw_like },
    .{ .word = "between", .kind = .kw_between },
    .{ .word = "begin", .kind = .kw_begin },
    .{ .word = "commit", .kind = .kw_commit },
    .{ .word = "rollback", .kind = .kw_rollback },
    .{ .word = "transaction", .kind = .kw_transaction },
    .{ .word = "for", .kind = .kw_for },
    .{ .word = "savepoint", .kind = .kw_savepoint },
    .{ .word = "release", .kind = .kw_release },
    .{ .word = "index", .kind = .kw_index },
    .{ .word = "unique", .kind = .kw_unique },
    .{ .word = "explain", .kind = .kw_explain },
};

fn lookupKeyword(word: []const u8) ?Kind {
    for (keywords) |kw| {
        if (kw.word.len != word.len) continue;
        var match = true;
        for (kw.word, word) |a, b| {
            if (std.ascii.toLower(b) != a) {
                match = false;
                break;
            }
        }
        if (match) return kw.kind;
    }
    return null;
}

fn isIdentStart(c: u8) bool {
    return std.ascii.isAlphabetic(c) or c == '_';
}

fn isIdentChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_' or c == '$';
}

/// Lex errors: only malformed literals/comments (never on valid SQL).
pub const LexError = error{
    UnterminatedString,
    UnterminatedQuotedIdent,
    UnterminatedComment,
    BadNumber,
    BadBlob,
    BadChar,
    OutOfMemory,
};

/// Tokenize `src` into `out` (tokens borrow `src`). Appends a trailing eof.
pub fn lex(gpa: std.mem.Allocator, src: []const u8, out: *std.ArrayList(Token)) !void {
    var i: usize = 0;
    while (i < src.len) {
        const c = src[i];
        // Whitespace.
        if (c == ' ' or c == '\t' or c == '\n' or c == '\r' or c == '\x0b' or c == '\x0c') {
            i += 1;
            continue;
        }
        // Line comment.
        if (c == '-' and i + 1 < src.len and src[i + 1] == '-') {
            i += 2;
            while (i < src.len and src[i] != '\n') : (i += 1) {}
            continue;
        }
        // Block comment (non-nesting, like SQLite).
        if (c == '/' and i + 1 < src.len and src[i + 1] == '*') {
            i += 2;
            while (true) {
                if (i + 1 >= src.len) return LexError.UnterminatedComment;
                if (src[i] == '*' and src[i + 1] == '/') {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        // String literal (span excludes quotes; '' doubling validated).
        if (c == '\'') {
            const start = i + 1;
            i += 1;
            while (true) {
                if (i >= src.len) return LexError.UnterminatedString;
                if (src[i] == '\'') {
                    if (i + 1 < src.len and src[i + 1] == '\'') {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            try out.append(gpa, .{ .kind = .text, .span = src[start..i] });
            i += 1; // closing quote
            continue;
        }
        // Quoted identifiers: "...", `...`, [...].
        if (c == '"' or c == '`' or c == '[') {
            const close: u8 = if (c == '[') ']' else c;
            const start = i + 1;
            i += 1;
            while (true) {
                if (i >= src.len) return LexError.UnterminatedQuotedIdent;
                if (src[i] == close) {
                    // "" doubling inside double-quoted idents.
                    if (close == '"' and i + 1 < src.len and src[i + 1] == '"') {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            const raw = src[start..i];
            i += 1;
            // A "..." span directly followed by more text chars stays an
            // identifier (quoted flag); the parser never treats it as text.
            try out.append(gpa, .{ .kind = .ident, .span = raw, .quoted = true });
            continue;
        }
        // Numbers: digits with optional fraction / exponent.
        if (std.ascii.isDigit(c) or (c == '.' and i + 1 < src.len and std.ascii.isDigit(src[i + 1]))) {
            const start = i;
            var is_real = false;
            while (i < src.len and std.ascii.isDigit(src[i])) : (i += 1) {}
            if (i < src.len and src[i] == '.') {
                is_real = true;
                i += 1;
                while (i < src.len and std.ascii.isDigit(src[i])) : (i += 1) {}
            }
            if (i < src.len and (src[i] == 'e' or src[i] == 'E')) {
                const j = i + 1;
                var k = j;
                if (k < src.len and (src[k] == '+' or src[k] == '-')) k += 1;
                if (k < src.len and std.ascii.isDigit(src[k])) {
                    is_real = true;
                    i = k + 1;
                    while (i < src.len and std.ascii.isDigit(src[i])) : (i += 1) {}
                }
            }
            const span = src[start..i];
            if (is_real) {
                _ = std.fmt.parseFloat(f64, span) catch return LexError.BadNumber;
                try out.append(gpa, .{ .kind = .real, .span = span });
            } else {
                _ = std.fmt.parseInt(i64, span, 10) catch return LexError.BadNumber;
                try out.append(gpa, .{ .kind = .integer, .span = span });
            }
            continue;
        }
        // Bare identifiers / keywords; X'..' blob prefix handled here.
        if (isIdentStart(c)) {
            const start = i;
            while (i < src.len and isIdentChar(src[i])) : (i += 1) {}
            const word = src[start..i];
            // X'AB12' blob literal (exactly X/x + string, no space).
            if ((word.len == 1 and (word[0] == 'x' or word[0] == 'X')) and
                i < src.len and src[i] == '\'')
            {
                i += 1;
                const hstart = i;
                while (i < src.len and src[i] != '\'') : (i += 1) {}
                if (i >= src.len) return LexError.UnterminatedString;
                const hex = src[hstart..i];
                if (hex.len % 2 != 0) return LexError.BadBlob;
                for (hex) |h| {
                    if (!std.ascii.isHex(h)) return LexError.BadBlob;
                }
                try out.append(gpa, .{ .kind = .blob, .span = hex });
                i += 1;
                continue;
            }
            if (lookupKeyword(word)) |k| {
                try out.append(gpa, .{ .kind = k, .span = word });
            } else {
                try out.append(gpa, .{ .kind = .ident, .span = word });
            }
            continue;
        }
        // Two-char symbols first.
        if (i + 1 < src.len) {
            const two = src[i .. i + 2];
            if (std.mem.eql(u8, two, "!=")) {
                try out.append(gpa, .{ .kind = .neq, .span = two });
                i += 2;
                continue;
            }
            if (std.mem.eql(u8, two, "<>")) {
                try out.append(gpa, .{ .kind = .neq, .span = two });
                i += 2;
                continue;
            }
            if (std.mem.eql(u8, two, "<=")) {
                try out.append(gpa, .{ .kind = .lte, .span = two });
                i += 2;
                continue;
            }
            if (std.mem.eql(u8, two, ">=")) {
                try out.append(gpa, .{ .kind = .gte, .span = two });
                i += 2;
                continue;
            }
            if (std.mem.eql(u8, two, "||")) {
                try out.append(gpa, .{ .kind = .concat, .span = two });
                i += 2;
                continue;
            }
        }
        const kind: Kind = switch (c) {
            '(' => .lparen,
            ')' => .rparen,
            ',' => .comma,
            ';' => .semicolon,
            '.' => .dot,
            '*' => .star,
            '=' => .eq,
            '<' => .lt,
            '>' => .gt,
            '+' => .plus,
            '-' => .minus,
            '/' => .slash,
            '%' => .percent,
            else => return LexError.BadChar, // unexpected character
        };
        try out.append(gpa, .{ .kind = kind, .span = src[i .. i + 1] });
        i += 1;
    }
    try out.append(gpa, .{ .kind = .eof, .span = &.{} });
}

/// Unescape a text span (`''` -> `'`). Owned.
pub fn unescapeText(gpa: std.mem.Allocator, span: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    var i: usize = 0;
    while (i < span.len) {
        if (span[i] == '\'' and i + 1 < span.len and span[i + 1] == '\'') {
            try out.append(gpa, '\'');
            i += 2;
        } else {
            try out.append(gpa, span[i]);
            i += 1;
        }
    }
    return out.toOwnedSlice(gpa);
}

/// Decode a blob hex span into bytes. Owned.
pub fn decodeBlob(gpa: std.mem.Allocator, hex: []const u8) ![]u8 {
    const out = try gpa.alloc(u8, hex.len / 2);
    errdefer gpa.free(out);
    var i: usize = 0;
    while (i < out.len) : (i += 1) {
        out[i] = std.fmt.parseInt(u8, hex[2 * i .. 2 * i + 2], 16) catch return LexError.BadBlob;
    }
    return out;
}

test "lex basics: keywords case-insensitive, idents kept" {
    const gpa = std.testing.allocator;
    var toks: std.ArrayList(Token) = .empty;
    defer toks.deinit(gpa);
    try lex(gpa, "SeLEct Foo, `Bar` FROM t1;", &toks);
    const kinds = [_]Kind{ .kw_select, .ident, .comma, .ident, .kw_from, .ident, .semicolon, .eof };
    try std.testing.expectEqual(kinds.len, toks.items.len);
    for (kinds, toks.items) |k, t| try std.testing.expectEqual(k, t.kind);
    try std.testing.expectEqualStrings("Foo", toks.items[1].span);
    try std.testing.expectEqualStrings("Bar", toks.items[3].span);
}

test "lex literals: numbers, strings, blobs, symbols" {
    const gpa = std.testing.allocator;
    var toks: std.ArrayList(Token) = .empty;
    defer toks.deinit(gpa);
    try lex(gpa, "123 1.5 1e3 'it''s' X'0A1f' != <> <= >= || + - * / %", &toks);
    const kinds = [_]Kind{ .integer, .real, .real, .text, .blob, .neq, .neq, .lte, .gte, .concat, .plus, .minus, .star, .slash, .percent, .eof };
    try std.testing.expectEqual(kinds.len, toks.items.len);
    for (kinds, toks.items) |k, t| try std.testing.expectEqual(k, t.kind);
    const s = try unescapeText(gpa, toks.items[3].span);
    defer gpa.free(s);
    try std.testing.expectEqualStrings("it's", s);
    const b = try decodeBlob(gpa, toks.items[4].span);
    defer gpa.free(b);
    try std.testing.expectEqualSlices(u8, &.{ 0x0A, 0x1F }, b);
}

test "lex comments and bad inputs" {
    const gpa = std.testing.allocator;
    var toks: std.ArrayList(Token) = .empty;
    defer toks.deinit(gpa);
    try lex(gpa, "select -- line\n1 /* block */ 2", &toks);
    try std.testing.expectEqual(@as(usize, 4), toks.items.len); // select 1 2 eof
    try std.testing.expectEqual(Kind.kw_select, toks.items[0].kind);
    var t2: std.ArrayList(Token) = .empty;
    defer t2.deinit(gpa);
    try std.testing.expectError(error.UnterminatedString, lex(gpa, "'abc", &t2));
    var t3: std.ArrayList(Token) = .empty;
    defer t3.deinit(gpa);
    try std.testing.expectError(error.UnterminatedComment, lex(gpa, "1 /* x", &t3));
    var t4: std.ArrayList(Token) = .empty;
    defer t4.deinit(gpa);
    try std.testing.expectError(error.BadNumber, lex(gpa, "9999999999999999999999", &t4));
    var t5: std.ArrayList(Token) = .empty;
    defer t5.deinit(gpa);
    try std.testing.expectError(error.BadBlob, lex(gpa, "X'0G'", &t5));
}
