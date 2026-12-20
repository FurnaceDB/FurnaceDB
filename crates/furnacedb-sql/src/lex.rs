//! SQL lexer: tokens, keyword folding, string/blob literals and lex errors.
//!
//! 对应 Go: `sql/sql_lex.go`
//! 对应 Zig: `src/sql/sql_lex.zig`

use crate::error::{Error, Result};

/// Lexical token class. Keywords are folded ASCII case-insensitively at lex
/// time.
///
/// 对应 Go: `TokenKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenKind {
    Eof,
    Ident,
    Integer,
    Real,
    /// Raw `'...'` span; `''` is unescaped by the parser.
    Text,
    /// Hex digits of `X'AB12'`.
    Blob,

    // Keywords.
    KwSelect,
    KwFrom,
    KwWhere,
    KwInsert,
    KwInto,
    KwValues,
    KwUpdate,
    KwSet,
    KwDelete,
    KwCreate,
    KwTable,
    KwDrop,
    KwPrimary,
    KwKey,
    KwNot,
    KwNull,
    KwDefault,
    KwAnd,
    KwOr,
    KwAs,
    KwOrder,
    KwBy,
    KwLimit,
    KwOffset,
    KwAsc,
    KwDesc,
    KwJoin,
    KwInner,
    KwOn,
    KwGroup,
    KwHaving,
    KwDistinct,
    KwIs,
    KwIn,
    KwLike,
    KwBetween,
    KwBegin,
    KwCommit,
    KwRollback,
    KwTransaction,
    KwFor,
    KwSavepoint,
    KwRelease,
    KwIndex,
    KwUnique,
    KwExplain,

    // Symbols.
    LParen,
    RParen,
    Comma,
    Semicolon,
    Dot,
    Star,
    Eq,
    /// `!=` and `<>`.
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    Plus,
    Minus,
    Slash,
    Percent,
    /// `||`.
    Concat,
}

/// One lexical token plus its source span.
///
/// 对应 Go: `Token`. `quoted` marks quoted identifiers (`"..."`, `` `...` ``,
/// `[...]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: String,
    pub quoted: bool,
}

/// ASCII-only case-insensitive equality, matching Zig's
/// `std.ascii.eqlIgnoreCase` (no Unicode folding).
pub fn ascii_equal_fold(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b.iter()).all(|(x, y)| {
        let x = if x.is_ascii_uppercase() { x + 32 } else { *x };
        let y = if y.is_ascii_uppercase() { y + 32 } else { *y };
        x == y
    })
}

fn is_ascii_alpha(c: u8) -> bool {
    c.is_ascii_alphabetic()
}

fn is_ascii_digit(c: u8) -> bool {
    c.is_ascii_digit()
}

fn is_ascii_hex(c: u8) -> bool {
    c.is_ascii_hexdigit()
}

fn is_ascii_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

fn is_ident_start(c: u8) -> bool {
    is_ascii_alpha(c) || c == b'_'
}

fn is_ident_char(c: u8) -> bool {
    is_ascii_alpha(c) || is_ascii_digit(c) || c == b'_' || c == b'$'
}

fn lookup_keyword(word: &str) -> Option<TokenKind> {
    let lower = word.to_ascii_lowercase();
    Some(match lower.as_str() {
        "select" => TokenKind::KwSelect,
        "from" => TokenKind::KwFrom,
        "where" => TokenKind::KwWhere,
        "insert" => TokenKind::KwInsert,
        "into" => TokenKind::KwInto,
        "values" => TokenKind::KwValues,
        "update" => TokenKind::KwUpdate,
        "set" => TokenKind::KwSet,
        "delete" => TokenKind::KwDelete,
        "create" => TokenKind::KwCreate,
        "table" => TokenKind::KwTable,
        "drop" => TokenKind::KwDrop,
        "primary" => TokenKind::KwPrimary,
        "key" => TokenKind::KwKey,
        "not" => TokenKind::KwNot,
        "null" => TokenKind::KwNull,
        "default" => TokenKind::KwDefault,
        "and" => TokenKind::KwAnd,
        "or" => TokenKind::KwOr,
        "as" => TokenKind::KwAs,
        "order" => TokenKind::KwOrder,
        "by" => TokenKind::KwBy,
        "limit" => TokenKind::KwLimit,
        "offset" => TokenKind::KwOffset,
        "asc" => TokenKind::KwAsc,
        "desc" => TokenKind::KwDesc,
        "join" => TokenKind::KwJoin,
        "inner" => TokenKind::KwInner,
        "on" => TokenKind::KwOn,
        "group" => TokenKind::KwGroup,
        "having" => TokenKind::KwHaving,
        "distinct" => TokenKind::KwDistinct,
        "is" => TokenKind::KwIs,
        "in" => TokenKind::KwIn,
        "like" => TokenKind::KwLike,
        "between" => TokenKind::KwBetween,
        "begin" => TokenKind::KwBegin,
        "commit" => TokenKind::KwCommit,
        "rollback" => TokenKind::KwRollback,
        "transaction" => TokenKind::KwTransaction,
        "for" => TokenKind::KwFor,
        "savepoint" => TokenKind::KwSavepoint,
        "release" => TokenKind::KwRelease,
        "index" => TokenKind::KwIndex,
        "unique" => TokenKind::KwUnique,
        "explain" => TokenKind::KwExplain,
        _ => return None,
    })
}

fn slice_text(bytes: &[u8], start: usize, end: usize) -> String {
    String::from_utf8_lossy(&bytes[start..end]).into_owned()
}

/// Tokenizes `src` and appends a trailing [`TokenKind::Eof`] token.
///
/// Only malformed literals/comments/characters return errors; see
/// [`Error::is_lex_error`].
///
/// 对应 Go: `Lex`.
pub fn lex(src: &str) -> Result<Vec<Token>> {
    let bytes = src.as_bytes();
    let mut out = Vec::with_capacity(src.len() / 4 + 1);
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        // Whitespace.
        if is_ascii_space(c) {
            i += 1;
            continue;
        }
        // Line comment.
        if c == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment (non-nesting, like SQLite).
        if c == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            loop {
                if i + 1 >= bytes.len() {
                    return Err(Error::UnterminatedComment);
                }
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        // String literal (span excludes quotes; '' doubling validated).
        if c == b'\'' {
            let start = i + 1;
            i += 1;
            loop {
                if i >= bytes.len() {
                    return Err(Error::UnterminatedString);
                }
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push(Token {
                kind: TokenKind::Text,
                span: slice_text(bytes, start, i),
                quoted: false,
            });
            i += 1; // closing quote
            continue;
        }
        // Quoted identifiers: "...", `...`, [...].
        if c == b'"' || c == b'`' || c == b'[' {
            let close_ch = if c == b'[' { b']' } else { c };
            let start = i + 1;
            i += 1;
            loop {
                if i >= bytes.len() {
                    return Err(Error::UnterminatedQuotedIdent);
                }
                if bytes[i] == close_ch {
                    // "" doubling inside double-quoted identifiers.
                    if close_ch == b'"' && i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            let raw = slice_text(bytes, start, i);
            i += 1;
            out.push(Token {
                kind: TokenKind::Ident,
                span: raw,
                quoted: true,
            });
            continue;
        }
        // Numbers: digits with optional fraction / exponent.
        if is_ascii_digit(c) || (c == b'.' && i + 1 < bytes.len() && is_ascii_digit(bytes[i + 1])) {
            let start = i;
            let mut is_real = false;
            while i < bytes.len() && is_ascii_digit(bytes[i]) {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'.' {
                is_real = true;
                i += 1;
                while i < bytes.len() && is_ascii_digit(bytes[i]) {
                    i += 1;
                }
            }
            if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
                let j = i + 1;
                let mut k = j;
                if k < bytes.len() && (bytes[k] == b'+' || bytes[k] == b'-') {
                    k += 1;
                }
                if k < bytes.len() && is_ascii_digit(bytes[k]) {
                    is_real = true;
                    i = k + 1;
                    while i < bytes.len() && is_ascii_digit(bytes[i]) {
                        i += 1;
                    }
                }
            }
            let span = slice_text(bytes, start, i);
            if is_real {
                let parsed = span.parse::<f64>().map_err(|_| Error::BadNumber)?;
                if !parsed.is_finite() {
                    return Err(Error::BadNumber);
                }
                out.push(Token {
                    kind: TokenKind::Real,
                    span,
                    quoted: false,
                });
            } else {
                span.parse::<i64>().map_err(|_| Error::BadNumber)?;
                out.push(Token {
                    kind: TokenKind::Integer,
                    span,
                    quoted: false,
                });
            }
            continue;
        }
        // Bare identifiers / keywords; X'..' blob prefix handled here.
        if is_ident_start(c) {
            let start = i;
            while i < bytes.len() && is_ident_char(bytes[i]) {
                i += 1;
            }
            let word = slice_text(bytes, start, i);
            // X'AB12' blob literal (exactly X/x + string, no space).
            if word.len() == 1
                && (word.as_bytes()[0] == b'x' || word.as_bytes()[0] == b'X')
                && i < bytes.len()
                && bytes[i] == b'\''
            {
                i += 1;
                let hstart = i;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return Err(Error::UnterminatedString);
                }
                let hex = slice_text(bytes, hstart, i);
                if hex.len() % 2 != 0 {
                    return Err(Error::BadBlob);
                }
                for &ch in hex.as_bytes() {
                    if !is_ascii_hex(ch) {
                        return Err(Error::BadBlob);
                    }
                }
                out.push(Token {
                    kind: TokenKind::Blob,
                    span: hex,
                    quoted: false,
                });
                i += 1; // closing quote
                continue;
            }
            if let Some(kind) = lookup_keyword(&word) {
                out.push(Token {
                    kind,
                    span: word,
                    quoted: false,
                });
            } else {
                out.push(Token {
                    kind: TokenKind::Ident,
                    span: word,
                    quoted: false,
                });
            }
            continue;
        }
        // Two-char symbols first.
        if i + 1 < bytes.len() {
            let two = &bytes[i..i + 2];
            let kind = match two {
                b"!=" | b"<>" => Some(TokenKind::Neq),
                b"<=" => Some(TokenKind::Lte),
                b">=" => Some(TokenKind::Gte),
                b"||" => Some(TokenKind::Concat),
                _ => None,
            };
            if let Some(kind) = kind {
                out.push(Token {
                    kind,
                    span: slice_text(bytes, i, i + 2),
                    quoted: false,
                });
                i += 2;
                continue;
            }
        }
        let kind = match c {
            b'(' => TokenKind::LParen,
            b')' => TokenKind::RParen,
            b',' => TokenKind::Comma,
            b';' => TokenKind::Semicolon,
            b'.' => TokenKind::Dot,
            b'*' => TokenKind::Star,
            b'=' => TokenKind::Eq,
            b'<' => TokenKind::Lt,
            b'>' => TokenKind::Gt,
            b'+' => TokenKind::Plus,
            b'-' => TokenKind::Minus,
            b'/' => TokenKind::Slash,
            b'%' => TokenKind::Percent,
            _ => return Err(Error::BadChar),
        };
        out.push(Token {
            kind,
            span: slice_text(bytes, i, i + 1),
            quoted: false,
        });
        i += 1;
    }
    out.push(Token {
        kind: TokenKind::Eof,
        span: String::new(),
        quoted: false,
    });
    Ok(out)
}

/// Collapses SQL string-literal `''` doubling into single quotes.
///
/// 对应 Go: `UnescapeText`.
pub fn unescape_text(span: &str) -> String {
    if !span.contains("''") {
        return span.to_string();
    }
    let bytes = span.as_bytes();
    let mut b = String::with_capacity(span.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' && i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
            b.push('\'');
            i += 2;
        } else {
            // Preserve valid UTF-8 sequences byte-for-byte.
            let ch = span[i..].chars().next().unwrap_or('\0');
            b.push(ch);
            i += ch.len_utf8();
        }
    }
    b
}

/// Decodes a validated hex span into bytes. Invalid hex (or an odd length)
/// returns [`Error::BadBlob`].
///
/// 对应 Go: `DecodeBlob`.
pub fn decode_blob(hex: &str) -> Result<Vec<u8>> {
    let bytes = hex.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(Error::BadBlob);
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0]).ok_or(Error::BadBlob)?;
        let lo = hex_nibble(pair[1]).ok_or(Error::BadBlob)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}
