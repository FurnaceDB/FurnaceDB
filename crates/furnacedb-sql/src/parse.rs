//! SQL abstract syntax tree and parser entry points.
//!
//! AST types live in `ast.rs`; lock-clause types in `lock.rs`; the
//! recursive-descent implementation lives under `parser.rs` + `parser/` and is
//! bounded by an expression nesting limit so hostile input cannot overflow the
//! stack.
//!
//! 对应 Go: `sql/sql_parse.go`
//! 对应 Zig: `src/sql/sql_parse.zig`

use crate::error::{Error, Result};
use crate::lex::{lex, Token, TokenKind};

mod ast;
mod lock;
mod parser;

pub use ast::*;
pub(crate) use lock::kv_lock_wait;
pub use lock::{LockTable, SelectLock, SelectLockStrength, SelectLockWait, TableLockMode};

/// One parsed statement wrapper.
///
/// 对应 Go: `Parsed`.
#[derive(Debug, Clone, PartialEq)]
pub struct Parsed {
    pub stmt: Stmt,
}

/// Parses one statement from `sql`. One trailing semicolon is allowed;
/// nothing may follow it. Empty input returns [`Error::EmptyStatement`].
///
/// 对应 Go: `Parse`.
pub fn parse(sql: &str) -> Result<Parsed> {
    let toks = lex(sql)?;
    let mut p = parser::Parser::new(&toks, 0);
    if p.at(TokenKind::Eof) || p.at(TokenKind::Semicolon) {
        return Err(Error::EmptyStatement);
    }
    let stmt = p.parse_stmt()?;
    p.eat(TokenKind::Semicolon);
    if !p.at(TokenKind::Eof) {
        return Err(Error::UnexpectedToken);
    }
    Ok(Parsed { stmt })
}

/// Parses one statement from a token stream (produced by [`lex`]), leaving
/// trailing tokens in place and advancing `pos`. Returns
/// [`Error::EmptyStatement`] when the next token is EOF.
///
/// 对应 Go: `ParseOne`.
pub fn parse_one(toks: &[Token], pos: &mut usize) -> Result<Parsed> {
    let mut p = parser::Parser::new(toks, *pos);
    if p.at(TokenKind::Eof) {
        return Err(Error::EmptyStatement);
    }
    let stmt = p.parse_stmt()?;
    *pos = p.pos;
    Ok(Parsed { stmt })
}
