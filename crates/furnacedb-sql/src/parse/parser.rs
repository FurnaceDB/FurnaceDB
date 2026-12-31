//! Recursive-descent SQL parser.
//!
//! Entry points live in the parent `parse` module; this module owns token
//! cursor movement and expression nesting accounting.

use super::*;
use crate::lex::{ascii_equal_fold, decode_blob, unescape_text};

mod ddl;
mod dml;
mod expr;
mod lock;
mod select;
use crate::vec_glue::{self, MAX_DIMS, MAX_LISTS};

/// Maximum nesting depth of parentheses, call arguments, unary operators and
/// NOT. Kept conservative (32) because each logical level crosses the whole
/// precedence chain; hostile SQL returns `Error::NestingTooDeep` instead of
/// exhausting a 2 MiB test/worker thread stack.
pub(super) const MAX_EXPR_DEPTH: usize = 32;

pub(super) struct Parser<'a> {
    pub(super) toks: &'a [Token],
    pub(super) pos: usize,
    depth: usize,
}

impl<'a> Parser<'a> {
    pub(super) fn new(toks: &'a [Token], pos: usize) -> Parser<'a> {
        Parser {
            toks,
            pos,
            depth: 0,
        }
    }

    fn with_nesting<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(Error::NestingTooDeep);
        }
        self.depth += 1;
        let res = f(self);
        self.depth -= 1;
        res
    }

    fn peek(&self) -> Token {
        if self.pos >= self.toks.len() {
            Token {
                kind: TokenKind::Eof,
                span: String::new(),
                quoted: false,
            }
        } else {
            self.toks[self.pos].clone()
        }
    }

    fn next(&mut self) -> Token {
        let t = self.peek();
        if t.kind != TokenKind::Eof {
            self.pos += 1;
        }
        t
    }

    pub(super) fn at(&self, k: TokenKind) -> bool {
        self.peek().kind == k
    }

    pub(super) fn eat(&mut self, k: TokenKind) -> bool {
        if self.at(k) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, k: TokenKind) -> Result<Token> {
        let t = self.peek();
        if t.kind == TokenKind::Eof {
            return Err(Error::UnexpectedEof);
        }
        if t.kind != k {
            return Err(Error::UnexpectedToken);
        }
        Ok(self.next())
    }

    fn parse_ident(&mut self) -> Result<String> {
        let t = self.expect(TokenKind::Ident)?;
        Ok(t.span)
    }

    fn parse_opt_alias(&mut self) -> Result<Option<String>> {
        if self.eat(TokenKind::KwAs) {
            return Ok(Some(self.parse_ident()?));
        }
        if self.at(TokenKind::Ident) {
            return Ok(Some(self.next().span));
        }
        Ok(None)
    }

    pub(super) fn parse_stmt(&mut self) -> Result<Stmt> {
        let t = self.peek();
        if t.kind == TokenKind::Ident && !t.quoted && ascii_equal_fold(&t.span, "lock") {
            return self.parse_lock_table();
        }
        match t.kind {
            TokenKind::KwCreate => {
                // CREATE [UNIQUE] INDEX ... vs CREATE TABLE ...
                if self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwUnique
                {
                    self.next();
                    self.next();
                    let ci = self.parse_create_index(true)?;
                    return Ok(Stmt::CreateIndex(ci));
                }
                if self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwIndex
                {
                    self.next();
                    let ci = self.parse_create_index(false)?;
                    return Ok(Stmt::CreateIndex(ci));
                }
                // CREATE VECTOR INDEX ... (both contextual idents, no keywords).
                if self.pos + 2 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::Ident
                    && !self.toks[self.pos + 1].quoted
                    && ascii_equal_fold(&self.toks[self.pos + 1].span, "vector")
                    && self.toks[self.pos + 2].kind == TokenKind::KwIndex
                {
                    self.next();
                    let cvi = self.parse_create_vector_index()?;
                    return Ok(Stmt::CreateVectorIndex(cvi));
                }
                // CREATE SKIP INDEX ... (SKIP is contextual).
                if self.pos + 2 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::Ident
                    && !self.toks[self.pos + 1].quoted
                    && ascii_equal_fold(&self.toks[self.pos + 1].span, "skip")
                    && self.toks[self.pos + 2].kind == TokenKind::KwIndex
                {
                    self.next();
                    let si = self.parse_create_skip_index()?;
                    return Ok(Stmt::CreateSkipIndex(si));
                }
                let ct = self.parse_create_table()?;
                Ok(Stmt::CreateTable(ct))
            }
            TokenKind::KwDrop => {
                if self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwIndex
                {
                    let di = self.parse_drop_index()?;
                    return Ok(Stmt::DropIndex(di));
                }
                if self.pos + 2 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::Ident
                    && !self.toks[self.pos + 1].quoted
                    && ascii_equal_fold(&self.toks[self.pos + 1].span, "skip")
                    && self.toks[self.pos + 2].kind == TokenKind::KwIndex
                {
                    let di = self.parse_drop_skip_index()?;
                    return Ok(Stmt::DropSkipIndex(di));
                }
                let dt = self.parse_drop_table()?;
                Ok(Stmt::DropTable(dt))
            }
            TokenKind::KwInsert => Ok(Stmt::Insert(self.parse_insert()?)),
            TokenKind::KwUpdate => Ok(Stmt::Update(self.parse_update()?)),
            TokenKind::KwDelete => Ok(Stmt::Delete(self.parse_delete()?)),
            TokenKind::KwBegin => {
                self.next();
                self.eat(TokenKind::KwTransaction);
                let peek = self.peek();
                if peek.kind == TokenKind::Ident
                    && !peek.quoted
                    && ascii_equal_fold(&peek.span, "serializable")
                {
                    self.next();
                    Ok(Stmt::BeginSerializable)
                } else {
                    Ok(Stmt::Begin)
                }
            }
            TokenKind::KwCommit => {
                self.next();
                self.eat(TokenKind::KwTransaction);
                Ok(Stmt::Commit)
            }
            TokenKind::KwRollback => {
                self.next();
                let peek = self.peek();
                if peek.kind == TokenKind::Ident && ascii_equal_fold(&peek.span, "to") {
                    self.next();
                    let name = self.parse_ident()?;
                    return Ok(Stmt::RollbackTo(name));
                }
                self.eat(TokenKind::KwTransaction);
                Ok(Stmt::Rollback)
            }
            TokenKind::KwSavepoint => {
                self.next();
                let name = self.parse_ident()?;
                Ok(Stmt::Savepoint(name))
            }
            TokenKind::KwExplain => {
                self.next();
                // Optional contextual ANALYZE (not a keyword).
                let mut analyze = false;
                let peek = self.peek();
                if peek.kind == TokenKind::Ident
                    && !peek.quoted
                    && ascii_equal_fold(&peek.span, "analyze")
                {
                    self.next();
                    analyze = true;
                }
                let sel = self.parse_select()?;
                Ok(Stmt::Explain(Explain { sel, analyze }))
            }
            TokenKind::KwRelease => {
                self.next();
                // Optional SAVEPOINT keyword (Postgres-compatible).
                if self.peek().kind == TokenKind::KwSavepoint {
                    self.next();
                }
                let name = self.parse_ident()?;
                Ok(Stmt::ReleaseSp(name))
            }
            TokenKind::KwSelect | TokenKind::LParen => {
                let sel = self.parse_select()?;
                Ok(Stmt::Select(sel))
            }
            TokenKind::Ident => {
                // REINDEX is a contextual keyword (plain ident): `REINDEX INDEX name`.
                if !ascii_equal_fold(&t.span, "reindex") {
                    return Err(Error::UnexpectedToken);
                }
                self.next();
                let r = self.parse_reindex()?;
                Ok(Stmt::Reindex(r))
            }
            _ => Err(Error::UnexpectedToken),
        }
    }

    /// Eats a contextual (unquoted ident) keyword case-insensitively.
    fn eat_word(&mut self, word: &str) -> bool {
        let t = self.peek();
        if t.kind != TokenKind::Ident || t.quoted {
            return false;
        }
        if !ascii_equal_fold(&t.span, word) {
            return false;
        }
        self.pos += 1;
        true
    }
}
