//! Parser methods for DML statements.

use super::*;

impl Parser<'_> {
    pub(super) fn parse_insert(&mut self) -> Result<Insert> {
        self.expect(TokenKind::KwInsert)?;
        self.expect(TokenKind::KwInto)?;
        let table = self.parse_ident()?;
        let mut cols: Option<Vec<String>> = None;
        if self.eat(TokenKind::LParen) {
            let mut list: Vec<String> = Vec::with_capacity(2);
            if !self.at(TokenKind::RParen) {
                loop {
                    list.push(self.parse_ident()?);
                    if !self.eat(TokenKind::Comma) {
                        break;
                    }
                }
            }
            self.expect(TokenKind::RParen)?;
            cols = Some(list);
        }
        // INSERT..SELECT or VALUES.
        if self.at(TokenKind::KwSelect) {
            let sel = self.parse_select()?;
            return Ok(Insert {
                table,
                cols,
                rows: Vec::new(),
                select: Some(sel),
            });
        }
        self.expect(TokenKind::KwValues)?;
        let mut rows: Vec<Vec<Expr>> = Vec::with_capacity(2);
        loop {
            self.expect(TokenKind::LParen)?;
            let mut vals: Vec<Expr> = Vec::with_capacity(4);
            if !self.at(TokenKind::RParen) {
                loop {
                    vals.push(self.parse_or()?);
                    if !self.eat(TokenKind::Comma) {
                        break;
                    }
                }
            }
            self.expect(TokenKind::RParen)?;
            rows.push(vals);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        Ok(Insert {
            table,
            cols,
            rows,
            select: None,
        })
    }
    pub(super) fn parse_update(&mut self) -> Result<Update> {
        self.expect(TokenKind::KwUpdate)?;
        let table = self.parse_ident()?;
        let alias = self.parse_opt_alias()?;
        self.expect(TokenKind::KwSet)?;
        let mut sets: Vec<SetClause> = Vec::with_capacity(2);
        loop {
            let col = self.parse_ident()?;
            self.expect(TokenKind::Eq)?;
            let expr = self.parse_or()?;
            sets.push(SetClause { col, expr });
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        if sets.is_empty() {
            return Err(Error::UnexpectedToken);
        }
        let mut where_clause = None;
        if self.eat(TokenKind::KwWhere) {
            where_clause = Some(self.parse_or()?);
        }
        Ok(Update {
            table,
            alias,
            sets,
            where_clause,
        })
    }
    pub(super) fn parse_delete(&mut self) -> Result<Delete> {
        self.expect(TokenKind::KwDelete)?;
        self.expect(TokenKind::KwFrom)?;
        let table = self.parse_ident()?;
        let alias = self.parse_opt_alias()?;
        let mut where_clause = None;
        if self.eat(TokenKind::KwWhere) {
            where_clause = Some(self.parse_or()?);
        }
        Ok(Delete {
            table,
            alias,
            where_clause,
        })
    }
}
