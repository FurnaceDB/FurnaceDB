//! Parser methods for SELECT and table references.

use super::*;

impl Parser<'_> {
    pub(super) fn parse_select(&mut self) -> Result<Select> {
        self.expect(TokenKind::KwSelect)?;
        let distinct = self.eat(TokenKind::KwDistinct);
        let mut items: Vec<SelectItem> = Vec::with_capacity(3);
        loop {
            if self.eat(TokenKind::Star) {
                items.push(SelectItem::Star);
            } else if self.at(TokenKind::Ident)
                && self.pos + 1 < self.toks.len()
                && self.toks[self.pos + 1].kind == TokenKind::Dot
            {
                // Could be t.* or t.col: ident DOT (star|ident).
                let tname = self.next().span;
                self.expect(TokenKind::Dot)?;
                if self.eat(TokenKind::Star) {
                    items.push(SelectItem::TableStar(tname));
                } else {
                    let cname = self.parse_ident()?;
                    let expr = Expr::Column(ColumnRef {
                        table: Some(tname),
                        name: cname,
                    });
                    let alias = self.parse_opt_alias()?;
                    items.push(SelectItem::Expr { expr, alias });
                }
            } else {
                let expr = self.parse_or()?;
                let alias = self.parse_opt_alias()?;
                items.push(SelectItem::Expr { expr, alias });
            }
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        if items.is_empty() {
            return Err(Error::UnexpectedToken);
        }
        let mut from: Vec<TableRef> = Vec::with_capacity(1);
        if self.eat(TokenKind::KwFrom) {
            loop {
                from.push(self.parse_table_ref()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        let mut where_clause = None;
        if self.eat(TokenKind::KwWhere) {
            where_clause = Some(self.parse_or()?);
        }
        let mut group_by: Vec<Expr> = Vec::new();
        if self.eat(TokenKind::KwGroup) {
            self.expect(TokenKind::KwBy)?;
            let mut gb: Vec<Expr> = Vec::with_capacity(2);
            loop {
                gb.push(self.parse_or()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            group_by = gb;
        }
        let mut having = None;
        if self.eat(TokenKind::KwHaving) {
            having = Some(self.parse_or()?);
        }
        let mut order_by: Vec<OrderItem> = Vec::new();
        if self.eat(TokenKind::KwOrder) {
            self.expect(TokenKind::KwBy)?;
            let mut ob: Vec<OrderItem> = Vec::with_capacity(2);
            loop {
                let expr = self.parse_or()?;
                let mut desc = false;
                if self.eat(TokenKind::KwDesc) {
                    desc = true;
                } else {
                    self.eat(TokenKind::KwAsc);
                }
                ob.push(OrderItem { expr, desc });
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            order_by = ob;
        }
        let mut limit: Option<i64> = None;
        let mut offset: Option<i64> = None;
        if self.eat(TokenKind::KwLimit) {
            let l = self.parse_limit_int()?;
            limit = Some(l);
            if self.eat(TokenKind::Comma) {
                // MySQL form: LIMIT offset, count.
                offset = limit;
                limit = Some(self.parse_limit_int()?);
            } else if self.eat(TokenKind::KwOffset) {
                offset = Some(self.parse_limit_int()?);
            }
        } else if self.eat(TokenKind::KwOffset) {
            offset = Some(self.parse_limit_int()?);
        }
        let mut lock: Option<SelectLock> = None;
        if self.eat(TokenKind::KwFor) {
            let strength = if self.eat(TokenKind::KwUpdate) {
                SelectLockStrength::Update
            } else if self.eat_word("share") {
                SelectLockStrength::Share
            } else {
                return Err(Error::UnexpectedToken);
            };
            let wait = self.parse_lock_wait()?;
            lock = Some(SelectLock { strength, wait });
        }
        let for_update = lock.is_some();
        Ok(Select {
            distinct,
            items,
            from,
            where_clause,
            group_by,
            having,
            order_by,
            limit,
            offset,
            for_update,
            lock,
        })
    }
    pub(super) fn parse_limit_int(&mut self) -> Result<i64> {
        let neg = self.eat(TokenKind::Minus);
        let t = self.expect(TokenKind::Integer)?;
        let v = t.span.parse::<i64>().map_err(|_| Error::BadLiteral)?;
        if neg {
            if v == i64::MIN {
                return Err(Error::BadLiteral);
            }
            return Ok(-v);
        }
        Ok(v)
    }
    pub(super) fn parse_table_ref(&mut self) -> Result<TableRef> {
        let table = self.parse_ident()?;
        let alias = self.parse_opt_alias()?;
        let mut joins: Vec<Join> = Vec::with_capacity(1);
        loop {
            self.eat(TokenKind::KwInner); // optional INNER
            if !self.eat(TokenKind::KwJoin) {
                break;
            }
            let jt = self.parse_ident()?;
            let ja = self.parse_opt_alias()?;
            self.expect(TokenKind::KwOn)?;
            let on = self.parse_or()?;
            joins.push(Join {
                table: jt,
                alias: ja,
                on,
            });
        }
        Ok(TableRef {
            table,
            alias,
            joins,
        })
    }
}
