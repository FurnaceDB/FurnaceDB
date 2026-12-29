//! Parser methods for expression precedence and primary expressions.

use super::*;

impl Parser<'_> {
    pub(super) fn parse_or(&mut self) -> Result<Expr> {
        let mut l = self.parse_and()?;
        while self.eat(TokenKind::KwOr) {
            let r = self.parse_and()?;
            l = Expr::Binary {
                op: BinOp::Or,
                left: Box::new(l),
                right: Box::new(r),
            };
        }
        Ok(l)
    }
    pub(super) fn parse_and(&mut self) -> Result<Expr> {
        let mut l = self.parse_not()?;
        while self.eat(TokenKind::KwAnd) {
            let r = self.parse_not()?;
            l = Expr::Binary {
                op: BinOp::And,
                left: Box::new(l),
                right: Box::new(r),
            };
        }
        Ok(l)
    }
    pub(super) fn parse_not(&mut self) -> Result<Expr> {
        if self.eat(TokenKind::KwNot) {
            let e = self.with_nesting(|p| p.parse_not())?;
            return Ok(Expr::Unary {
                op: UnOp::Not,
                expr: Box::new(e),
            });
        }
        self.parse_predicate()
    }
    pub(super) fn parse_predicate(&mut self) -> Result<Expr> {
        let mut l = self.parse_concat()?;
        loop {
            if self.eat(TokenKind::Eq) {
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op: BinOp::Eq,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Neq) {
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op: BinOp::Neq,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Lt) {
                // `< =` spaced pair (the lexer usually folds `<=` already).
                let op = if self.eat(TokenKind::Eq) {
                    BinOp::Lte
                } else {
                    BinOp::Lt
                };
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Lte) {
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op: BinOp::Lte,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Gt) {
                let op = if self.eat(TokenKind::Eq) {
                    BinOp::Gte
                } else {
                    BinOp::Gt
                };
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Gte) {
                let r = self.parse_concat()?;
                l = Expr::Binary {
                    op: BinOp::Gte,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::KwIs) {
                let not = self.eat(TokenKind::KwNot);
                // IS [NOT] NULL only (no IS TRUE/FALSE/DISTINCT FROM).
                self.expect(TokenKind::KwNull)?;
                l = if not {
                    Expr::IsNotNull(Box::new(l))
                } else {
                    Expr::IsNull(Box::new(l))
                };
            } else if self.at(TokenKind::KwLike)
                || (self.at(TokenKind::KwNot)
                    && self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwLike)
            {
                let mut not = false;
                if self.eat(TokenKind::KwNot) {
                    not = true;
                }
                self.expect(TokenKind::KwLike)?;
                let pat = self.parse_concat()?;
                l = Expr::Binary {
                    op: if not { BinOp::NotLike } else { BinOp::Like },
                    left: Box::new(l),
                    right: Box::new(pat),
                };
            } else if self.at(TokenKind::KwBetween)
                || (self.at(TokenKind::KwNot)
                    && self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwBetween)
            {
                let mut not = false;
                if self.eat(TokenKind::KwNot) {
                    not = true;
                }
                self.expect(TokenKind::KwBetween)?;
                let lo = self.parse_concat()?;
                self.expect(TokenKind::KwAnd)?;
                let hi = self.parse_concat()?;
                l = Expr::Between {
                    expr: Box::new(l),
                    lo: Box::new(lo),
                    hi: Box::new(hi),
                    not,
                };
            } else if self.at(TokenKind::KwIn)
                || (self.at(TokenKind::KwNot)
                    && self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::KwIn)
            {
                let mut not = false;
                if self.eat(TokenKind::KwNot) {
                    not = true;
                }
                self.expect(TokenKind::KwIn)?;
                self.expect(TokenKind::LParen)?;
                let mut list: Vec<Expr> = Vec::with_capacity(2);
                if !self.at(TokenKind::RParen) {
                    loop {
                        list.push(self.parse_concat()?);
                        if !self.eat(TokenKind::Comma) {
                            break;
                        }
                    }
                }
                self.expect(TokenKind::RParen)?;
                l = Expr::InList {
                    expr: Box::new(l),
                    list,
                    not,
                };
            } else {
                break;
            }
        }
        Ok(l)
    }
    pub(super) fn parse_concat(&mut self) -> Result<Expr> {
        let mut l = self.parse_add()?;
        while self.eat(TokenKind::Concat) {
            let r = self.parse_add()?;
            l = Expr::Binary {
                op: BinOp::Concat,
                left: Box::new(l),
                right: Box::new(r),
            };
        }
        Ok(l)
    }
    pub(super) fn parse_add(&mut self) -> Result<Expr> {
        let mut l = self.parse_mul()?;
        loop {
            if self.eat(TokenKind::Plus) {
                let r = self.parse_mul()?;
                l = Expr::Binary {
                    op: BinOp::Add,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Minus) {
                let r = self.parse_mul()?;
                l = Expr::Binary {
                    op: BinOp::Sub,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else {
                break;
            }
        }
        Ok(l)
    }
    pub(super) fn parse_mul(&mut self) -> Result<Expr> {
        let mut l = self.parse_unary()?;
        loop {
            if self.eat(TokenKind::Star) {
                let r = self.parse_unary()?;
                l = Expr::Binary {
                    op: BinOp::Mul,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Slash) {
                let r = self.parse_unary()?;
                l = Expr::Binary {
                    op: BinOp::Div,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else if self.eat(TokenKind::Percent) {
                let r = self.parse_unary()?;
                l = Expr::Binary {
                    op: BinOp::Mod,
                    left: Box::new(l),
                    right: Box::new(r),
                };
            } else {
                break;
            }
        }
        Ok(l)
    }
    pub(super) fn parse_unary(&mut self) -> Result<Expr> {
        if self.eat(TokenKind::Minus) {
            let e = self.with_nesting(|p| p.parse_unary())?;
            return Ok(Expr::Unary {
                op: UnOp::Neg,
                expr: Box::new(e),
            });
        }
        if self.eat(TokenKind::Plus) {
            return self.with_nesting(|p| p.parse_unary());
        }
        self.parse_primary()
    }
    pub(super) fn parse_primary(&mut self) -> Result<Expr> {
        let t = self.peek();
        match t.kind {
            TokenKind::KwNull
            | TokenKind::Integer
            | TokenKind::Real
            | TokenKind::Text
            | TokenKind::Blob => Ok(Expr::Literal(self.parse_literal()?)),
            TokenKind::LParen => {
                self.next();
                let e = self.with_nesting(|p| p.parse_or())?;
                self.expect(TokenKind::RParen)?;
                Ok(e)
            }
            TokenKind::Star => {
                self.next();
                Ok(Expr::Star)
            }
            TokenKind::Ident => {
                // Function call, aggregate, or column ref.
                if self.pos + 1 < self.toks.len()
                    && self.toks[self.pos + 1].kind == TokenKind::LParen
                {
                    return self.with_nesting(|p| p.parse_call());
                }
                let name = self.next().span;
                if self.eat(TokenKind::Dot) {
                    if self.at(TokenKind::Star) {
                        self.next();
                        return Ok(Expr::TableStar(name));
                    }
                    let col = self.parse_ident()?;
                    return Ok(Expr::Column(ColumnRef {
                        table: Some(name),
                        name: col,
                    }));
                }
                Ok(Expr::Column(ColumnRef { table: None, name }))
            }
            _ => Err(Error::UnexpectedToken),
        }
    }
    pub(super) fn parse_call(&mut self) -> Result<Expr> {
        let name = self.next().span;
        self.expect(TokenKind::LParen)?;
        // COUNT(*) special form.
        if let Some(f) = agg_name(&name) {
            if self.eat(TokenKind::Star) {
                self.expect(TokenKind::RParen)?;
                if f != AggFunc::Count {
                    return Err(Error::UnexpectedToken); // only COUNT(*)
                }
                return Ok(Expr::Agg(AggExpr {
                    func: AggFunc::Count,
                    arg: None,
                    star: true,
                }));
            }
        }
        let mut args: Vec<Expr> = Vec::with_capacity(2);
        if !self.at(TokenKind::RParen) {
            loop {
                args.push(self.parse_or()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(TokenKind::RParen)?;
        if let Some(f) = agg_name(&name) {
            if args.len() != 1 {
                return Err(Error::UnexpectedToken);
            }
            return Ok(Expr::Agg(AggExpr {
                func: f,
                arg: Some(Box::new(args.remove(0))),
                star: false,
            }));
        }
        Ok(Expr::Func(FuncCall { name, args }))
    }
}

pub(super) fn agg_name(name: &str) -> Option<AggFunc> {
    if ascii_equal_fold(name, "count") {
        Some(AggFunc::Count)
    } else if ascii_equal_fold(name, "sum") {
        Some(AggFunc::Sum)
    } else if ascii_equal_fold(name, "min") {
        Some(AggFunc::Min)
    } else if ascii_equal_fold(name, "max") {
        Some(AggFunc::Max)
    } else if ascii_equal_fold(name, "avg") {
        Some(AggFunc::Avg)
    } else {
        None
    }
}
