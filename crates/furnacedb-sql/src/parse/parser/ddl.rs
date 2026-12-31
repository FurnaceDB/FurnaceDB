//! Parser methods for DDL statements.

use super::*;

impl Parser<'_> {
    pub(super) fn parse_col_type(&mut self) -> Result<(ColType, u16)> {
        let t = self.expect(TokenKind::Ident)?;
        let span = &t.span;
        if ascii_equal_fold(span, "integer") || ascii_equal_fold(span, "int") {
            return Ok((ColType::Integer, 0));
        }
        if ascii_equal_fold(span, "real")
            || ascii_equal_fold(span, "float")
            || ascii_equal_fold(span, "double")
        {
            return Ok((ColType::Real, 0));
        }
        if ascii_equal_fold(span, "text")
            || ascii_equal_fold(span, "varchar")
            || ascii_equal_fold(span, "char")
            || ascii_equal_fold(span, "string")
        {
            return Ok((ColType::Text, 0));
        }
        if ascii_equal_fold(span, "blob") {
            return Ok((ColType::Blob, 0));
        }
        if ascii_equal_fold(span, "vector") {
            // VECTOR(n): dimensions are mandatory and range-checked here so a
            // bare VECTOR or VECTOR(0) fails at parse time, loudly.
            self.expect(TokenKind::LParen)?;
            let dt = self.expect(TokenKind::Integer)?;
            let dims = dt.span.parse::<u32>().map_err(|_| Error::BadLiteral)?;
            self.expect(TokenKind::RParen)?;
            if dims == 0 || dims as usize > MAX_DIMS {
                return Err(Error::BadLiteral);
            }
            return Ok((ColType::Vector, dims as u16));
        }
        Err(Error::UnexpectedToken)
    }
    pub(super) fn parse_literal(&mut self) -> Result<Literal> {
        let t = self.next();
        match t.kind {
            TokenKind::KwNull => Ok(Literal::Null),
            TokenKind::Integer => {
                let v = t.span.parse::<i64>().map_err(|_| Error::BadLiteral)?;
                Ok(Literal::Integer(v))
            }
            TokenKind::Real => {
                let v = t.span.parse::<f64>().map_err(|_| Error::BadLiteral)?;
                if !v.is_finite() {
                    return Err(Error::BadLiteral);
                }
                Ok(Literal::Real(v))
            }
            TokenKind::Text => Ok(Literal::Text(unescape_text(&t.span))),
            TokenKind::Blob => Ok(Literal::Blob(decode_blob(&t.span)?)),
            _ => Err(Error::UnexpectedToken),
        }
    }
    pub(super) fn parse_create_index(&mut self, unique: bool) -> Result<CreateIndex> {
        // CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (cols).
        // (Dispatcher already consumed CREATE [+ UNIQUE].)
        self.expect(TokenKind::KwIndex)?;
        let mut ine = false;
        let peek = self.peek();
        if peek.kind == TokenKind::Ident && !peek.quoted && ascii_equal_fold(&peek.span, "if") {
            self.next();
            self.expect(TokenKind::KwNot)?;
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ine = true;
        }
        let name = self.parse_ident()?;
        // ON is a keyword (JOIN ... ON); accept it directly.
        if !self.eat(TokenKind::KwOn) {
            let on = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&on.span, "on") {
                return Err(Error::UnexpectedToken);
            }
        }
        let table = self.parse_ident()?;
        self.expect(TokenKind::LParen)?;
        let mut cols: Vec<String> = Vec::with_capacity(2);
        loop {
            cols.push(self.parse_ident()?);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.expect(TokenKind::RParen)?;
        if cols.is_empty() || cols.len() > 32 {
            return Err(Error::UnexpectedToken);
        }
        // Duplicate columns rejected (ambiguous prefix semantics).
        for a in 0..cols.len() {
            for b in (a + 1)..cols.len() {
                if cols[a] == cols[b] {
                    return Err(Error::UnexpectedToken);
                }
            }
        }
        Ok(CreateIndex {
            unique,
            name,
            table,
            cols,
            if_not_exists: ine,
        })
    }
    pub(super) fn parse_create_vector_index(&mut self) -> Result<CreateVectorIndex> {
        // CREATE VECTOR INDEX [IF NOT EXISTS] name ON table (col)
        //   [LISTS n] [METRIC name] [NPROBE k] [QUANTIZE name]
        // (Dispatcher already consumed CREATE; VECTOR/INDEX are contextual.)
        let peek = self.peek();
        if peek.kind != TokenKind::Ident || peek.quoted || !ascii_equal_fold(&peek.span, "vector") {
            return Err(Error::UnexpectedToken);
        }
        self.pos += 1;
        self.expect(TokenKind::KwIndex)?;
        let mut ine = false;
        if self.eat_word("if") {
            self.expect(TokenKind::KwNot)?;
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ine = true;
        }
        let name = self.parse_ident()?;
        if !self.eat(TokenKind::KwOn) {
            let on = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&on.span, "on") {
                return Err(Error::UnexpectedToken);
            }
        }
        let table = self.parse_ident()?;
        self.expect(TokenKind::LParen)?;
        let col = self.parse_ident()?;
        self.expect(TokenKind::RParen)?;
        // Single vector column only (multi-column similarity is out of scope).
        let mut lists: u32 = 8;
        let mut nprobe: Option<u32> = None;
        let mut metric = vec_glue::default_metric();
        let mut quant = vec_glue::default_quant();
        let (mut seen_lists, mut seen_metric, mut seen_nprobe, mut seen_quant) =
            (false, false, false, false);
        loop {
            if self.eat_word("lists") {
                if seen_lists {
                    return Err(Error::UnexpectedToken);
                }
                seen_lists = true;
                let t = self.expect(TokenKind::Integer)?;
                let n = t.span.parse::<u64>().map_err(|_| Error::BadLiteral)?;
                if n == 0 || n > MAX_LISTS as u64 {
                    return Err(Error::BadLiteral);
                }
                lists = n as u32;
            } else if self.eat_word("metric") {
                if seen_metric {
                    return Err(Error::UnexpectedToken);
                }
                seen_metric = true;
                let t = self.expect(TokenKind::Ident)?;
                let Some(m) = vec_glue::parse_metric(&t.span) else {
                    return Err(Error::BadLiteral);
                };
                metric = m;
            } else if self.eat_word("nprobe") {
                if seen_nprobe {
                    return Err(Error::UnexpectedToken);
                }
                seen_nprobe = true;
                let t = self.expect(TokenKind::Integer)?;
                let n = t.span.parse::<u64>().map_err(|_| Error::BadLiteral)?;
                if n > u32::MAX as u64 {
                    return Err(Error::BadLiteral);
                }
                nprobe = Some(n as u32);
            } else if self.eat_word("quantize") {
                if seen_quant {
                    return Err(Error::UnexpectedToken);
                }
                seen_quant = true;
                let t = self.expect(TokenKind::Ident)?;
                let Some(q) = vec_glue::parse_quant(&t.span) else {
                    return Err(Error::BadLiteral);
                };
                quant = q;
            } else {
                break;
            }
        }
        let np = nprobe.unwrap_or_else(|| lists.min(4));
        if np == 0 || np > lists {
            return Err(Error::BadLiteral);
        }
        Ok(CreateVectorIndex {
            name,
            table,
            col,
            lists,
            nprobe: np,
            metric,
            quant,
            if_not_exists: ine,
        })
    }
    pub(super) fn parse_reindex(&mut self) -> Result<Reindex> {
        // REINDEX INDEX name (INDEX is the real keyword here).
        self.expect(TokenKind::KwIndex)?;
        let name = self.parse_ident()?;
        Ok(Reindex { name })
    }
    pub(super) fn parse_drop_index(&mut self) -> Result<DropIndex> {
        self.expect(TokenKind::KwDrop)?;
        self.expect(TokenKind::KwIndex)?;
        let mut ie = false;
        let peek = self.peek();
        if peek.kind == TokenKind::Ident && !peek.quoted && ascii_equal_fold(&peek.span, "if") {
            self.next();
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ie = true;
        }
        let name = self.parse_ident()?;
        Ok(DropIndex {
            name,
            if_exists: ie,
        })
    }
    pub(super) fn parse_create_skip_index(&mut self) -> Result<CreateSkipIndex> {
        // CREATE SKIP INDEX [IF NOT EXISTS] name ON table (col) TYPE kind
        // (Dispatcher already consumed CREATE; SKIP is contextual.)
        let peek = self.peek();
        if peek.kind != TokenKind::Ident || peek.quoted || !ascii_equal_fold(&peek.span, "skip") {
            return Err(Error::UnexpectedToken);
        }
        self.pos += 1;
        self.expect(TokenKind::KwIndex)?;
        let mut ine = false;
        if self.eat_word("if") {
            self.expect(TokenKind::KwNot)?;
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ine = true;
        }
        let name = self.parse_ident()?;
        if !self.eat(TokenKind::KwOn) {
            let on = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&on.span, "on") {
                return Err(Error::UnexpectedToken);
            }
        }
        let table = self.parse_ident()?;
        self.expect(TokenKind::LParen)?;
        let column = self.parse_ident()?;
        self.expect(TokenKind::RParen)?;
        if !self.eat_word("type") {
            return Err(Error::UnexpectedToken);
        }
        let k = self.expect(TokenKind::Ident)?;
        let kind = if ascii_equal_fold(&k.span, "minmax") {
            SkipIndexKind::MinMax
        } else if ascii_equal_fold(&k.span, "bloom_filter")
            || ascii_equal_fold(&k.span, "bloomfilter")
        {
            SkipIndexKind::BloomFilter
        } else {
            return Err(Error::UnexpectedToken);
        };
        Ok(CreateSkipIndex {
            name,
            table,
            column,
            kind,
            if_not_exists: ine,
        })
    }

    pub(super) fn parse_drop_skip_index(&mut self) -> Result<DropSkipIndex> {
        self.expect(TokenKind::KwDrop)?;
        if !self.eat_word("skip") {
            return Err(Error::UnexpectedToken);
        }
        self.expect(TokenKind::KwIndex)?;
        let mut ie = false;
        if self.eat_word("if") {
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ie = true;
        }
        let name = self.parse_ident()?;
        if !self.eat(TokenKind::KwOn) {
            let on = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&on.span, "on") {
                return Err(Error::UnexpectedToken);
            }
        }
        let table = self.parse_ident()?;
        Ok(DropSkipIndex {
            name,
            table,
            if_exists: ie,
        })
    }

    pub(super) fn parse_create_table(&mut self) -> Result<CreateTable> {
        self.expect(TokenKind::KwCreate)?;
        self.expect(TokenKind::KwTable)?;
        // Optional IF NOT EXISTS (EXISTS lexes as a plain ident; quoted "if"
        // stays a table name).
        let mut ine = false;
        let peek = self.peek();
        if peek.kind == TokenKind::Ident && !peek.quoted && ascii_equal_fold(&peek.span, "if") {
            self.next();
            self.expect(TokenKind::KwNot)?;
            let ex = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&ex.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ine = true;
        }
        let name = self.parse_ident()?;
        self.expect(TokenKind::LParen)?;
        let mut cols: Vec<ColDef> = Vec::with_capacity(4);
        let mut table_pk: Option<String> = None;
        let mut first = true;
        while !self.eat(TokenKind::RParen) {
            if !first {
                self.expect(TokenKind::Comma)?;
            }
            first = false;
            if self.at(TokenKind::KwPrimary) {
                // Table-level PRIMARY KEY (col).
                self.next();
                self.expect(TokenKind::KwKey)?;
                self.expect(TokenKind::LParen)?;
                if table_pk.is_some() {
                    return Err(Error::UnexpectedToken);
                }
                let pk_name = self.parse_ident()?;
                table_pk = Some(pk_name);
                self.expect(TokenKind::RParen)?;
                continue;
            }
            let cname = self.parse_ident()?;
            let (ctype, vec_dims) = self.parse_col_type()?;
            let mut not_null = false;
            let mut pk = false;
            let mut def: Option<Literal> = None;
            loop {
                if self.eat(TokenKind::KwPrimary) {
                    self.expect(TokenKind::KwKey)?;
                    pk = true;
                    not_null = true;
                } else if self.eat(TokenKind::KwNot) {
                    self.expect(TokenKind::KwNull)?;
                    not_null = true;
                } else if self.at(TokenKind::KwNull) {
                    self.next(); // explicit NULL = nullable, the default
                } else if self.eat(TokenKind::KwDefault) {
                    if !Literal::is_literal_start_kind(self.peek().kind) {
                        return Err(Error::UnexpectedToken);
                    }
                    // Unary minus on numeric defaults: -5 (kept for grammar
                    // parity with Go; the literal-start guard above mirrors it).
                    if self.at(TokenKind::Minus) {
                        self.next();
                        let lt = self.next();
                        if lt.kind == TokenKind::Integer {
                            let v = lt.span.parse::<i64>().map_err(|_| Error::BadLiteral)?;
                            if v == i64::MIN {
                                return Err(Error::BadLiteral);
                            }
                            def = Some(Literal::Integer(-v));
                        } else if lt.kind == TokenKind::Real {
                            let v = lt.span.parse::<f64>().map_err(|_| Error::BadLiteral)?;
                            def = Some(Literal::Real(-v));
                        } else {
                            return Err(Error::UnexpectedToken);
                        }
                    } else {
                        def = Some(self.parse_literal()?);
                    }
                } else {
                    break;
                }
            }
            cols.push(ColDef {
                name: cname,
                ctype,
                vec_dims,
                not_null,
                pk,
                default: def,
            });
        }
        // Fold table-level PK into the column.
        if let Some(pk_name) = table_pk {
            let mut found = false;
            for c in cols.iter_mut() {
                if c.name == pk_name {
                    if c.pk {
                        return Err(Error::UnexpectedToken); // dual PK
                    }
                    c.pk = true;
                    c.not_null = true;
                    found = true;
                }
            }
            if !found {
                return Err(Error::UnexpectedToken);
            }
        }
        if cols.is_empty() {
            return Err(Error::UnexpectedToken);
        }
        Ok(CreateTable {
            name,
            cols,
            if_not_exists: ine,
        })
    }
    pub(super) fn parse_drop_table(&mut self) -> Result<DropTable> {
        self.expect(TokenKind::KwDrop)?;
        self.expect(TokenKind::KwTable)?;
        let mut ie = false;
        let peek = self.peek();
        if peek.kind == TokenKind::Ident && !peek.quoted && ascii_equal_fold(&peek.span, "if") {
            self.next();
            // EXISTS is not a keyword, so accept ident "exists" here.
            let t = self.expect(TokenKind::Ident)?;
            if !ascii_equal_fold(&t.span, "exists") {
                return Err(Error::UnexpectedToken);
            }
            ie = true;
        }
        let name = self.parse_ident()?;
        Ok(DropTable {
            name,
            if_exists: ie,
        })
    }
}
