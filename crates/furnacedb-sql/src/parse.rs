//! SQL parser and abstract syntax tree.
//!
//! 对应 Go: `sql/sql_parse.go`
//! 对应 Zig: `src/sql/sql_parse.zig`

use crate::error::{Error, Result};
use crate::lex::{ascii_equal_fold, decode_blob, lex, unescape_text, Token, TokenKind};
use crate::vec_glue::{self, Metric, Quant, MAX_DIMS, MAX_LISTS};

/// Declared storage type of a table column (synonyms folded at parse time).
///
/// 对应 Go: `ColType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColType {
    Integer,
    Real,
    Text,
    Blob,
    Vector,
}

/// A SQL literal value: NULL, integer, real, text, or blob.
///
/// 对应 Go: `Literal`.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Literal {
    pub(crate) fn is_literal_start_kind(k: TokenKind) -> bool {
        matches!(
            k,
            TokenKind::KwNull
                | TokenKind::Integer
                | TokenKind::Real
                | TokenKind::Text
                | TokenKind::Blob
        )
    }
}

/// One column definition in `CREATE TABLE`.
///
/// 对应 Go: `ColDef`.
#[derive(Debug, Clone, PartialEq)]
pub struct ColDef {
    pub name: String,
    pub ctype: ColType,
    /// `> 0` iff `ctype == ColType::Vector`.
    pub vec_dims: u16,
    pub not_null: bool,
    pub pk: bool,
    pub default: Option<Literal>,
}

/// Binary expression operator.
///
/// 对应 Go: `BinOp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
    Like,
    NotLike,
}

/// Unary expression operator.
///
/// 对应 Go: `UnOp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnOp {
    Neg,
    Not,
}

/// Aggregate function.
///
/// 对应 Go: `AggFunc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// A possibly-qualified column reference.
///
/// 对应 Go: `ColumnRef`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRef {
    pub table: Option<String>,
    pub name: String,
}

/// A scalar function call.
///
/// 对应 Go: `FuncCall`.
#[derive(Debug, Clone, PartialEq)]
pub struct FuncCall {
    pub name: String,
    pub args: Vec<Expr>,
}

/// An aggregate call: `COUNT(*)` has `arg == None` and `star == true`; all
/// other aggregates carry exactly one argument.
///
/// 对应 Go: `AggExpr`.
#[derive(Debug, Clone, PartialEq)]
pub struct AggExpr {
    pub func: AggFunc,
    pub arg: Option<Box<Expr>>,
    pub star: bool,
}

/// An expression node.
///
/// 对应 Go: `Expr`（Go 用 Kind + 并列字段；Rust 用枚举保证各变体数据合法）。
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Literal(Literal),
    Column(ColumnRef),
    Star,
    TableStar(String),
    Unary {
        op: UnOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Between {
        expr: Box<Expr>,
        lo: Box<Expr>,
        hi: Box<Expr>,
        not: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        not: bool,
    },
    Func(FuncCall),
    Agg(AggExpr),
}

/// One item in a `SELECT` list.
///
/// 对应 Go: `SelectItem`.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    Star,
    TableStar(String),
    Expr { expr: Expr, alias: Option<String> },
}

/// `[INNER] JOIN Table [[AS] alias] ON on`.
///
/// 对应 Go: `Join`.
#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    pub table: String,
    pub alias: Option<String>,
    pub on: Expr,
}

/// A `FROM` entry with its chained joins.
///
/// 对应 Go: `TableRef`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableRef {
    pub table: String,
    pub alias: Option<String>,
    pub joins: Vec<Join>,
}

/// One `ORDER BY` key.
///
/// 对应 Go: `OrderItem`.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderItem {
    pub expr: Expr,
    pub desc: bool,
}

/// Row-lock strength requested by a `FOR UPDATE` / `FOR SHARE` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectLockStrength {
    /// Exclusive write lock (`FOR UPDATE`).
    Update,
    /// Shared read lock (`FOR SHARE`).
    Share,
}

/// Wait policy attached to a `SELECT ... FOR ...` lock clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectLockWait {
    /// Default fail-fast behavior (`NOWAIT`).
    NoWait,
    /// Wait until the lock is granted (`WAIT FOREVER`).
    Forever,
    /// Wait up to the given number of milliseconds (`WAIT n`).
    TimeoutMillis(u64),
    /// Skip rows whose lock cannot be acquired immediately (`SKIP LOCKED`).
    SkipLocked,
}

/// Parsed `FOR UPDATE` / `FOR SHARE` row-lock clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectLock {
    pub strength: SelectLockStrength,
    pub wait: SelectLockWait,
}

/// Table-level lock strength for `LOCK TABLE ... IN ... MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLockMode {
    Share,
    Exclusive,
}

/// Parsed `LOCK TABLE name IN {SHARE|EXCLUSIVE} MODE [wait]` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockTable {
    pub table: String,
    pub mode: TableLockMode,
    pub wait: SelectLockWait,
}

/// Convert an AST wait policy into the KV lock manager wait policy.
pub(crate) fn kv_lock_wait(wait: SelectLockWait) -> furnacedb_kv::LockWait {
    match wait {
        SelectLockWait::NoWait | SelectLockWait::SkipLocked => furnacedb_kv::LockWait::NoWait,
        SelectLockWait::Forever => furnacedb_kv::LockWait::Forever,
        SelectLockWait::TimeoutMillis(ms) => {
            furnacedb_kv::LockWait::Timeout(std::time::Duration::from_millis(ms))
        }
    }
}

/// A full `SELECT` statement (also the source of `INSERT .. SELECT`).
///
/// 对应 Go: `Select`.
#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    pub distinct: bool,
    pub items: Vec<SelectItem>,
    pub from: Vec<TableRef>,
    pub where_clause: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    /// True when any locking clause (`FOR UPDATE` or `FOR SHARE`) is present.
    pub for_update: bool,
    /// Explicit row-lock clause details.
    pub lock: Option<SelectLock>,
}

/// `CREATE TABLE [IF NOT EXISTS] Name (Cols...)`.
///
/// 对应 Go: `CreateTable`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTable {
    pub name: String,
    pub cols: Vec<ColDef>,
    pub if_not_exists: bool,
}

/// `INSERT INTO Table [(Cols)] VALUES ... | SELECT ...`.
///
/// `cols` is `None` when no column list was written; `Some` (possibly empty)
/// when a parenthesized list was present. `select` is `None` for VALUES forms.
///
/// 对应 Go: `Insert`.
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    pub table: String,
    pub cols: Option<Vec<String>>,
    pub rows: Vec<Vec<Expr>>,
    pub select: Option<Select>,
}

/// One `Col = E` assignment in `UPDATE`.
///
/// 对应 Go: `SetClause`.
#[derive(Debug, Clone, PartialEq)]
pub struct SetClause {
    pub col: String,
    pub expr: Expr,
}

/// `UPDATE Table [[AS] Alias] SET Sets... [WHERE WhereClause]`.
///
/// 对应 Go: `Update`.
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    pub table: String,
    pub alias: Option<String>,
    pub sets: Vec<SetClause>,
    pub where_clause: Option<Expr>,
}

/// `DELETE FROM Table [[AS] Alias] [WHERE WhereClause]`.
///
/// 对应 Go: `Delete`.
#[derive(Debug, Clone, PartialEq)]
pub struct Delete {
    pub table: String,
    pub alias: Option<String>,
    pub where_clause: Option<Expr>,
}

/// `DROP TABLE [IF EXISTS] Name`.
///
/// 对应 Go: `DropTable`.
#[derive(Debug, Clone, PartialEq)]
pub struct DropTable {
    pub name: String,
    pub if_exists: bool,
}

/// `CREATE [UNIQUE] INDEX [IF NOT EXISTS] Name ON Table (Cols)`.
///
/// 对应 Go: `CreateIndex`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndex {
    pub unique: bool,
    pub name: String,
    pub table: String,
    pub cols: Vec<String>,
    pub if_not_exists: bool,
}

/// `DROP INDEX [IF EXISTS] Name`.
///
/// 对应 Go: `DropIndex`.
#[derive(Debug, Clone, PartialEq)]
pub struct DropIndex {
    pub name: String,
    pub if_exists: bool,
}

/// An `EXPLAIN` target: a planned `SELECT` plus whether to execute it
/// (`ANALYZE`).
///
/// 对应 Go: `Explain`.
#[derive(Debug, Clone, PartialEq)]
pub struct Explain {
    pub sel: Select,
    pub analyze: bool,
}

/// An IVF vector index definition (single vector column; never unique).
///
/// 对应 Go: `CreateVectorIndex`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateVectorIndex {
    pub name: String,
    pub table: String,
    pub col: String,
    pub lists: u32,
    pub nprobe: u32,
    pub metric: Metric,
    pub quant: Quant,
    pub if_not_exists: bool,
}

/// The target of a `REINDEX` statement.
///
/// 对应 Go: `Reindex`.
#[derive(Debug, Clone, PartialEq)]
pub struct Reindex {
    pub name: String,
}

/// One parsed SQL statement.
///
/// 对应 Go: `Stmt`.
#[derive(Debug, Clone, PartialEq)]
pub enum Stmt {
    CreateTable(CreateTable),
    DropTable(DropTable),
    Begin,
    /// `BEGIN [TRANSACTION] SERIALIZABLE`: strict-serializable transaction.
    BeginSerializable,
    Commit,
    Rollback,
    LockTable(LockTable),
    Savepoint(String),
    RollbackTo(String),
    ReleaseSp(String),
    CreateIndex(CreateIndex),
    DropIndex(DropIndex),
    CreateVectorIndex(CreateVectorIndex),
    Reindex(Reindex),
    Explain(Explain),
    Insert(Insert),
    Update(Update),
    Delete(Delete),
    Select(Select),
}

/// One parsed statement wrapper.
///
/// 对应 Go: `Parsed`.
#[derive(Debug, Clone, PartialEq)]
pub struct Parsed {
    pub stmt: Stmt,
}

struct Parser<'a> {
    toks: &'a [Token],
    pos: usize,
}

impl<'a> Parser<'a> {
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

    fn at(&self, k: TokenKind) -> bool {
        self.peek().kind == k
    }

    fn eat(&mut self, k: TokenKind) -> bool {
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

    fn parse_stmt(&mut self) -> Result<Stmt> {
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

    fn parse_col_type(&mut self) -> Result<(ColType, u16)> {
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

    fn parse_literal(&mut self) -> Result<Literal> {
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

    fn parse_create_index(&mut self, unique: bool) -> Result<CreateIndex> {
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

    fn parse_create_vector_index(&mut self) -> Result<CreateVectorIndex> {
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

    fn parse_reindex(&mut self) -> Result<Reindex> {
        // REINDEX INDEX name (INDEX is the real keyword here).
        self.expect(TokenKind::KwIndex)?;
        let name = self.parse_ident()?;
        Ok(Reindex { name })
    }

    fn parse_drop_index(&mut self) -> Result<DropIndex> {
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

    fn parse_create_table(&mut self) -> Result<CreateTable> {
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

    fn parse_drop_table(&mut self) -> Result<DropTable> {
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

    fn parse_insert(&mut self) -> Result<Insert> {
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

    fn parse_update(&mut self) -> Result<Update> {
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

    fn parse_delete(&mut self) -> Result<Delete> {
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

    fn parse_select(&mut self) -> Result<Select> {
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

    fn parse_lock_wait(&mut self) -> Result<SelectLockWait> {
        if self.eat_word("nowait") {
            Ok(SelectLockWait::NoWait)
        } else if self.eat_word("skip") {
            if !self.eat_word("locked") {
                return Err(Error::UnexpectedToken);
            }
            Ok(SelectLockWait::SkipLocked)
        } else if self.eat_word("wait") {
            if self.eat_word("forever") {
                Ok(SelectLockWait::Forever)
            } else {
                let t = self.expect(TokenKind::Integer)?;
                let ms = t.span.parse::<u64>().map_err(|_| Error::BadLiteral)?;
                Ok(SelectLockWait::TimeoutMillis(ms))
            }
        } else {
            Ok(SelectLockWait::NoWait)
        }
    }

    fn parse_lock_table(&mut self) -> Result<Stmt> {
        self.next(); // LOCK
        if !self.eat(TokenKind::KwTable) {
            return Err(Error::UnexpectedToken);
        }
        let table = self.parse_ident()?;
        self.eat(TokenKind::KwIn);
        let mode = if self.eat_word("share") {
            TableLockMode::Share
        } else if self.eat_word("exclusive") {
            TableLockMode::Exclusive
        } else {
            return Err(Error::UnexpectedToken);
        };
        if !self.eat_word("mode") {
            return Err(Error::UnexpectedToken);
        }
        let wait = self.parse_lock_wait()?;
        Ok(Stmt::LockTable(LockTable { table, mode, wait }))
    }

    fn parse_limit_int(&mut self) -> Result<i64> {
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

    fn parse_table_ref(&mut self) -> Result<TableRef> {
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

    // ---- expression precedence chain ----
    // or -> and -> NOT -> predicate -> concat -> add -> mul -> unary -> primary

    fn parse_or(&mut self) -> Result<Expr> {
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

    fn parse_and(&mut self) -> Result<Expr> {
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

    fn parse_not(&mut self) -> Result<Expr> {
        if self.eat(TokenKind::KwNot) {
            let e = self.parse_not()?;
            return Ok(Expr::Unary {
                op: UnOp::Not,
                expr: Box::new(e),
            });
        }
        self.parse_predicate()
    }

    fn parse_predicate(&mut self) -> Result<Expr> {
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

    fn parse_concat(&mut self) -> Result<Expr> {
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

    fn parse_add(&mut self) -> Result<Expr> {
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

    fn parse_mul(&mut self) -> Result<Expr> {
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

    fn parse_unary(&mut self) -> Result<Expr> {
        if self.eat(TokenKind::Minus) {
            let e = self.parse_unary()?;
            return Ok(Expr::Unary {
                op: UnOp::Neg,
                expr: Box::new(e),
            });
        }
        if self.eat(TokenKind::Plus) {
            return self.parse_unary();
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        let t = self.peek();
        match t.kind {
            TokenKind::KwNull
            | TokenKind::Integer
            | TokenKind::Real
            | TokenKind::Text
            | TokenKind::Blob => Ok(Expr::Literal(self.parse_literal()?)),
            TokenKind::LParen => {
                self.next();
                let e = self.parse_or()?;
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
                    return self.parse_call();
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

    fn parse_call(&mut self) -> Result<Expr> {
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

fn agg_name(name: &str) -> Option<AggFunc> {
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

/// Parses one statement from `sql`. One trailing semicolon is allowed;
/// nothing may follow it. Empty input returns [`Error::EmptyStatement`].
///
/// 对应 Go: `Parse`.
pub fn parse(sql: &str) -> Result<Parsed> {
    let toks = lex(sql)?;
    let mut p = Parser {
        toks: &toks,
        pos: 0,
    };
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
    let mut p = Parser { toks, pos: *pos };
    if p.at(TokenKind::Eof) {
        return Err(Error::EmptyStatement);
    }
    let stmt = p.parse_stmt()?;
    *pos = p.pos;
    Ok(Parsed { stmt })
}
