//! SQL abstract syntax tree and parser entry points.
//!
//! The AST lives in this file; the recursive-descent implementation lives in
//! [`parser`](mod@parser) and is bounded by an expression nesting limit so
//! hostile input cannot overflow the stack.
//!
//! 对应 Go: `sql/sql_parse.go`
//! 对应 Zig: `src/sql/sql_parse.zig`

use crate::error::{Error, Result};
use crate::lex::{lex, Token, TokenKind};
use crate::vec_glue::{Metric, Quant};

mod parser;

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
