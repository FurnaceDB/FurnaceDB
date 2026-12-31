//! SQL frontend and executor errors.
//!
//! 对应 Zig: `src/sql/sql_exec.zig` 等文件中的错误集合
//! 对应 Go: `sql/sql_lex.go`, `sql/sql_parse.go`, `sql/sql_value.go`,
//! `sql/sql_scope.go`, `sql/sql_eval.go`, `sql/sql_exec.go` 中的哨兵错误。
//!
//! In Go every sentinel is a separate `errors.New` value wrapped with `%w`
//! (for example `ErrBadSQL` wraps `ErrUnexpectedToken`). Rust has no error
//! wrapping chain, so each concrete failure is one variant here and
//! [`Error::is_bad_sql`] plays the role of `errors.Is(err, ErrBadSQL)`.

use std::fmt;

use furnacedb_kv as kv;
use furnacedb_txn as txn;
use furnacedb_vec as vec;

use crate::query::Resource;

/// Errors produced by the FurnaceDB SQL crate.
///
/// 对应 Go: 所有 `sql.Err*` 哨兵错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// `BEGIN` while a transaction is already active.
    AlreadyInTransaction,
    /// Transaction / savepoint control outside a transaction.
    NoTransaction,
    /// Attempt to `Exec` a `SELECT` or `EXPLAIN`.
    IsQuery,
    /// Attempt to `Query` a non-query statement.
    NotAQuery,
    /// `CREATE INDEX` with an already-existing global name.
    IndexExists,
    /// `DROP INDEX` / `REINDEX` on an unknown index name.
    NoSuchIndex,
    /// `CREATE TABLE` on an existing table.
    TableExists,
    /// Missing table, or a view used where a table is required.
    TableNotFound,
    /// Unknown table alias in `t.*` star expansion.
    NoSuchTable,
    /// Empty or slash-containing table name.
    BadTableName,
    /// Empty or slash-containing vector index name.
    BadIndexName,
    /// Reserved `sql_catalog` name used in `CREATE TABLE`.
    ReservedName,
    /// More than one `PRIMARY KEY` column.
    MultiPrimaryKey,
    /// `CREATE TABLE` without a `PRIMARY KEY`.
    NoPrimaryKey,
    /// Repeated column name in a definition or list.
    DuplicateColumn,
    /// A `VECTOR` column declared `PRIMARY KEY`.
    VectorPrimaryKey,
    /// Non-NULL `DEFAULT` on a `VECTOR` column.
    VectorDefault,
    /// Plain B-tree index on a `VECTOR` column.
    VectorPlainIndex,
    /// Invalid IVF training parameters.
    BadVectorIndex,
    /// `REINDEX` on a non-vector index.
    NotAVectorIndex,
    /// Primary-key or UNIQUE-index collision.
    DuplicateKey,
    /// `VALUES` row width differs from the target column list.
    ColumnCountMismatch,
    /// NULL written to a `NOT NULL` column.
    NotNullViolation,
    /// Same table alias bound twice in a `FROM` clause.
    DuplicateAlias,
    /// Join involving a read-only catalog view.
    UnsupportedJoin,
    /// Cycle while substituting a select-list alias.
    CyclicAlias,
    /// Invalid `GROUP BY` ordinal or target.
    BadGroupBy,
    /// Aggregate inside a `GROUP BY` key.
    NestedAggregate,
    /// Bare column not present in `GROUP BY`.
    NotGrouped,
    /// Invalid `ORDER BY` ordinal or target.
    BadOrderBy,
    /// Negative `LIMIT` or `OFFSET`.
    BadLimit,
    /// `SELECT FOR UPDATE` on a shape that cannot lock rows.
    ForUpdateUnsupported,
    /// Expression shape not allowed in aggregate output.
    UnsupportedInAggregate,
    /// Invariant violation inside execution.
    InternalError,
    /// Row lock or pending UNIQUE contention (NOWAIT).
    LockConflict,
    /// Lock acquisition wait timed out.
    LockTimeout,
    /// Lock wait was rejected because it would create a deadlock cycle.
    Deadlock,
    /// First-committer-wins or schema conflict at commit.
    WriteConflict,
    /// `ROLLBACK TO` / `RELEASE` of an unknown savepoint.
    NoSuchSavepoint,
    /// `SAVEPOINT` with a name already in use.
    DuplicateSavepoint,
    /// Malformed stored SQL rows, schema, or index bytes.
    Corruption,
    /// Operation on incompatible value types.
    TypeMismatch,
    /// NaN/Inf where an order-preserving encoding is required.
    NonFinite,
    /// Attempt to encode a NULL primary key.
    NullPk,
    /// NULL value in an index seek prefix.
    NullInPrefix,
    /// Malformed vector text or dimensions.
    BadVector,
    /// Mismatched vector dimensions.
    DimensionMismatch,
    /// Zero-norm vector in a cosine distance.
    ZeroNorm,
    /// Unknown or qualified-mismatched column.
    NoSuchColumn,
    /// Unqualified column matching multiple bindings.
    AmbiguousColumn,
    /// Integer/real division or modulo by zero.
    DivisionByZero,
    /// `INT64_MIN / -1` integer div/mod overflow.
    NumericOverflow,
    /// Checked integer arithmetic overflow (add/sub/mul, negation).
    Overflow,
    /// Operator not valid in this context.
    UnsupportedOperator,
    /// Scalar function called with the wrong number of arguments.
    ArityMismatch,
    /// Unknown scalar function name.
    UnknownFunction,
    /// `*` or `t.*` evaluated as a scalar expression.
    UnexpectedStar,
    /// Aggregate call where a scalar expression is required.
    UnexpectedAggregate,
    /// Generic SQL parse/syntax error message (bad SQL wrapper).
    Parse(String),
    /// Expression/statement nesting exceeded the recursive-descent safety
    /// limit. Returned by the parser and expression evaluator instead of
    /// overflowing the stack on hostile input.
    NestingTooDeep,
    /// Base lexer error with a custom message.
    Lex(String),
    /// Missing closing quote on a text/TEXT blob literal.
    UnterminatedString,
    /// Unclosed quoted identifier.
    UnterminatedQuotedIdent,
    /// Unclosed `/*` block comment.
    UnterminatedComment,
    /// Out-of-range integer or malformed real literal.
    BadNumber,
    /// Odd-length or non-hex `X'...'` literal.
    BadBlob,
    /// Byte that cannot start any token.
    BadChar,
    /// Empty statement (or only semicolons).
    EmptyStatement,
    /// Token that does not fit the grammar.
    UnexpectedToken,
    /// Input ended where a token was required.
    UnexpectedEof,
    /// Out-of-range or malformed literal in a grammatically valid position.
    BadLiteral,
    /// A configured query resource limit was exceeded.
    ResourceExhausted {
        resource: Resource,
        limit: u64,
        observed: u64,
    },
    /// Query wall-clock execution budget expired.
    QueryTimeout { limit_ms: u64 },
    /// Query was cancelled via a `CancelToken`.
    QueryCancelled,
    /// Underlying storage engine error.
    Kv(kv::Error),
    /// Underlying transaction error.
    Txn(txn::Error),
}

impl Error {
    /// Reports malformed SQL in any `exec`/`query`/`exec_script` call.
    ///
    /// Mirrors `errors.Is(err, ErrBadSQL)` in Go: true for every lexer and
    /// parser failure, including [`Error::Parse`].
    pub fn is_bad_sql(&self) -> bool {
        matches!(
            self,
            Error::Parse(_)
                | Error::NestingTooDeep
                | Error::Lex(_)
                | Error::UnterminatedString
                | Error::UnterminatedQuotedIdent
                | Error::UnterminatedComment
                | Error::BadNumber
                | Error::BadBlob
                | Error::BadChar
                | Error::EmptyStatement
                | Error::UnexpectedToken
                | Error::UnexpectedEof
                | Error::BadLiteral
        )
    }

    /// Reports a lexer-layer failure (`errors.Is(err, ErrLex)` in Go).
    pub fn is_lex_error(&self) -> bool {
        matches!(
            self,
            Error::Lex(_)
                | Error::UnterminatedString
                | Error::UnterminatedQuotedIdent
                | Error::UnterminatedComment
                | Error::BadNumber
                | Error::BadBlob
                | Error::BadChar
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::AlreadyInTransaction => f.write_str("sql: already in transaction"),
            Error::NoTransaction => f.write_str("sql: no transaction"),
            Error::IsQuery => f.write_str("sql: statement is a query"),
            Error::NotAQuery => f.write_str("sql: statement is not a query"),
            Error::IndexExists => f.write_str("sql: index exists"),
            Error::NoSuchIndex => f.write_str("sql: no such index"),
            Error::TableExists => f.write_str("sql: table exists"),
            Error::TableNotFound => f.write_str("sql: table not found"),
            Error::NoSuchTable => f.write_str("sql: no such table"),
            Error::BadTableName => f.write_str("sql: bad table name"),
            Error::BadIndexName => f.write_str("sql: bad index name"),
            Error::ReservedName => f.write_str("sql: reserved name"),
            Error::MultiPrimaryKey => f.write_str("sql: multiple primary keys"),
            Error::NoPrimaryKey => f.write_str("sql: no primary key"),
            Error::DuplicateColumn => f.write_str("sql: duplicate column"),
            Error::VectorPrimaryKey => f.write_str("sql: vector primary key"),
            Error::VectorDefault => f.write_str("sql: vector default"),
            Error::VectorPlainIndex => f.write_str("sql: plain index on vector column"),
            Error::BadVectorIndex => f.write_str("sql: bad vector index"),
            Error::NotAVectorIndex => f.write_str("sql: not a vector index"),
            Error::DuplicateKey => f.write_str("sql: duplicate key"),
            Error::ColumnCountMismatch => f.write_str("sql: column count mismatch"),
            Error::NotNullViolation => f.write_str("sql: not null violation"),
            Error::DuplicateAlias => f.write_str("sql: duplicate alias"),
            Error::UnsupportedJoin => f.write_str("sql: unsupported join"),
            Error::CyclicAlias => f.write_str("sql: cyclic alias"),
            Error::BadGroupBy => f.write_str("sql: bad group by"),
            Error::NestedAggregate => f.write_str("sql: nested aggregate"),
            Error::NotGrouped => f.write_str("sql: column not grouped"),
            Error::BadOrderBy => f.write_str("sql: bad order by"),
            Error::BadLimit => f.write_str("sql: bad limit"),
            Error::ForUpdateUnsupported => f.write_str("sql: for update unsupported"),
            Error::UnsupportedInAggregate => f.write_str("sql: unsupported in aggregate"),
            Error::InternalError => f.write_str("sql: internal error"),
            Error::LockConflict => f.write_str("sql: lock conflict"),
            Error::LockTimeout => f.write_str("sql: lock wait timeout"),
            Error::Deadlock => f.write_str("sql: deadlock detected"),
            Error::WriteConflict => f.write_str("sql: write conflict"),
            Error::NoSuchSavepoint => f.write_str("sql: no such savepoint"),
            Error::DuplicateSavepoint => f.write_str("sql: duplicate savepoint"),
            Error::Corruption => f.write_str("sql: corruption"),
            Error::TypeMismatch => f.write_str("sql: type mismatch"),
            Error::NonFinite => f.write_str("sql: non-finite float"),
            Error::NullPk => f.write_str("sql: null primary key"),
            Error::NullInPrefix => f.write_str("sql: null in index prefix"),
            Error::BadVector => f.write_str("sql: bad vector"),
            Error::DimensionMismatch => f.write_str("sql: dimension mismatch"),
            Error::ZeroNorm => f.write_str("sql: zero vector norm"),
            Error::NoSuchColumn => f.write_str("sql: no such column"),
            Error::AmbiguousColumn => f.write_str("sql: ambiguous column"),
            Error::DivisionByZero => f.write_str("sql: division by zero"),
            Error::NumericOverflow => f.write_str("sql: numeric overflow"),
            Error::Overflow => f.write_str("sql: overflow"),
            Error::UnsupportedOperator => f.write_str("sql: unsupported operator"),
            Error::ArityMismatch => f.write_str("sql: arity mismatch"),
            Error::UnknownFunction => f.write_str("sql: unknown function"),
            Error::UnexpectedStar => f.write_str("sql: unexpected star"),
            Error::UnexpectedAggregate => f.write_str("sql: unexpected aggregate"),
            Error::Parse(msg) => write!(f, "sql: parse error: {msg}"),
            Error::NestingTooDeep => f.write_str("sql: nesting too deep"),
            Error::Lex(msg) => write!(f, "sql: lex error: {msg}"),
            Error::UnterminatedString => f.write_str("sql: lex error: unterminated string"),
            Error::UnterminatedQuotedIdent => {
                f.write_str("sql: lex error: unterminated quoted identifier")
            }
            Error::UnterminatedComment => f.write_str("sql: lex error: unterminated comment"),
            Error::BadNumber => f.write_str("sql: lex error: bad number"),
            Error::BadBlob => f.write_str("sql: lex error: bad blob"),
            Error::BadChar => f.write_str("sql: lex error: bad character"),
            Error::EmptyStatement => f.write_str("sql: parse error: empty statement"),
            Error::UnexpectedToken => f.write_str("sql: parse error: unexpected token"),
            Error::UnexpectedEof => f.write_str("sql: parse error: unexpected eof"),
            Error::BadLiteral => f.write_str("sql: parse error: bad literal"),
            Error::ResourceExhausted {
                resource,
                limit,
                observed,
            } => write!(
                f,
                "sql: resource limit exceeded ({resource}): limit {limit}, observed {observed}"
            ),
            Error::QueryTimeout { limit_ms } => {
                write!(f, "sql: query timeout after {limit_ms}ms")
            }
            Error::QueryCancelled => f.write_str("sql: query cancelled"),
            Error::Kv(err) => write!(f, "{err}"),
            Error::Txn(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Kv(err) => Some(err),
            Error::Txn(err) => Some(err),
            _ => None,
        }
    }
}

/// Maps a transaction-layer error onto SQL sentinels.
///
/// 对应 Go: `translateTxnErr`.
pub(crate) fn translate_txn_err(err: txn::Error) -> Error {
    match &err {
        txn::Error::WriteConflict => return Error::WriteConflict,
        txn::Error::LockConflict => return Error::LockConflict,
        txn::Error::LockTimeout => return Error::LockTimeout,
        txn::Error::Deadlock => return Error::Deadlock,
        txn::Error::NoSuchSavepoint => return Error::NoSuchSavepoint,
        txn::Error::DuplicateSavepoint => return Error::DuplicateSavepoint,
        txn::Error::Internal => return Error::InternalError,
        txn::Error::Kv(kv::Error::LockConflict) | txn::Error::Kv(kv::Error::UniqueConflict) => {
            return Error::LockConflict
        }
        txn::Error::Kv(kv::Error::LockTimeout) => return Error::LockTimeout,
        txn::Error::Kv(kv::Error::Deadlock) => return Error::Deadlock,
        txn::Error::Kv(kv::Error::TxnConflict) => return Error::WriteConflict,
        _ => {}
    }
    Error::Txn(err)
}

/// Maps a vector package error onto SQL sentinels.
///
/// 对应 Go: `translateVecErr`.
pub(crate) fn translate_vec_err(err: vec::Error) -> Error {
    match err {
        vec::Error::Corruption => Error::Corruption,
        vec::Error::DimensionMismatch => Error::DimensionMismatch,
        vec::Error::ZeroNorm => Error::ZeroNorm,
        vec::Error::BadVector => Error::BadVector,
        vec::Error::NonFinite => Error::NonFinite,
        vec::Error::BadVectorIndex | vec::Error::InvalidMetric | vec::Error::InvalidQuant => {
            Error::BadVectorIndex
        }
    }
}

/// Maps a vector package error in index-path context.
///
/// 对应 Go: `sqlVecErr`: invalid training/metric/quant errors become
/// `ErrBadVectorIndex`.
pub(crate) fn sql_vec_err(err: vec::Error) -> Error {
    match err {
        vec::Error::BadVectorIndex | vec::Error::InvalidMetric | vec::Error::InvalidQuant => {
            Error::BadVectorIndex
        }
        other => translate_vec_err(other),
    }
}

impl From<kv::Error> for Error {
    fn from(err: kv::Error) -> Self {
        Error::Kv(err)
    }
}

impl From<txn::Error> for Error {
    fn from(err: txn::Error) -> Self {
        translate_txn_err(err)
    }
}

impl From<vec::Error> for Error {
    fn from(err: vec::Error) -> Self {
        translate_vec_err(err)
    }
}

/// Result alias for this crate.
pub type Result<T> = std::result::Result<T, Error>;
