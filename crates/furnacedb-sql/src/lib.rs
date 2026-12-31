//! FurnaceDB SQL frontend and executor (Rust port of the Go `sql` package).
//!
//! 对应 Zig: `src/sql/*.zig`
//! 对应 Go: `sql/*.go`（`sql_lex`, `sql_parse`, `sql_value`, `sql_scope`,
//! `sql_eval`, `sql_exec`）
//!
//! The crate provides:
//! - a hand-written lexer and recursive-descent parser for the SQL subset
//!   used by FurnaceDB (DDL, DML, transactions/savepoints, vector indexes,
//!   `EXPLAIN [ANALYZE]`, `SELECT ... FOR UPDATE`);
//! - a byte-compatible value/schema/key codec shared with the Go and Zig
//!   implementations;
//! - strict expression evaluation with three-valued logic, checked integer
//!   arithmetic and vector distance functions, with explicit nesting budgets
//!   (`Error::NestingTooDeep`) so hostile SQL cannot overflow the stack;
//! - the executor [`SQL`] including index/vector query planning, unique
//!   enforcement, snapshot-isolation transactions (including implicit
//!   transactions for autocommit DDL/DML so locks always apply), savepoints,
//!   catalog views (`sql_catalog`, `sql_indexes`), persistence and error
//!   translation. Lock policy stays in `parse/lock.rs`, `exec/lock.rs` and
//!   `select/lock.rs` rather than being scattered through query code.
//!
//! The entry point is [`SQL::new`] with [`SQL::exec`], [`SQL::query`],
//! [`SQL::exec_script`] and [`SQL::in_transaction`]; dropping [`SQL`] rolls
//! back any active transaction.

#![forbid(unsafe_code)]

// Block-pruning entry points are wired into scan planning in PR-49C.
#[allow(dead_code)]
mod colstats;
mod error;
mod eval;
mod exec;
mod lex;
mod parse;
mod query;
mod scope;
mod select;
mod value;
mod vec_glue;

pub use error::{Error, Result};
pub use eval::{
    and3, cmp_values, compare_values, eval_arith, eval_binary, eval_expr, eval_func, eval_in,
    eval_scalar_func, eval_where, like_match, or3, to_bool, type_rank, vec_distance_func,
    vec_operand,
};
pub use exec::SQL;
pub use furnacedb_vec::{Metric, Quant};
pub use lex::{ascii_equal_fold, decode_blob, lex, unescape_text, Token, TokenKind};
pub use parse::{
    parse, parse_one, AggExpr, AggFunc, BinOp, ColDef, ColType, ColumnRef, CreateIndex,
    CreateSkipIndex, CreateTable, CreateVectorIndex, Delete, DropIndex, DropSkipIndex, DropTable,
    Explain, Expr, FuncCall, Insert, Join, Literal, LockTable, OrderItem, Parsed, Reindex, Select,
    SelectItem, SelectLock, SelectLockStrength, SelectLockWait, SetClause, SkipIndexKind, Stmt,
    TableLockMode, TableRef, UnOp, Update,
};
pub use query::{
    CancelToken, OperatorKind, OperatorProfile, QueryLimits, QueryOptions, QueryProfile, Resource,
};
pub use scope::{merge_scopes, rescope_alias, resolve_col, Binding, Scope};
pub use value::{
    build_index_entry, catalog_key, decode_schema, decode_value, encode_index_cols, encode_ordered,
    encode_pk, encode_schema, encode_value, index_col_vals, index_entry_key, index_has_entry,
    index_prefix, index_row_prefix, render_vec, row_key, row_prefix, value_from_literal,
    BuiltEntry, ColSchema, Column, IndexDef, OutType, ResultSet, TableSchema, Value, VectorDef,
    CATALOG_PFX, DATA_PFX, INDEX_PFX,
};

#[cfg(test)]
mod tests;
