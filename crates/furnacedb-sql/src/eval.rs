//! Expression evaluation: strict typing, Kleene three-valued logic, checked
//! arithmetic, scalar functions and vector distances.
//!
//! The public surface stays here as re-exports; behavior is split by
//! responsibility under `eval/`:
//! - `expr.rs`: expression/wrapper evaluation, boolean logic and recursion budget;
//! - `values.rs`: value comparison/ordering, arithmetic and LIKE;
//! - `funcs.rs`: scalar built-in functions and vector distance helpers.
//!
//! 对应 Go: `sql/sql_eval.go`
//! 对应 Zig: `src/sql/sql_eval.zig`

mod expr;
mod funcs;
mod values;

pub(crate) const MAX_EVAL_DEPTH: usize = 128;

pub use expr::{and3, eval_binary, eval_expr, eval_func, eval_in, eval_where, or3, to_bool};
pub use funcs::{eval_scalar_func, vec_distance_func, vec_operand};
pub use values::{cmp_values, compare_values, eval_arith, like_match, type_rank};
