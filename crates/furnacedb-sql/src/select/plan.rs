//! Query planning: ordered primary-key access, equality-index prefix
//! selection and vector IVF usage.
//!
//! Submodules own pure planning logic; execution stays in `exec/table.rs` and
//! `exec/scan.rs`:
//! - [`predicates`]: conjunct splitting, constant normalization and the
//!   conservative `expr_may_error` gate;
//! - [`scan`]: primary-key point/range plan over encoded row keys;
//! - [`table`]: existing equality-prefix secondary-index selection;
//! - [`vector`]: IVF selection from `ORDER BY distance(...) LIMIT`.

mod join;
mod predicates;
mod prune;
mod query;
mod scan;
mod table;
mod vector;

pub(crate) use join::{eval_join_key, plan_join, HashJoinPlan, JoinKeyKind, JoinPlan};
pub(crate) use predicates::{conjuncts, expr_may_error, scalar_may_error};
pub(crate) use prune::{BlockPruneStats, RowVerifier, VerifyOutcome};
pub(crate) use query::{
    render_column, render_expr, scan_access_line, PlanNode, QueryPlan, ScanNode,
};
pub(crate) use scan::{KeyRange, ScanAccess, SingleTableAccess, TableScanPlan};
pub(crate) use table::IndexUse;
pub(crate) use vector::VectorUse;
