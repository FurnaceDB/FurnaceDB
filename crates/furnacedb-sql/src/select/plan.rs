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
mod scan;
mod table;
mod vector;

#[allow(unused_imports)]
pub(crate) use join::{
    join_bucket_key, plan_join, HashJoinPlan, JoinKeyKind, JoinKeyPair, JoinPlan,
};
pub(crate) use predicates::{expr_may_error, scalar_may_error};
pub(crate) use scan::{KeyRange, ScanAccess, SingleTableAccess, TableScanPlan};
pub(crate) use table::IndexUse;
pub(crate) use vector::VectorUse;
