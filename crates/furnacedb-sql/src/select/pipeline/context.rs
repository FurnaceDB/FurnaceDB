//! Shared execution context for pipeline operators.
//!
//! Kept intentionally small for PR-45A; resource limits/cancellation/profile
//! hooks are layered here by the follow-up query-limits work without changing
//! the `Operator` trait signature.

use crate::exec::batch::BatchConfig;
use crate::exec::SQL;

pub(crate) struct ExecCtx<'a> {
    pub(crate) sql: &'a mut SQL,
    pub(crate) cfg: BatchConfig,
}
