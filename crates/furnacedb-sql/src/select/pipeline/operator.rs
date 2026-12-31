//! Pull-based batch operator contract.

use crate::error::Result;
use crate::exec::batch::RowBatch;

use super::context::ExecCtx;

/// One pull-based query operator. `Some(batch)` is a non-empty batch of rows;
/// `None` is end-of-stream; errors propagate immediately and abort the query.
pub(crate) trait Operator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>>;
}
