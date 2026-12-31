//! Pull-based batch operator contract and profiling wrapper.

use std::time::Instant;

use crate::error::Result;
use crate::exec::batch::RowBatch;

use super::context::ExecCtx;

/// One pull-based query operator. `Some(batch)` is a non-empty batch of rows;
/// `None` is end-of-stream; errors propagate immediately and abort the query.
pub(crate) trait Operator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>>;
}

/// Wraps an operator to check cancellation/deadline at every pull and record
/// per-node output rows/batches/elapsed time (elapsed is inclusive of children).
pub(crate) struct ProfiledOperator {
    inner: Box<dyn Operator>,
    node_id: usize,
}

impl ProfiledOperator {
    pub(crate) fn new(inner: Box<dyn Operator>, node_id: usize) -> ProfiledOperator {
        ProfiledOperator { inner, node_id }
    }
}

impl Operator for ProfiledOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        let start = Instant::now();
        let prev = ctx.set_current_node(Some(self.node_id));
        let result = self.inner.next_batch(ctx);
        ctx.set_current_node(prev);
        let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
        match result? {
            Some(batch) => {
                ctx.record_batch(self.node_id, batch.len() as u64, elapsed_us);
                Ok(Some(batch))
            }
            None => {
                ctx.record_batch(self.node_id, 0, elapsed_us);
                Ok(None)
            }
        }
    }
}
