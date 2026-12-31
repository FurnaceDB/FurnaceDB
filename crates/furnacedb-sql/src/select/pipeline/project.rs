//! Evaluates SELECT-list expressions per row, preserving scope for ORDER BY.

use std::collections::VecDeque;

use crate::error::Result;
use crate::exec::batch::{BatchBuilder, RowBatch};
use crate::select::model::ExpItem;
use crate::select::project::eval_project_vals;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct ProjectOperator {
    input: Box<dyn Operator>,
    exp: Vec<ExpItem>,
    pending: VecDeque<crate::select::WorkRow>,
}

impl ProjectOperator {
    pub(crate) fn new(input: Box<dyn Operator>, exp: Vec<ExpItem>) -> ProjectOperator {
        ProjectOperator {
            input,
            exp,
            pending: VecDeque::new(),
        }
    }
}

impl Operator for ProjectOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            let mut row = match self.pending.pop_front() {
                Some(row) => row,
                None => match self.input.next_batch(ctx)? {
                    None => return Ok(builder.take()),
                    Some(batch) => {
                        self.pending.extend(batch.into_rows());
                        if self.pending.is_empty() {
                            continue;
                        }
                        match self.pending.pop_front() {
                            Some(row) => row,
                            None => continue,
                        }
                    }
                },
            };
            row.vals = eval_project_vals(&self.exp, &row.scope)?;
            builder.push(row);
            if builder.is_full() {
                return Ok(builder.take());
            }
        }
    }
}
