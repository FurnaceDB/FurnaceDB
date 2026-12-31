//! Streaming WHERE filter over row batches.

use std::collections::VecDeque;

use crate::error::Result;
use crate::eval::eval_where;
use crate::exec::batch::{BatchBuilder, RowBatch};
use crate::parse::Expr;

use crate::select::VerifyOutcome;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct FilterOperator {
    input: Box<dyn Operator>,
    predicate: Expr,
    pending: VecDeque<crate::select::WorkRow>,
}

impl FilterOperator {
    pub(crate) fn new(input: Box<dyn Operator>, predicate: Expr) -> FilterOperator {
        FilterOperator {
            input,
            predicate,
            pending: VecDeque::new(),
        }
    }
}

impl Operator for FilterOperator {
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
            if eval_where(&self.predicate, &row.scope)? {
                match ctx.sql.verify_active_candidate(&row.scope)? {
                    VerifyOutcome::Unchanged => {}
                    VerifyOutcome::Dropped => continue,
                    VerifyOutcome::Replaced(scope) => {
                        if !eval_where(&self.predicate, &scope)? {
                            continue;
                        }
                        row.scope = scope;
                    }
                }
                builder.push(row);
                if builder.is_full() {
                    return Ok(builder.take());
                }
            }
        }
    }
}
