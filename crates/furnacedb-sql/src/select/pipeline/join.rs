//! Nested-loop join operator (streaming left, materialized right).

use std::collections::VecDeque;

use crate::error::{Error, Result};
use crate::eval::eval_where;
use crate::exec::batch::{estimate_scope_bytes, BatchBuilder, RowBatch};
use crate::parse::Expr;
use crate::scope::{merge_scopes, Scope};
use crate::select::WorkRow;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct NestedLoopJoinOperator {
    left: Box<dyn Operator>,
    right: Box<dyn Operator>,
    on: Option<Expr>,
    right_scopes: Option<Vec<Scope>>,
    left_queue: VecDeque<WorkRow>,
    current_left: Option<WorkRow>,
    right_pos: usize,
    mem_bytes: usize,
    done: bool,
}

impl NestedLoopJoinOperator {
    pub(crate) fn new(
        left: Box<dyn Operator>,
        right: Box<dyn Operator>,
        on: Option<Expr>,
    ) -> NestedLoopJoinOperator {
        NestedLoopJoinOperator {
            left,
            right,
            on,
            right_scopes: None,
            left_queue: VecDeque::new(),
            current_left: None,
            right_pos: 0,
            mem_bytes: 0,
            done: false,
        }
    }

    fn materialize_right(&mut self, ctx: &mut ExecCtx<'_>) -> Result<()> {
        let mut scopes = Vec::new();
        while let Some(batch) = self.right.next_batch(ctx)? {
            ctx.checkpoint()?;
            for row in batch.into_rows() {
                self.mem_bytes = self
                    .mem_bytes
                    .saturating_add(estimate_scope_bytes(&row.scope));
                ctx.report_memory(self.mem_bytes)?;
                scopes.push(row.scope);
            }
        }
        self.right_scopes = Some(scopes);
        Ok(())
    }
}

impl Operator for NestedLoopJoinOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        if self.done {
            return Ok(None);
        }
        if self.right_scopes.is_none() {
            self.materialize_right(ctx)?;
            if self
                .right_scopes
                .as_ref()
                .is_some_and(|rows| rows.is_empty())
            {
                self.done = true;
                return Ok(None);
            }
        }
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            if self.current_left.is_none() {
                if self.left_queue.is_empty() {
                    match self.left.next_batch(ctx)? {
                        None => {
                            self.done = true;
                            return Ok(builder.take());
                        }
                        Some(batch) => {
                            self.left_queue.extend(batch.into_rows());
                        }
                    }
                }
                match self.left_queue.pop_front() {
                    Some(row) => {
                        self.current_left = Some(row);
                        self.right_pos = 0;
                    }
                    None => continue,
                }
            }
            let left_row = match self.current_left.as_ref() {
                Some(row) => row,
                None => continue,
            };
            let right_scopes = match self.right_scopes.as_ref() {
                Some(rows) => rows,
                None => return Err(Error::InternalError),
            };
            while self.right_pos < right_scopes.len() {
                let merged = merge_scopes(&left_row.scope, &right_scopes[self.right_pos]);
                self.right_pos += 1;
                let keep = match &self.on {
                    None => true,
                    Some(pred) => eval_where(pred, &merged)?,
                };
                if keep {
                    builder.push(WorkRow::from_scope(merged));
                    if builder.is_full() {
                        return Ok(builder.take());
                    }
                }
            }
            self.current_left = None;
            self.right_pos = 0;
        }
    }
}
