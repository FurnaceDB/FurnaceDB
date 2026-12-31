//! Streaming LIMIT/OFFSET with optional safe early stop.

use std::collections::VecDeque;

use crate::error::Result;
use crate::exec::batch::{BatchBuilder, RowBatch};
use crate::select::WorkRow;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct LimitOperator {
    input: Box<dyn Operator>,
    offset: u64,
    limit: Option<u64>,
    early_stop: bool,
    skipped: u64,
    emitted: u64,
    pending: VecDeque<WorkRow>,
    done: bool,
}

impl LimitOperator {
    pub(crate) fn new(
        input: Box<dyn Operator>,
        offset: u64,
        limit: Option<u64>,
        early_stop: bool,
    ) -> LimitOperator {
        LimitOperator {
            input,
            offset,
            limit,
            early_stop,
            skipped: 0,
            emitted: 0,
            pending: VecDeque::new(),
            done: false,
        }
    }

    fn has_reached_limit(&self) -> bool {
        self.limit.is_some_and(|limit| self.emitted >= limit)
    }

    fn next_input_row(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<WorkRow>> {
        if let Some(row) = self.pending.pop_front() {
            return Ok(Some(row));
        }
        match self.input.next_batch(ctx)? {
            None => Ok(None),
            Some(batch) => {
                self.pending.extend(batch.into_rows());
                Ok(self.pending.pop_front())
            }
        }
    }
}

impl Operator for LimitOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        if self.done {
            return Ok(None);
        }
        ctx.checkpoint()?;
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            if self.has_reached_limit() {
                if self.early_stop {
                    self.done = true;
                    return Ok(builder.take());
                }
                // Unsafe expressions (or later operators): drain upstream so
                // evaluation errors in rows beyond LIMIT remain visible, but
                // never retain those rows. Rows already in `pending` were
                // evaluated when their upstream batch was produced.
                self.pending.clear();
                while self.input.next_batch(ctx)?.is_some() {}
                self.done = true;
                return Ok(builder.take());
            }
            match self.next_input_row(ctx)? {
                None => {
                    self.done = true;
                    return Ok(builder.take());
                }
                Some(row) => {
                    if self.skipped < self.offset {
                        self.skipped += 1;
                        continue;
                    }
                    self.emitted += 1;
                    builder.push(row);
                    if builder.is_full() {
                        if self.early_stop && self.has_reached_limit() {
                            self.done = true;
                        }
                        return Ok(builder.take());
                    }
                }
            }
        }
    }
}
