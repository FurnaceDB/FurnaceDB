//! Leaf operators: table row stream, in-memory rows, and empty-FROM source.

use std::collections::VecDeque;

use crate::error::Result;
use crate::exec::batch::{split_rows, BatchBuilder, RowBatch};
use crate::exec::scan::TableRowStream;
use crate::scope::Scope;
use crate::select::WorkRow;

use super::context::ExecCtx;
use super::operator::Operator;

/// Streams rows from a `TableRowStream` and batches them.
pub(crate) struct TableStreamSource {
    stream: TableRowStream,
}

impl TableStreamSource {
    pub(crate) fn new(stream: TableRowStream) -> TableStreamSource {
        TableStreamSource { stream }
    }
}

impl Operator for TableStreamSource {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            ctx.checkpoint()?;
            match self.stream.next_row(ctx.sql)? {
                None => return Ok(builder.take()),
                Some(scope) => {
                    ctx.note_rows_read(1)?;
                    builder.push(WorkRow::from_scope(scope));
                    if builder.is_full() {
                        return Ok(builder.take());
                    }
                }
            }
        }
    }
}

/// Emits a pre-materialized row vector in bounded batches.
pub(crate) struct VecSource {
    batches: VecDeque<RowBatch>,
}

impl VecSource {
    pub(crate) fn new(rows: Vec<WorkRow>, cfg: &crate::exec::batch::BatchConfig) -> VecSource {
        VecSource {
            batches: VecDeque::from(split_rows(rows, cfg)),
        }
    }

    pub(crate) fn from_scopes(
        scopes: Vec<Scope>,
        cfg: &crate::exec::batch::BatchConfig,
    ) -> VecSource {
        let rows = scopes.into_iter().map(WorkRow::from_scope).collect();
        VecSource::new(rows, cfg)
    }
}

impl Operator for VecSource {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        match self.batches.pop_front() {
            Some(batch) => {
                ctx.note_rows_read(batch.len() as u64)?;
                Ok(Some(batch))
            }
            None => Ok(None),
        }
    }
}

/// One-row source for `SELECT expr` without a FROM clause (one empty scope).
pub(crate) struct SingleEmptySource {
    emitted: bool,
}

impl SingleEmptySource {
    pub(crate) fn new() -> SingleEmptySource {
        SingleEmptySource { emitted: false }
    }
}

impl Operator for SingleEmptySource {
    fn next_batch(&mut self, _ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        _ctx.checkpoint()?;
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;
        let mut builder = BatchBuilder::new(&_ctx.cfg);
        builder.push(WorkRow::from_scope(Scope::new()));
        Ok(builder.take())
    }
}
