//! Streaming DISTINCT using the legacy value hash encoding, preserving order.

use std::collections::{HashSet, VecDeque};

use crate::error::Result;
use crate::exec::batch::{BatchBuilder, RowBatch};
use crate::select::WorkRow;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct DistinctOperator {
    input: Box<dyn Operator>,
    seen: HashSet<Vec<u8>>,
    pending: VecDeque<WorkRow>,
    mem_bytes: usize,
}

impl DistinctOperator {
    pub(crate) fn new(input: Box<dyn Operator>) -> DistinctOperator {
        DistinctOperator {
            input,
            seen: HashSet::new(),
            pending: VecDeque::new(),
            mem_bytes: 0,
        }
    }
}

impl Operator for DistinctOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            let row = match self.pending.pop_front() {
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
            let mut enc = Vec::new();
            for v in &row.vals {
                v.hash_into(&mut enc);
            }
            let enc_len = enc.len();
            if self.seen.insert(enc) {
                self.mem_bytes = self.mem_bytes.saturating_add(enc_len + 64);
                ctx.report_memory(self.mem_bytes)?;
                builder.push(row);
                if builder.is_full() {
                    return Ok(builder.take());
                }
            }
        }
    }
}
