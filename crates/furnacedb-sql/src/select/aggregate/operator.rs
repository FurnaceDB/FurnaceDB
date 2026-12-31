//! Streaming aggregate operator backed by incremental group states.
//!
//! Consumes input batches row-by-row, grouping into insertion-ordered groups
//! (`Vec<Group>` + hash index) and updating `AggState`s immediately instead of
//! retaining member row indices. Output rows are only materialized once all
//! input has been consumed (blocking operator, like SQL aggregation).

use std::collections::{HashMap, VecDeque};

use crate::error::{Error, Result};
use crate::eval::eval_expr;
use crate::exec::batch::{estimate_value_bytes, BatchBuilder, RowBatch};
use crate::parse::Expr;
use crate::select::model::{ExpItem, WorkRow};
use crate::select::pipeline::{ExecCtx, Operator};

use super::{accumulate_row_agg, emit_group_rows, new_agg_state, AggregatePlan, Group};

pub(crate) struct AggregateOperator {
    input: Option<Box<dyn Operator>>,
    exp: Vec<ExpItem>,
    plan: AggregatePlan,
    having: Option<Expr>,
    output: Option<VecDeque<WorkRow>>,
    mem_bytes: usize,
}

impl AggregateOperator {
    pub(crate) fn new(
        input: Box<dyn Operator>,
        exp: Vec<ExpItem>,
        plan: AggregatePlan,
        having: Option<Expr>,
    ) -> AggregateOperator {
        AggregateOperator {
            input: Some(input),
            exp,
            plan,
            having,
            output: None,
            mem_bytes: 0,
        }
    }

    fn ensure_materialized(&mut self, ctx: &mut ExecCtx<'_>) -> Result<()> {
        if self.output.is_some() {
            return Ok(());
        }
        let Some(mut input) = self.input.take() else {
            return Err(Error::InternalError);
        };
        let mut groups: Vec<Group> = Vec::new();
        let mut gindex: HashMap<Vec<u8>, usize> = HashMap::new();

        while let Some(batch) = input.next_batch(ctx)? {
            ctx.checkpoint()?;
            for row in batch.into_rows() {
                let scope = &row.scope;
                let mut keys: Vec<crate::Value> = Vec::with_capacity(self.plan.keys.len());
                for gk in &self.plan.keys {
                    keys.push(eval_expr(gk, scope)?);
                }
                let mut enc = Vec::new();
                for v in &keys {
                    v.hash_into(&mut enc);
                }
                let gi = if let Some(&g) = gindex.get(&enc) {
                    g
                } else {
                    let gi = groups.len();
                    gindex.insert(enc, gi);
                    // Account for newly retained key values + fixed state
                    // arrays (no member row indices are retained).
                    let new_mem = keys
                        .iter()
                        .map(estimate_value_bytes)
                        .fold(0usize, usize::saturating_add)
                        .saturating_add(
                            self.plan
                                .agg_items
                                .len()
                                .saturating_mul(std::mem::size_of::<super::AggState>()),
                        );
                    let states = (0..self.plan.agg_items.len())
                        .map(|_| new_agg_state())
                        .collect();
                    groups.push(Group {
                        keys,
                        members: Vec::new(),
                        states,
                    });
                    self.mem_bytes = self.mem_bytes.saturating_add(new_mem);
                    ctx.report_memory(self.mem_bytes)?;
                    gi
                };
                let group = &mut groups[gi];
                for (ai, agg_expr) in self.plan.agg_items.iter().enumerate() {
                    let Expr::Agg(a) = agg_expr else {
                        continue;
                    };
                    accumulate_row_agg(a, &mut group.states[ai], scope)?;
                }
            }
        }

        if groups.is_empty() && self.plan.keys.is_empty() && !self.plan.agg_items.is_empty() {
            let states = (0..self.plan.agg_items.len())
                .map(|_| new_agg_state())
                .collect();
            groups.push(Group {
                keys: Vec::new(),
                members: Vec::new(),
                states,
            });
        }

        let rows = emit_group_rows(
            &self.exp,
            self.having.as_ref(),
            &self.plan.keys,
            &self.plan.agg_items,
            &groups,
        )?;
        // Group state is dropped after output rows are produced; result-row
        // memory is accounted by the pipeline driver/sink.
        self.mem_bytes = 0;
        ctx.report_memory(0)?;
        self.output = Some(VecDeque::from(rows));
        Ok(())
    }
}

impl Operator for AggregateOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        self.ensure_materialized(ctx)?;
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        let Some(output) = self.output.as_mut() else {
            return Err(Error::InternalError);
        };
        while let Some(row) = output.pop_front() {
            builder.push(row);
            if builder.is_full() {
                return Ok(builder.take());
            }
        }
        Ok(builder.take())
    }
}
