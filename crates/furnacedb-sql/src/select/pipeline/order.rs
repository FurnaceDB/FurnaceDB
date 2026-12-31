//! Blocking ORDER BY operator (stable sort, matching legacy full sort).

use std::collections::VecDeque;

use crate::error::{Error, Result};
use crate::eval::eval_expr;
use crate::exec::batch::{estimate_workrow_bytes, BatchBuilder, RowBatch};
use crate::select::model::OrderKey;
use crate::select::project::helpers::order_compare;
use crate::select::WorkRow;

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct OrderOperator {
    input: Option<Box<dyn Operator>>,
    keys: Vec<OrderKey>,
    descs: Vec<bool>,
    sorted: Option<VecDeque<WorkRow>>,
    mem_bytes: usize,
}

impl OrderOperator {
    pub(crate) fn new(
        input: Box<dyn Operator>,
        keys: Vec<OrderKey>,
        descs: Vec<bool>,
    ) -> OrderOperator {
        OrderOperator {
            input: Some(input),
            keys,
            descs,
            sorted: None,
            mem_bytes: 0,
        }
    }

    fn evaluate_order(&self, row: &mut WorkRow) -> Result<()> {
        let mut order = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            match key {
                OrderKey::Output(idx) => {
                    let v = row.vals.get(*idx).ok_or(Error::InternalError)?;
                    order.push(v.clone());
                }
                OrderKey::ScopeExpr(expr) => {
                    order.push(eval_expr(expr, &row.scope)?);
                }
            }
        }
        row.order = order;
        Ok(())
    }

    fn materialize(&mut self, ctx: &mut ExecCtx<'_>) -> Result<()> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut rows: Vec<WorkRow> = Vec::new();
        while let Some(batch) = input.next_batch(ctx)? {
            for mut row in batch.into_rows() {
                self.evaluate_order(&mut row)?;
                self.mem_bytes = self.mem_bytes.saturating_add(estimate_workrow_bytes(&row));
                ctx.report_memory(self.mem_bytes)?;
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| order_compare(a, b, &self.descs));
        for row in rows.iter_mut() {
            row.order.clear();
        }
        self.sorted = Some(VecDeque::from(rows));
        Ok(())
    }
}

impl Operator for OrderOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        if self.sorted.is_none() {
            self.materialize(ctx)?;
        }
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        let Some(sorted) = self.sorted.as_mut() else {
            return Err(Error::InternalError);
        };
        while let Some(row) = sorted.pop_front() {
            let sz = estimate_workrow_bytes(&row);
            self.mem_bytes = self.mem_bytes.saturating_sub(sz);
            ctx.report_memory(self.mem_bytes)?;
            builder.push(row);
            if builder.is_full() {
                return Ok(builder.take());
            }
        }
        Ok(builder.take())
    }
}
