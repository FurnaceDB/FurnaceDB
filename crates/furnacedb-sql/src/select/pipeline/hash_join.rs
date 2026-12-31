//! Hash equi-join operator: build right side, probe streaming left side.
//!
//! Bucket keys are coarse filters; every candidate pair re-evaluates the full
//! original ON (`plan.residual_on`), so numeric f64 bucket collisions are
//! rejected with exact SQL semantics. NULL keys never enter/match a bucket.
//! Output order matches the legacy left-outer/right-inner nested-loop order.

use std::collections::{HashMap, VecDeque};

use crate::error::{Error, Result};
use crate::eval::eval_where;
use crate::exec::batch::{estimate_scope_bytes, BatchBuilder, RowBatch};
use crate::parse::ColumnRef;
use crate::scope::{merge_scopes, Scope};
use crate::select::model::WorkRow;
use crate::select::plan::{eval_join_key, HashJoinPlan, JoinKeyKind};

use super::context::ExecCtx;
use super::operator::Operator;

pub(crate) struct HashJoinOperator {
    left: Box<dyn Operator>,
    right: Box<dyn Operator>,
    plan: HashJoinPlan,
    left_cols: Vec<ColumnRef>,
    right_cols: Vec<ColumnRef>,
    kinds: Vec<JoinKeyKind>,
    built: bool,
    build_rows: Vec<Scope>,
    table: HashMap<Vec<u8>, Vec<usize>>,
    left_pending: VecDeque<WorkRow>,
    current_left: Option<WorkRow>,
    current_key: Option<Vec<u8>>,
    match_pos: usize,
    mem_bytes: usize,
    done: bool,
}

impl HashJoinOperator {
    pub(crate) fn new(
        left: Box<dyn Operator>,
        right: Box<dyn Operator>,
        plan: HashJoinPlan,
    ) -> HashJoinOperator {
        let mut left_cols = Vec::with_capacity(plan.keys.len());
        let mut right_cols = Vec::with_capacity(plan.keys.len());
        let mut kinds = Vec::with_capacity(plan.keys.len());
        for key in &plan.keys {
            left_cols.push(key.left.clone());
            right_cols.push(key.right.clone());
            kinds.push(key.kind);
        }
        HashJoinOperator {
            left,
            right,
            plan,
            left_cols,
            right_cols,
            kinds,
            built: false,
            build_rows: Vec::new(),
            table: HashMap::new(),
            left_pending: VecDeque::new(),
            current_left: None,
            current_key: None,
            match_pos: 0,
            mem_bytes: 0,
            done: false,
        }
    }

    fn build_right(&mut self, ctx: &mut ExecCtx<'_>) -> Result<()> {
        while let Some(batch) = self.right.next_batch(ctx)? {
            ctx.checkpoint()?;
            for row in batch.into_rows() {
                let scope = row.scope;
                let key = eval_join_key(&scope, &self.right_cols, &self.kinds)?;
                let Some(key) = key else {
                    // NULL/unsupported key can never satisfy an equi predicate.
                    continue;
                };
                let idx = self.build_rows.len();
                let added_mem = estimate_scope_bytes(&scope)
                    .saturating_add(key.len())
                    .saturating_add(64);
                self.mem_bytes = self.mem_bytes.saturating_add(added_mem);
                ctx.report_memory(self.mem_bytes)?;
                self.build_rows.push(scope);
                self.table.entry(key).or_default().push(idx);
            }
        }
        self.built = true;
        Ok(())
    }

    fn next_left_row(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<WorkRow>> {
        if let Some(row) = self.left_pending.pop_front() {
            return Ok(Some(row));
        }
        match self.left.next_batch(ctx)? {
            None => Ok(None),
            Some(batch) => {
                self.left_pending.extend(batch.into_rows());
                Ok(self.left_pending.pop_front())
            }
        }
    }
}

impl Operator for HashJoinOperator {
    fn next_batch(&mut self, ctx: &mut ExecCtx<'_>) -> Result<Option<RowBatch>> {
        ctx.checkpoint()?;
        if self.done {
            return Ok(None);
        }
        if !self.built {
            self.build_right(ctx)?;
            if self.build_rows.is_empty() {
                self.done = true;
                return Ok(None);
            }
        }
        let cfg = ctx.cfg;
        let mut builder = BatchBuilder::new(&cfg);
        loop {
            // Finish probing the current left row if it has a bucket.
            if let Some(key) = self.current_key.clone() {
                let bucket_len = self.table.get(&key).map(|b| b.len()).unwrap_or(0);
                while self.match_pos < bucket_len {
                    let right_idx = match self.table.get(&key) {
                        Some(bucket) => bucket
                            .get(self.match_pos)
                            .copied()
                            .ok_or(Error::InternalError)?,
                        None => break,
                    };
                    self.match_pos += 1;
                    let left_scope = match self.current_left.as_ref() {
                        Some(row) => &row.scope,
                        None => return Err(Error::InternalError),
                    };
                    let right_scope = self.build_rows.get(right_idx).ok_or(Error::InternalError)?;
                    let merged = merge_scopes(left_scope, right_scope);
                    if eval_where(&self.plan.residual_on, &merged)? {
                        builder.push(WorkRow::from_scope(merged));
                        if builder.is_full() {
                            return Ok(builder.take());
                        }
                    }
                }
                self.current_left = None;
                self.current_key = None;
                self.match_pos = 0;
                continue;
            }
            match self.next_left_row(ctx)? {
                None => {
                    self.done = true;
                    return Ok(builder.take());
                }
                Some(row) => {
                    let key = eval_join_key(&row.scope, &self.left_cols, &self.kinds)?;
                    match key {
                        Some(key) if self.table.contains_key(&key) => {
                            self.current_left = Some(row);
                            self.current_key = Some(key);
                            self.match_pos = 0;
                        }
                        _ => continue,
                    }
                }
            }
        }
    }
}
