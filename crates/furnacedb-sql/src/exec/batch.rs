//! Row batch plumbing for the pull-based SELECT pipeline.
//!
//! A batch owns a bounded number of intermediate rows (`WorkRow`) and the
//! logical byte estimate used by profiling/limits. Batches are intentionally
//! opaque to operators: rows are built through [`BatchBuilder`] and consumed
//! via [`RowBatch::into_rows`], so batch boundaries never affect query results.

use crate::scope::Scope;
use crate::select::WorkRow;
use crate::value::Value;

/// Default maximum rows per pipeline batch.
pub(crate) const DEFAULT_BATCH_ROWS: usize = 1024;
/// Default soft byte estimate per batch; a single large row may exceed it and
/// still form a one-row batch (finish it on the next push).
pub(crate) const DEFAULT_BATCH_BYTES: usize = 1024 * 1024;

/// Batch construction limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BatchConfig {
    pub max_rows: usize,
    pub max_bytes: usize,
}

impl Default for BatchConfig {
    fn default() -> Self {
        BatchConfig {
            max_rows: DEFAULT_BATCH_ROWS,
            max_bytes: DEFAULT_BATCH_BYTES,
        }
    }
}

impl BatchConfig {
    fn rows_limit(&self) -> usize {
        self.max_rows.max(1)
    }

    fn bytes_limit(&self) -> usize {
        self.max_bytes.max(1)
    }
}

/// One bounded batch of intermediate rows.
pub(crate) struct RowBatch {
    rows: Vec<WorkRow>,
    estimated_bytes: usize,
}

#[allow(dead_code)]
impl RowBatch {
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    pub(crate) fn into_rows(self) -> Vec<WorkRow> {
        self.rows
    }
}

/// Accumulates rows and yields them when the row/byte threshold is reached.
pub(crate) struct BatchBuilder<'a> {
    cfg: &'a BatchConfig,
    rows: Vec<WorkRow>,
    bytes: usize,
}

impl<'a> BatchBuilder<'a> {
    pub(crate) fn new(cfg: &'a BatchConfig) -> BatchBuilder<'a> {
        BatchBuilder {
            cfg,
            rows: Vec::new(),
            bytes: 0,
        }
    }

    pub(crate) fn is_full(&self) -> bool {
        !self.rows.is_empty()
            && (self.rows.len() >= self.cfg.rows_limit() || self.bytes >= self.cfg.bytes_limit())
    }

    pub(crate) fn push(&mut self, row: WorkRow) {
        let sz = estimate_workrow_bytes(&row);
        self.bytes = self.bytes.saturating_add(sz);
        self.rows.push(row);
    }

    pub(crate) fn take(&mut self) -> Option<RowBatch> {
        if self.rows.is_empty() {
            return None;
        }
        let rows = std::mem::take(&mut self.rows);
        let estimated_bytes = self.bytes;
        self.bytes = 0;
        Some(RowBatch {
            rows,
            estimated_bytes,
        })
    }
}

/// Splits an in-memory row vector into bounded batches.
pub(crate) fn split_rows(rows: Vec<WorkRow>, cfg: &BatchConfig) -> Vec<RowBatch> {
    let mut out = Vec::new();
    let mut builder = BatchBuilder::new(cfg);
    for row in rows {
        builder.push(row);
        if builder.is_full() {
            if let Some(batch) = builder.take() {
                out.push(batch);
            }
        }
    }
    if let Some(batch) = builder.take() {
        out.push(batch);
    }
    out
}

pub(crate) fn estimate_workrow_bytes(row: &WorkRow) -> usize {
    estimate_scope_bytes(&row.scope)
        .saturating_add(row.vals.iter().map(estimate_value_bytes).sum::<usize>())
        .saturating_add(row.order.iter().map(estimate_value_bytes).sum::<usize>())
}

pub(crate) fn estimate_scope_bytes(scope: &Scope) -> usize {
    let mut total =
        std::mem::size_of::<crate::scope::Binding>().saturating_mul(scope.bindings.len());
    for b in &scope.bindings {
        total = total
            .saturating_add(b.table.len())
            .saturating_add(b.col.len())
            .saturating_add(estimate_value_bytes(&b.val));
    }
    total
}

pub(crate) fn estimate_value_bytes(v: &Value) -> usize {
    match v {
        Value::Null => 1,
        Value::Integer(_) | Value::Real(_) => 8,
        Value::Text(b) | Value::Blob(b) | Value::Vec(b) => 8usize.saturating_add(b.len()),
    }
}
