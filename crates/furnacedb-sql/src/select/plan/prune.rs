//! Skip-index block-pruning plans and query-time scan counters.
//!
//! [`SQL::plan_block_filter`] combines the table access plan with the committed
//! skip-index definitions from [`crate::colstats`] and wraps the resulting
//! conservative block filter in a counter closure. Only table-prefix
//! sequential and PRIMARY KEY range scans are eligible; secondary-index key
//! scans, vector posting scans and primary-key point lookups never attach a
//! block filter.
//!
//! Because block-level value stats can hide a newer version of a key while an
//! older version remains in another block, SQL re-verifies rows that pass
//! `WHERE` after any block was pruned by fetching the visible row for that key
//! at the same query snapshot. [`VerifyOutcome`] drives that check in the
//! legacy, streaming and pipeline paths; when nothing was pruned the fast path
//! does zero extra work.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use furnacedb_kv::BlockFilterFn;

use crate::colstats;
use crate::exec::SQL;
use crate::parse::Expr;
use crate::scope::Scope;
use crate::value::TableSchema;

use super::scan::{ScanAccess, TableScanPlan};

/// Per-query data-block pruning counters shared with every filter closure.
///
/// Counters are independent of process-wide metrics so concurrent or repeated
/// queries cannot interfere; `Relaxed` atomics are sufficient for statistics.
#[derive(Debug, Default)]
pub(crate) struct BlockPruneStats {
    checked: AtomicU64,
    pruned: AtomicU64,
}

impl BlockPruneStats {
    pub(crate) fn new() -> BlockPruneStats {
        BlockPruneStats::default()
    }

    /// Records one block-filter evaluation (`keep == false` counts as pruned).
    pub(crate) fn record(&self, keep: bool) {
        self.checked.fetch_add(1, Ordering::Relaxed);
        if !keep {
            self.pruned.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> (u64, u64) {
        (
            self.checked.load(Ordering::Relaxed),
            self.pruned.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn reset(&self) {
        self.checked.store(0, Ordering::Relaxed);
        self.pruned.store(0, Ordering::Relaxed);
    }
}

/// Schema/alias metadata used to verify a candidate row after pruning.
#[derive(Clone, Debug)]
pub(crate) struct RowVerifier {
    pub(crate) schema: TableSchema,
    pub(crate) alias: String,
}

/// Result of post-pruning candidate verification at the query snapshot.
pub(crate) enum VerifyOutcome {
    /// No pruning happened (or no active verifier): keep the scanned row.
    Unchanged,
    /// The scanned row was stale; replace it with the visible row.
    Replaced(Scope),
    /// The key is not visible at the query snapshot (deleted or moved).
    Dropped,
}

impl SQL {
    /// Plans a block filter for one table scan, or returns `None` when the
    /// access path is ineligible / no safe skip-index predicate exists.
    ///
    /// Eligibility is deliberately narrow: only sequential full-table scans
    /// (`plan == None`) and PRIMARY KEY range scans. Secondary-index scans,
    /// vector scans and primary-key point lookups never use block stats.
    pub(crate) fn plan_block_filter(
        &self,
        schema: &TableSchema,
        alias: &str,
        plan: Option<&TableScanPlan>,
        has_index_or_vector: bool,
        where_clause: Option<&Expr>,
    ) -> Option<BlockFilterFn> {
        if !self.skip_index_enabled() || has_index_or_vector {
            return None;
        }
        let where_clause = where_clause?;
        let eligible = matches!(
            plan.map(|p| &p.access),
            None | Some(ScanAccess::PkRanges(_))
        );
        if !eligible {
            return None;
        }
        let config = self.skip_config_snapshot();
        if config.defs_for(&schema.name).is_empty() {
            return None;
        }
        let raw = colstats::build_block_filter(schema, alias, Some(where_clause), &config)?;
        let stats = self.block_stats_handle();
        Some(Arc::new(
            move |props: &[furnacedb_kv::SstBlockProperty]| {
                let keep = raw(props);
                stats.record(keep);
                keep
            },
        ))
    }

    /// Formats the EXPLAIN skip-index line for an eligible scan, or `None`
    /// when pruning is disabled/ineligible/no index applies.
    pub(crate) fn skip_index_plan_line(
        &self,
        schema: &TableSchema,
        alias: &str,
        plan: Option<&TableScanPlan>,
        has_index_or_vector: bool,
        where_clause: Option<&Expr>,
    ) -> Option<String> {
        if !self.skip_index_enabled() || has_index_or_vector {
            return None;
        }
        let where_clause = where_clause?;
        let eligible = matches!(
            plan.map(|p| &p.access),
            None | Some(ScanAccess::PkRanges(_))
        );
        if !eligible {
            return None;
        }
        let config = self.skip_config_snapshot();
        if config.defs_for(&schema.name).is_empty() {
            return None;
        }
        let names = colstats::matching_skip_index_names(schema, alias, where_clause, &config);
        if names.is_empty() {
            return None;
        }
        Some(format!(
            "SkipIndex {} [{}]",
            names.join(", "),
            super::query::render_expr(where_clause)
        ))
    }
}
