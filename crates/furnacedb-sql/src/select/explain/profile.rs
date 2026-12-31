//! `EXPLAIN ANALYZE` execution summary rendering from `QueryProfile` and metrics.

use crate::exec::SQL;
use crate::query::QueryProfile;

pub(super) struct AnalyzeMetrics {
    pub(super) vec_scans0: u64,
    pub(super) vec_cand0: u64,
}

pub(super) fn append_analyze_lines(
    sql: &SQL,
    lines: &mut Vec<String>,
    actual_rows: usize,
    actual_us: i64,
    metrics: AnalyzeMetrics,
    profile: Option<&QueryProfile>,
) {
    lines.push(format!(
        "Execution: {} rows in {}us",
        actual_rows, actual_us
    ));
    let m1 = sql.db.get_metrics();
    if m1.vec_index_scans > metrics.vec_scans0 {
        lines.push(format!(
            "Vector: {} candidates in {} scans",
            m1.vec_candidates.wrapping_sub(metrics.vec_cand0),
            m1.vec_index_scans.wrapping_sub(metrics.vec_scans0)
        ));
    }
    if let Some(profile) = profile {
        for op in profile.operators.iter().rev() {
            lines.push(format!(
                "Operator {}: rows_out={} batches={} elapsed_us={} peak_memory_bytes={}",
                op.name, op.rows_out, op.batches_out, op.elapsed_us, op.peak_memory_bytes
            ));
        }
        lines.push(format!(
            "Scan: rows_read={} blocks_checked={} blocks_pruned={}",
            profile.rows_read, profile.blocks_checked, profile.blocks_pruned
        ));
    }
}
