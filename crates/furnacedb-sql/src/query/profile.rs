//! Structured query execution profiles shared with EXPLAIN ANALYZE.

/// Coarse operator class shown in profiles and EXPLAIN output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OperatorKind {
    Scan,
    Filter,
    Project,
    Join,
    Aggregate,
    Sort,
    Distinct,
    Limit,
    Sink,
}

impl OperatorKind {
    /// Stable lowercase label used in profile lines.
    pub fn as_str(self) -> &'static str {
        match self {
            OperatorKind::Scan => "scan",
            OperatorKind::Filter => "filter",
            OperatorKind::Project => "project",
            OperatorKind::Join => "join",
            OperatorKind::Aggregate => "aggregate",
            OperatorKind::Sort => "sort",
            OperatorKind::Distinct => "distinct",
            OperatorKind::Limit => "limit",
            OperatorKind::Sink => "sink",
        }
    }
}

/// Profile counters for one operator node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorProfile {
    pub node_id: usize,
    pub kind: OperatorKind,
    pub name: String,
    pub rows_out: u64,
    pub batches_out: u64,
    /// Inclusive wall time spent in `next_batch` (includes child pulls).
    pub elapsed_us: u64,
    /// Peak estimated bytes reported by this operator's retained state.
    pub peak_memory_bytes: usize,
}

/// Profile for one completed successful query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryProfile {
    pub elapsed_us: u64,
    pub rows_read: u64,
    pub result_rows: u64,
    pub peak_memory_bytes: usize,
    /// Operators in deterministic construction (tree) order.
    pub operators: Vec<OperatorProfile>,
    /// Candidate data blocks evaluated by skip-index block filters.
    pub blocks_checked: u64,
    /// Candidate data blocks skipped before decoding by block filters.
    pub blocks_pruned: u64,
}
