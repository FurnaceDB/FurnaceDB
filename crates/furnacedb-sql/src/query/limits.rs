//! Query resource limits and resource identifiers.

use std::fmt;
use std::time::Duration;

/// Resource kind reported by `Error::ResourceExhausted`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Resource {
    /// Rows yielded by scan sources (before WHERE filtering).
    RowsRead,
    /// Rows in the final result set.
    ResultRows,
    /// Estimated bytes retained in blocking operator state / result sink.
    MemoryBytes,
}

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Resource::RowsRead => f.write_str("rows_read"),
            Resource::ResultRows => f.write_str("result_rows"),
            Resource::MemoryBytes => f.write_str("memory_bytes"),
        }
    }
}

/// Per-query resource limits. All fields default to `None` (unlimited), so
/// existing callers keep their behavior unless they opt in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryLimits {
    /// Maximum rows produced by scan sources (before WHERE filtering).
    pub max_rows_read: Option<u64>,
    /// Maximum rows in the final `ResultSet`.
    pub max_result_rows: Option<u64>,
    /// Maximum estimated bytes retained by operator state / result rows.
    pub max_memory_bytes: Option<usize>,
    /// Wall-clock execution budget checked at operator checkpoints.
    pub max_execution_time: Option<Duration>,
}

impl QueryLimits {
    /// Convenience helper to check whether any limit is configured.
    pub fn is_unlimited(&self) -> bool {
        self.max_rows_read.is_none()
            && self.max_result_rows.is_none()
            && self.max_memory_bytes.is_none()
            && self.max_execution_time.is_none()
    }
}
