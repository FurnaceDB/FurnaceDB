//! Shared execution context for pipeline operators: limits, cancellation,
//! timeout deadline, memory accounting and per-operator profiles.

use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::exec::batch::BatchConfig;
use crate::exec::SQL;
use crate::query::{
    CancelToken, OperatorKind, OperatorProfile, QueryLimits, QueryProfile, Resource,
};

/// Static descriptor registered when an operator node is constructed.
pub(crate) struct OpDescriptor {
    pub(crate) kind: OperatorKind,
    pub(crate) name: String,
}

struct NodeStats {
    kind: OperatorKind,
    name: String,
    rows_out: u64,
    batches_out: u64,
    elapsed_us: u64,
    mem_current: usize,
    peak_memory_bytes: usize,
}

pub(crate) struct ExecCtx<'a> {
    pub(crate) sql: &'a mut SQL,
    pub(crate) cfg: BatchConfig,
    limits: QueryLimits,
    cancel: CancelToken,
    deadline: Option<Instant>,
    timeout_ms: u64,
    rows_read: u64,
    result_rows: u64,
    nodes: Vec<NodeStats>,
    current_node: Option<usize>,
    unscoped_mem: usize,
    total_memory: usize,
    peak_memory: usize,
}

impl<'a> ExecCtx<'a> {
    pub(crate) fn new(
        sql: &'a mut SQL,
        cfg: BatchConfig,
        limits: QueryLimits,
        cancel: CancelToken,
        deadline: Option<Instant>,
        descriptors: Vec<OpDescriptor>,
    ) -> ExecCtx<'a> {
        let timeout_ms = limits
            .max_execution_time
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let nodes = descriptors
            .into_iter()
            .map(|d| NodeStats {
                kind: d.kind,
                name: d.name,
                rows_out: 0,
                batches_out: 0,
                elapsed_us: 0,
                mem_current: 0,
                peak_memory_bytes: 0,
            })
            .collect();
        ExecCtx {
            sql,
            cfg,
            limits,
            cancel,
            deadline,
            timeout_ms,
            rows_read: 0,
            result_rows: 0,
            nodes,
            current_node: None,
            unscoped_mem: 0,
            total_memory: 0,
            peak_memory: 0,
        }
    }

    /// Cooperative checkpoint: cancel first, then deadline.
    pub(crate) fn checkpoint(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::QueryCancelled);
        }
        if let Some(deadline) = self.deadline {
            if Instant::now() >= deadline {
                return Err(Error::QueryTimeout {
                    limit_ms: self.timeout_ms,
                });
            }
        }
        Ok(())
    }

    /// Accounts `n` scanned rows and enforces `max_rows_read`.
    pub(crate) fn note_rows_read(&mut self, n: u64) -> Result<()> {
        let observed = self
            .rows_read
            .checked_add(n)
            .ok_or(Error::ResourceExhausted {
                resource: Resource::RowsRead,
                limit: u64::MAX,
                observed: u64::MAX,
            })?;
        self.rows_read = observed;
        if let Some(limit) = self.limits.max_rows_read {
            if observed > limit {
                return Err(Error::ResourceExhausted {
                    resource: Resource::RowsRead,
                    limit,
                    observed,
                });
            }
        }
        Ok(())
    }

    /// Accounts one final result row and enforces `max_result_rows`.
    pub(crate) fn note_result_row(&mut self) -> Result<()> {
        let observed = self
            .result_rows
            .checked_add(1)
            .ok_or(Error::ResourceExhausted {
                resource: Resource::ResultRows,
                limit: u64::MAX,
                observed: u64::MAX,
            })?;
        self.result_rows = observed;
        if let Some(limit) = self.limits.max_result_rows {
            if observed > limit {
                return Err(Error::ResourceExhausted {
                    resource: Resource::ResultRows,
                    limit,
                    observed,
                });
            }
        }
        Ok(())
    }

    /// Sets the operator node whose state `report_memory` updates.
    pub(crate) fn set_current_node(&mut self, node: Option<usize>) -> Option<usize> {
        std::mem::replace(&mut self.current_node, node)
    }

    /// Replaces the current node's retained-state estimate and enforces
    /// `max_memory_bytes`; also updates node/query peak estimates.
    pub(crate) fn report_memory(&mut self, new_bytes: usize) -> Result<()> {
        let old = match self.current_node {
            Some(id) => self.nodes.get(id).map(|n| n.mem_current).unwrap_or(0),
            None => self.unscoped_mem,
        };
        let new_total = if new_bytes >= old {
            let delta = new_bytes - old;
            self.total_memory
                .checked_add(delta)
                .ok_or(Error::ResourceExhausted {
                    resource: Resource::MemoryBytes,
                    limit: self
                        .limits
                        .max_memory_bytes
                        .map(|v| u64::try_from(v).unwrap_or(u64::MAX))
                        .unwrap_or(u64::MAX),
                    observed: u64::MAX,
                })?
        } else {
            self.total_memory.saturating_sub(old - new_bytes)
        };
        if let Some(limit) = self.limits.max_memory_bytes {
            if new_total > limit {
                return Err(Error::ResourceExhausted {
                    resource: Resource::MemoryBytes,
                    limit: u64::try_from(limit).unwrap_or(u64::MAX),
                    observed: u64::try_from(new_total).unwrap_or(u64::MAX),
                });
            }
        }
        match self.current_node {
            Some(id) => {
                if let Some(node) = self.nodes.get_mut(id) {
                    node.mem_current = new_bytes;
                    if new_bytes > node.peak_memory_bytes {
                        node.peak_memory_bytes = new_bytes;
                    }
                }
            }
            None => self.unscoped_mem = new_bytes,
        }
        self.total_memory = new_total;
        if new_total > self.peak_memory {
            self.peak_memory = new_total;
        }
        Ok(())
    }

    pub(crate) fn record_batch(&mut self, node_id: usize, rows: u64, elapsed_us: u64) {
        if let Some(node) = self.nodes.get_mut(node_id) {
            node.rows_out = node.rows_out.saturating_add(rows);
            node.batches_out = node.batches_out.saturating_add(1);
            node.elapsed_us = node.elapsed_us.saturating_add(elapsed_us);
        }
    }

    pub(crate) fn build_profile(mut self, elapsed: Duration) -> QueryProfile {
        let operators = self
            .nodes
            .drain(..)
            .enumerate()
            .map(|(node_id, n)| OperatorProfile {
                node_id,
                kind: n.kind,
                name: n.name,
                rows_out: n.rows_out,
                batches_out: n.batches_out,
                elapsed_us: n.elapsed_us,
                peak_memory_bytes: n.peak_memory_bytes,
            })
            .collect();
        let (blocks_checked, blocks_pruned) = self.sql.block_stats_snapshot();
        QueryProfile {
            elapsed_us: u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            rows_read: self.rows_read,
            result_rows: self.result_rows,
            peak_memory_bytes: self.peak_memory,
            operators,
            blocks_checked,
            blocks_pruned,
        }
    }
}
