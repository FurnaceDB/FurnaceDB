//! Flush/compaction/WAL/manifest event callbacks.
//!
//! 对应 Zig: `src/kv/events.zig`；对应 Go: `kv/events.go`。
//!
//! Callbacks are stored behind `Arc` and invoked after the DB mutex has been
//! released (the DB queues events under the lock and dispatches them later).

use std::sync::Arc;

/// Flush start/end event payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlushInfo {
    pub file_num: u64,
    pub num_entries: usize,
    pub size_bytes: usize,
}

/// Compaction start/end event payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionInfo {
    pub level_from: usize,
    pub level_to: usize,
    pub num_inputs: usize,
    pub num_outputs: usize,
    pub input_bytes: u64,
    pub output_bytes: u64,
}

/// WAL creation event payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WalInfo {
    pub file_num: u64,
    pub bytes: usize,
}

pub type FlushCallback = Arc<dyn Fn(&FlushInfo) + Send + Sync>;
pub type CompactionCallback = Arc<dyn Fn(&CompactionInfo) + Send + Sync>;
pub type WalCallback = Arc<dyn Fn(&WalInfo) + Send + Sync>;
pub type ManifestCallback = Arc<dyn Fn(u64) + Send + Sync>;

/// Callback collection for engine events; all unset by default.
#[derive(Clone, Default)]
pub struct EventListener {
    pub on_flush_begin: Option<FlushCallback>,
    pub on_flush_end: Option<FlushCallback>,
    pub on_compaction_begin: Option<CompactionCallback>,
    pub on_compaction_end: Option<CompactionCallback>,
    pub on_wal_created: Option<WalCallback>,
    pub on_manifest_created: Option<ManifestCallback>,
}

impl EventListener {
    /// Create an empty listener.
    pub fn new() -> Self {
        EventListener::default()
    }

    /// Dispatch the flush-begin hook.
    pub fn flush_begin(&self, info: &FlushInfo) {
        if let Some(f) = &self.on_flush_begin {
            f(info);
        }
    }

    /// Dispatch the flush-end hook.
    pub fn flush_end(&self, info: &FlushInfo) {
        if let Some(f) = &self.on_flush_end {
            f(info);
        }
    }

    /// Dispatch the compaction-begin hook.
    pub fn compaction_begin(&self, info: &CompactionInfo) {
        if let Some(f) = &self.on_compaction_begin {
            f(info);
        }
    }

    /// Dispatch the compaction-end hook.
    pub fn compaction_end(&self, info: &CompactionInfo) {
        if let Some(f) = &self.on_compaction_end {
            f(info);
        }
    }

    /// Dispatch the WAL-created hook.
    pub fn wal_created(&self, info: &WalInfo) {
        if let Some(f) = &self.on_wal_created {
            f(info);
        }
    }

    /// Dispatch the manifest-created hook with the next file number.
    pub fn manifest_created(&self, next_file: u64) {
        if let Some(f) = &self.on_manifest_created {
            f(next_file);
        }
    }
}

impl std::fmt::Debug for EventListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventListener")
            .field("on_flush_begin", &self.on_flush_begin.is_some())
            .field("on_flush_end", &self.on_flush_end.is_some())
            .field("on_compaction_begin", &self.on_compaction_begin.is_some())
            .field("on_compaction_end", &self.on_compaction_end.is_some())
            .field("on_wal_created", &self.on_wal_created.is_some())
            .field("on_manifest_created", &self.on_manifest_created.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn listener_dispatches_configured_callbacks() {
        let count = Arc::new(AtomicUsize::new(0));
        let c2 = count.clone();
        let listener = EventListener {
            on_flush_end: Some(Arc::new(move |info: &FlushInfo| {
                if info.file_num == 7 && info.num_entries == 3 {
                    c2.fetch_add(1, Ordering::SeqCst);
                }
            })),
            ..EventListener::default()
        };
        listener.flush_end(&FlushInfo {
            file_num: 7,
            num_entries: 3,
            size_bytes: 10,
        });
        assert_eq!(count.load(Ordering::SeqCst), 1);
        // Unset hooks are no-ops.
        listener.flush_begin(&FlushInfo::default());
        listener.manifest_created(1);
    }
}
