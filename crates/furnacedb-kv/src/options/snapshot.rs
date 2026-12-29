//! RAII snapshot pin with a one-shot release hook.

use std::sync::Arc;

use crate::keys::SequenceNum;

/// Pinned read timestamp; releases automatically on drop if a hook was
/// attached, or explicitly via `DB::release_snapshot`.
pub struct Snapshot {
    pub seq: SequenceNum,
    closed: bool,
    release_hook: Option<Arc<dyn Fn(SequenceNum) + Send + Sync>>,
}

impl Snapshot {
    /// Create a snapshot without a release hook (caller manages release).
    pub fn new(seq: SequenceNum) -> Self {
        Snapshot {
            seq,
            closed: false,
            release_hook: None,
        }
    }

    /// Create a snapshot whose hook runs on drop / early release.
    pub fn with_release(seq: SequenceNum, hook: Arc<dyn Fn(SequenceNum) + Send + Sync>) -> Self {
        Snapshot {
            seq,
            closed: false,
            release_hook: Some(hook),
        }
    }

    /// Sequence number pinned by this snapshot.
    pub fn seq(&self) -> SequenceNum {
        self.seq
    }

    /// Whether the release hook has already run.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Release early (idempotent): marks closed and invokes the hook once.
    pub fn release_early(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(hook) = self.release_hook.take() {
            hook(self.seq);
        }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            if let Some(hook) = self.release_hook.take() {
                hook(self.seq);
            }
        }
    }
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("seq", &self.seq)
            .field("closed", &self.closed)
            .finish()
    }
}
