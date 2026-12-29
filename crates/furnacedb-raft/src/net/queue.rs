//! Cooperative stop token and bounded per-peer send queue.

use super::*;

#[derive(Clone)]
pub struct StopToken {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl Default for StopToken {
    fn default() -> Self {
        Self::new()
    }
}

impl StopToken {
    /// Creates a fresh, non-stopped token.
    pub fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    /// Reports whether stop was signalled.
    pub fn is_stopped(&self) -> bool {
        *lock(&self.inner.0)
    }

    /// Blocks until stop is signalled (returns immediately if already
    /// stopped).
    pub fn wait_stopped(&self) {
        let mut guard = lock(&self.inner.0);
        while !*guard {
            guard = self.inner.1.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Waits up to `dur` for stop; returns true when stopped.
    pub fn wait_timeout(&self, dur: Duration) -> bool {
        let guard = lock(&self.inner.0);
        if *guard {
            return true;
        }
        let (guard, _) = self
            .inner
            .1
            .wait_timeout(guard, dur)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }

    pub(super) fn stop(&self) {
        let mut guard = lock(&self.inner.0);
        *guard = true;
        self.inner.1.notify_all();
    }
}

/// Bounded per-peer send queue drained by a sender thread.
///
/// FIFO so chunk runs stay contiguous. Full (by count OR bytes, always
/// keeping at least one item) drops OLDEST first and reports how many. Closed
/// queues free pushed inputs and report them dropped.
pub struct SendQueue {
    state: Mutex<QueueState>,
    cv: Condvar,
    max_items: usize,
    max_bytes: usize,
}

struct QueueState {
    items: VecDeque<Vec<u8>>,
    bytes: usize,
    closed: bool,
}

impl SendQueue {
    /// Creates a queue bounded by item count and byte size.
    pub fn new(max_items: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                bytes: 0,
                closed: false,
            }),
            cv: Condvar::new(),
            max_items,
            max_bytes,
        }
    }

    /// Enqueues owned bytes and returns the number of older items dropped.
    pub fn push(&self, b: Vec<u8>) -> usize {
        let mut st = lock(&self.state);
        if st.closed {
            return 1;
        }
        st.bytes += b.len();
        st.items.push_back(b);
        let mut dropped = 0usize;
        while (st.items.len() > self.max_items || st.bytes > self.max_bytes) && st.items.len() > 1 {
            if let Some(old) = st.items.pop_front() {
                st.bytes -= old.len();
                dropped += 1;
            }
        }
        self.cv.notify_one();
        dropped
    }

    /// Blocks until an item is available or the queue is closed and drained;
    /// returns `None` only in the latter case.
    pub fn pop(&self) -> Option<Vec<u8>> {
        let mut st = lock(&self.state);
        while st.items.is_empty() && !st.closed {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        if st.items.is_empty() {
            return None;
        }
        let out = st.items.pop_front();
        if let Some(ref v) = out {
            st.bytes -= v.len();
        }
        out
    }

    /// Idempotent close: wakes all waiters, which drain then exit.
    pub fn close(&self) {
        let mut st = lock(&self.state);
        st.closed = true;
        self.cv.notify_all();
    }

    /// Frees all queued items (teardown paths; idempotent).
    pub fn drain(&self) {
        let mut st = lock(&self.state);
        st.items.clear();
        st.bytes = 0;
    }

    /// Current number of queued items (diagnostics/tests).
    pub fn len(&self) -> usize {
        lock(&self.state).items.len()
    }

    /// Whether the queue currently holds no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
