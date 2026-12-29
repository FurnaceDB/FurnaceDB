//! Deferred database event queueing.
//!
//! Listeners are queued while the database mutex is held and dispatched by
//! `DB::run` after the mutex is released, so callbacks may safely call back
//! into the database.

use crate::events::{CompactionInfo, FlushInfo, WalInfo};

use super::DbInner;

impl DbInner {
    pub(super) fn queue_flush_begin(&mut self, info: FlushInfo) {
        if let Some(f) = self.opts.listener.on_flush_begin.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    pub(super) fn queue_flush_end(&mut self, info: FlushInfo) {
        if let Some(f) = self.opts.listener.on_flush_end.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    pub(super) fn queue_compaction_begin(&mut self, info: CompactionInfo) {
        if let Some(f) = self.opts.listener.on_compaction_begin.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    pub(super) fn queue_compaction_end(&mut self, info: CompactionInfo) {
        if let Some(f) = self.opts.listener.on_compaction_end.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    pub(super) fn queue_wal_created(&mut self, info: WalInfo) {
        if let Some(f) = self.opts.listener.on_wal_created.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    pub(super) fn queue_manifest_created(&mut self, next_file: u64) {
        if let Some(f) = self.opts.listener.on_manifest_created.clone() {
            self.pending_events.push(Box::new(move || f(next_file)));
        }
    }
}
