//! Blocking/non-blocking resource acquisition loop around `Condvar`.
//!
//! Lock ordering and deadlock checks live in `locks::LockManager`; this module
//! only owns the database-mutex wait loop, deadline arithmetic and the
//! post-wait grant race resolution.

use std::time::{Duration, Instant};

use crate::errors::{Error, Result};
use crate::locks::{LockManager, LockMode, LockPoll, LockResource, LockWait};

use super::super::helpers::map_lock_err;
use super::super::DB;

/// Upper bound for a single timeout wait. It keeps `Instant::checked_add`
/// representable while still treating absurd SQL `WAIT` values as effectively
/// unbounded without panicking.
const MAX_LOCK_WAIT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

fn lock_deadline(wait: LockWait) -> Result<Option<Instant>> {
    match wait {
        LockWait::Timeout(d) => Instant::now()
            .checked_add(d.min(MAX_LOCK_WAIT))
            .map(Some)
            .ok_or(Error::InvalidOptions),
        _ => Ok(None),
    }
}

/// True when a waiter woke up on timeout after another thread already granted
/// the covering lock while it slept (the grant must win over the stale timer).
fn granted_on_timeout(
    locks: &LockManager,
    txn_id: u64,
    resource: &LockResource,
    mode: LockMode,
) -> bool {
    locks
        .held_mode(txn_id, resource)
        .is_some_and(|held| held.covers(mode))
}

pub(super) fn acquire_resource_lock(
    db: &DB,
    resource: &LockResource,
    txn_id: u64,
    mode: LockMode,
    wait: LockWait,
) -> Result<()> {
    let deadline = lock_deadline(wait)?;
    let blocking = !matches!(wait, LockWait::NoWait);
    let mut g = db.lock_inner();
    loop {
        if let Err(err) = g.check_open() {
            if blocking {
                g.txns.locks.cancel_wait(txn_id, resource);
            }
            drop(g);
            db.lock_cv.notify_all();
            return Err(err);
        }
        if blocking && !g.txns.live(txn_id) {
            g.txns.locks.cancel_wait(txn_id, resource);
            drop(g);
            db.lock_cv.notify_all();
            return Err(Error::TxnClosed);
        }
        if !blocking {
            let res = g
                .txns
                .locks
                .try_acquire(txn_id, resource, mode)
                .map_err(map_lock_err);
            drop(g);
            if res.is_ok() {
                db.lock_cv.notify_all();
            }
            return res;
        }
        match g.txns.locks.begin_wait(txn_id, resource, mode) {
            LockPoll::Acquired => {
                drop(g);
                db.lock_cv.notify_all();
                return Ok(());
            }
            LockPoll::Deadlock => {
                drop(g);
                db.lock_cv.notify_all();
                return Err(Error::Deadlock);
            }
            LockPoll::Waiting => {}
        }
        g = match deadline {
            Some(d) => {
                let now = Instant::now();
                if now >= d {
                    g.txns.locks.cancel_wait(txn_id, resource);
                    g.txns.locks.note_timeout();
                    drop(g);
                    db.lock_cv.notify_all();
                    return Err(Error::LockTimeout);
                }
                let (mut ng, out) = db
                    .lock_cv
                    .wait_timeout(g, d - now)
                    .unwrap_or_else(|p| p.into_inner());
                if out.timed_out() {
                    if granted_on_timeout(&ng.txns.locks, txn_id, resource, mode) {
                        drop(ng);
                        db.lock_cv.notify_all();
                        return Ok(());
                    }
                    ng.txns.locks.cancel_wait(txn_id, resource);
                    ng.txns.locks.note_timeout();
                    drop(ng);
                    db.lock_cv.notify_all();
                    return Err(Error::LockTimeout);
                }
                ng
            }
            None => db.lock_cv.wait(g).unwrap_or_else(|p| p.into_inner()),
        };
    }
}

#[cfg(test)]
pub(super) fn test_lock_deadline(wait: LockWait) -> Result<Option<Instant>> {
    lock_deadline(wait)
}

#[cfg(test)]
pub(super) fn test_granted_on_timeout(
    locks: &LockManager,
    txn_id: u64,
    resource: &LockResource,
    mode: LockMode,
) -> bool {
    granted_on_timeout(locks, txn_id, resource, mode)
}
