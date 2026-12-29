use std::time::Duration;

use crate::locks::{LockManager, LockMode, LockPoll, LockResource, LockWait};

#[test]
fn timeout_paths_are_overflow_safe_and_prefer_concurrent_grants() {
    // Absurd durations are bounded before `Instant` arithmetic, so hostile SQL
    // `WAIT <u64::MAX>` cannot panic the process.
    assert!(super::wait::test_lock_deadline(LockWait::Timeout(Duration::MAX)).is_ok());

    let mut lm = LockManager::new();
    let r = LockResource::row(b"k");
    lm.try_acquire(1, &r, LockMode::Exclusive).unwrap();
    assert_eq!(lm.begin_wait(2, &r, LockMode::Exclusive), LockPoll::Waiting);
    // Releasing the blocker while txn 2 sleeps grants the lock; a stale timer
    // must observe the grant instead of returning LockTimeout and leaving the
    // lock dangling.
    assert!(lm.release_all(1));
    assert_eq!(lm.held_mode(2, &r), Some(LockMode::Exclusive));
    assert!(super::wait::test_granted_on_timeout(
        &lm,
        2,
        &r,
        LockMode::Exclusive
    ));
    let r2 = LockResource::row(b"k2");
    lm.try_acquire(3, &r2, LockMode::Shared).unwrap();
    assert!(!super::wait::test_granted_on_timeout(
        &lm,
        3,
        &r2,
        LockMode::Update
    ));
}
