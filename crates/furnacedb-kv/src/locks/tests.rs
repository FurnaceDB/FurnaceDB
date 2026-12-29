use super::*;

#[test]
fn lock_mode_compatibility_and_combination() {
    use LockMode::*;
    assert!(Shared.compatible(Shared));
    assert!(Shared.compatible(Update));
    assert!(!Shared.compatible(Exclusive));
    assert!(IntentionShared.compatible(IntentionExclusive));
    assert!(IntentionExclusive.compatible(IntentionExclusive));
    assert!(!IntentionExclusive.compatible(Shared));
    assert!(!SharedIntentionExclusive.compatible(IntentionExclusive));
    assert!(!Exclusive.compatible(IntentionShared));
    assert!(Exclusive.covers(Shared));
    assert!(Exclusive.covers(IntentionExclusive));
    assert!(Update.covers(Shared));
    assert!(!Update.covers(Exclusive));
    assert!(SharedIntentionExclusive.covers(Shared));
    assert!(SharedIntentionExclusive.covers(IntentionExclusive));
    assert_eq!(Shared.combine(IntentionExclusive), SharedIntentionExclusive);
    assert_eq!(
        IntentionShared.combine(IntentionExclusive),
        IntentionExclusive
    );
    assert_eq!(Shared.combine(Exclusive), Exclusive);
    assert_eq!(Update.combine(Shared), Update);
    // Update + IX cannot drop IX; promote conservatively to Exclusive.
    assert_eq!(Update.combine(IntentionExclusive), Exclusive);
    assert_eq!(IntentionExclusive.combine(Update), Exclusive);
    assert_eq!(SharedIntentionExclusive.combine(Update), Exclusive);
    assert!(!Update.covers(IntentionExclusive));
    assert!(!SharedIntentionExclusive.covers(Update));
    assert!(Update.covers(Shared));
    assert!(SharedIntentionExclusive.covers(IntentionExclusive));
}

#[test]
fn lock_manager_shared_exclusive_and_upgrade() {
    let mut lm = LockManager::new();
    let row = LockResource::row(b"k");
    lm.try_acquire(1, &row, LockMode::Shared).unwrap();
    lm.try_acquire(2, &row, LockMode::Shared).unwrap();
    assert_eq!(
        lm.try_acquire(3, &row, LockMode::Exclusive),
        Err(LockError::Conflict)
    );
    assert_eq!(lm.held_mode(1, &row), Some(LockMode::Shared));
    // Upgrading while another S holder exists waits/fails.
    assert_eq!(
        lm.try_acquire(1, &row, LockMode::Exclusive),
        Err(LockError::Conflict)
    );
    assert!(lm.release_all(2));
    lm.try_acquire(1, &row, LockMode::Exclusive).unwrap();
    assert_eq!(lm.held_mode(1, &row), Some(LockMode::Exclusive));
    assert_eq!(lm.stats().active_locks, 1);
    assert_eq!(lm.stats().upgrades, 1);
    assert!(lm.release_all(1));
    assert_eq!(lm.stats().active_locks, 0);
}

#[test]
fn lock_manager_wait_queue_and_deadlock_graph() {
    let mut lm = LockManager::new();
    let a = LockResource::row(b"a");
    let b = LockResource::row(b"b");
    lm.try_acquire(1, &a, LockMode::Exclusive).unwrap();
    lm.try_acquire(2, &b, LockMode::Exclusive).unwrap();
    assert_eq!(lm.begin_wait(2, &a, LockMode::Exclusive), LockPoll::Waiting);
    // T1 waiting for b (held by T2) would create T1 -> T2 -> T1.
    assert_eq!(
        lm.begin_wait(1, &b, LockMode::Exclusive),
        LockPoll::Deadlock
    );
    assert_eq!(lm.stats().deadlocks, 1);
    assert!(lm.release_all(1));
    assert_eq!(lm.held_mode(2, &a), Some(LockMode::Exclusive));
    assert_eq!(lm.held_mode(2, &b), Some(LockMode::Exclusive));
    assert_eq!(lm.stats().waiting_transactions, 0);
}

#[test]
fn lock_manager_table_range_and_point_conflicts() {
    let mut lm = LockManager::new();
    let table = LockResource::table(b"t");
    let prefix = LockResource::table_prefix(b"t", b"p/");
    let row_in = LockResource::table_row(b"t", b"p/a");
    let row_out = LockResource::table_row(b"t", b"q/a");
    lm.try_acquire(1, &table, LockMode::IntentionShared)
        .unwrap();
    lm.try_acquire(1, &prefix, LockMode::Shared).unwrap();
    assert!(lm.conflicts_with_other(&row_in, 2, LockMode::Exclusive));
    assert!(!lm.conflicts_with_other(&row_out, 2, LockMode::Exclusive));
    assert!(lm.conflicts_with_other(
        &LockResource::table_range(b"t", b"p/sub/", Some(b"p/sub0".to_vec())),
        2,
        LockMode::Exclusive
    ));
    assert!(!lm.conflicts_with_other(
        &LockResource::table_range(b"t", b"r/", Some(b"s/".to_vec())),
        2,
        LockMode::Exclusive
    ));
    // Point X held first also conflicts with a later range S request.
    lm.try_acquire(2, &row_out, LockMode::Exclusive).unwrap();
    let range_all = LockResource::table_range(b"t", b"", None);
    assert_eq!(
        lm.try_acquire(3, &range_all, LockMode::Shared),
        Err(LockError::Conflict)
    );
    assert_eq!(prefix_successor(b"p/"), Some(b"p0".to_vec()));
    assert_eq!(prefix_successor(&[0xff, 0xff]), None);
}

#[test]
fn lock_manager_cross_namespace_row_table_conflicts() {
    let mut lm = LockManager::new();
    let raw = LockResource::row(b"rk");
    let scoped = LockResource::table_row(b"t", b"rk");
    let range = LockResource::table_range(b"t", b"r", Some(b"s".to_vec()));
    let table = LockResource::table(b"t");
    // Scoped row X blocks raw row X/write check.
    lm.try_acquire(1, &scoped, LockMode::Exclusive).unwrap();
    assert_eq!(
        lm.try_acquire(2, &raw, LockMode::Exclusive),
        Err(LockError::Conflict)
    );
    assert_eq!(
        lm.try_acquire(2, &table, LockMode::IntentionExclusive),
        Ok(())
    );
    lm.release_all(1);
    // Raw row X blocks scoped row/range X.
    lm.try_acquire(1, &raw, LockMode::Exclusive).unwrap();
    assert_eq!(
        lm.try_acquire(2, &scoped, LockMode::Exclusive),
        Err(LockError::Conflict)
    );
    assert_eq!(
        lm.try_acquire(2, &range, LockMode::Exclusive),
        Err(LockError::Conflict)
    );
    lm.release_all(2);
    lm.release_all(1);
    // Range S blocks a raw row inside it, not outside.
    lm.try_acquire(1, &range, LockMode::Shared).unwrap();
    assert!(lm.conflicts_with_other(&raw, 2, LockMode::Exclusive));
    let outside = LockResource::row(b"x");
    assert!(!lm.conflicts_with_other(&outside, 2, LockMode::Exclusive));
    lm.release_all(1);
}

#[test]
fn lock_manager_upgrade_wait_deadlock_and_try_acquire_clears_waiter() {
    let mut lm = LockManager::new();
    let a = LockResource::row(b"a");
    let b = LockResource::row(b"b");
    // Queue-induced cycle: t1 holds a; t2 holds b and waits on a; t3 waits
    // on b ahead of t1, so t1's S wait on b would close
    // t1 -> t3 -> t2 -> t1 and must fail as Deadlock instead of queueing.
    lm.try_acquire(1, &a, LockMode::Exclusive).unwrap();
    lm.try_acquire(2, &b, LockMode::Shared).unwrap();
    assert_eq!(lm.begin_wait(2, &a, LockMode::Shared), LockPoll::Waiting);
    assert_eq!(lm.begin_wait(3, &b, LockMode::Exclusive), LockPoll::Waiting);
    assert_eq!(lm.begin_wait(1, &b, LockMode::Shared), LockPoll::Deadlock);
    assert_eq!(lm.stats().deadlocks, 1);
    assert_eq!(lm.stats().waiting_transactions, 2);
    lm.release_all(1);
    lm.release_all(2);
    lm.release_all(3);

    // try_acquire for an already-queued txn clears its stale waiter.
    let r = LockResource::row(b"r");
    lm.try_acquire(1, &r, LockMode::Shared).unwrap();
    lm.try_acquire(2, &r, LockMode::Shared).unwrap();
    assert_eq!(lm.begin_wait(2, &r, LockMode::Exclusive), LockPoll::Waiting);
    assert_eq!(lm.stats().waiting_transactions, 1);
    assert_eq!(lm.try_acquire(2, &r, LockMode::Update), Ok(()));
    assert_eq!(lm.stats().waiting_transactions, 0);
    assert_eq!(lm.held_mode(2, &r), Some(LockMode::Update));
}

#[test]
fn lock_manager_fifo_fairness_and_timeout_cleanup() {
    let mut lm = LockManager::new();
    let r = LockResource::row(b"r");
    lm.try_acquire(1, &r, LockMode::Exclusive).unwrap();
    assert_eq!(lm.begin_wait(2, &r, LockMode::Exclusive), LockPoll::Waiting);
    assert_eq!(lm.begin_wait(3, &r, LockMode::Shared), LockPoll::Waiting);
    assert!(lm.release_all(1));
    // T2 was first and gets X; T3 must wait behind it even though S
    // would be compatible with the initial state.
    assert_eq!(lm.held_mode(2, &r), Some(LockMode::Exclusive));
    assert_eq!(lm.held_mode(3, &r), None);
    assert!(lm.cancel_wait(3, &r));
    lm.note_timeout();
    assert!(lm.cancel_wait(2, &r) || lm.held_mode(2, &r).is_some());
    assert!(lm.release_all(2));
    assert_eq!(lm.stats().active_locks, 0);
    assert_eq!(lm.stats().waiting_transactions, 0);
    assert!(lm.stats().timeouts >= 1);
}

#[test]
fn lock_manager_direct_table_and_child_conflicts() {
    use LockMode::*;
    let mut lm = LockManager::new();
    let table = LockResource::table(b"t");
    let row = LockResource::table_row(b"t", b"k");
    let prefix = LockResource::table_prefix(b"t", b"p/");

    // A child lock held directly (without an explicit intention lock) still
    // participates in the table hierarchy.
    lm.try_acquire(1, &row, Exclusive).unwrap();
    assert_eq!(lm.try_acquire(2, &table, Shared), Err(LockError::Conflict));
    assert_eq!(
        lm.try_acquire(2, &table, Exclusive),
        Err(LockError::Conflict)
    );
    // Table IX is compatible with a child X (which requires IX).
    lm.try_acquire(2, &table, IntentionExclusive).unwrap();
    lm.release_all(2);
    lm.release_all(1);

    // Table S allows child S (needs IS) but rejects child X (needs IX).
    lm.try_acquire(1, &table, Shared).unwrap();
    lm.try_acquire(2, &prefix, Shared).unwrap();
    assert_eq!(
        lm.try_acquire(3, &prefix, Exclusive),
        Err(LockError::Conflict)
    );
    lm.release_all(2);
    lm.release_all(3);
    lm.release_all(1);

    // A child S blocks table X but coexists with table S.
    lm.try_acquire(1, &prefix, Shared).unwrap();
    assert_eq!(
        lm.try_acquire(2, &table, Exclusive),
        Err(LockError::Conflict)
    );
    lm.try_acquire(2, &table, Shared).unwrap();
    lm.release_all(1);
    lm.release_all(2);
}

#[test]
fn cancel_wait_on_unrelated_resource_preserves_wait_for_edges() {
    let mut lm = LockManager::new();
    let a = LockResource::row(b"a");
    let b = LockResource::row(b"b");
    lm.try_acquire(1, &a, LockMode::Exclusive).unwrap();
    assert_eq!(lm.begin_wait(2, &a, LockMode::Exclusive), LockPoll::Waiting);
    assert_eq!(lm.wait_for_edges().get(&2), Some(&vec![1]));
    // Cancelling a resource where txn 2 is not queued must not erase its
    // wait-for edge on `a`.
    assert!(!lm.cancel_wait(2, &b));
    assert_eq!(lm.wait_for_edges().get(&2), Some(&vec![1]));
    assert!(lm.cancel_wait(2, &a));
    assert!(!lm.wait_for_edges().contains_key(&2));
    lm.release_all(1);
}

#[test]
fn empty_table_range_conflicts_with_no_other_range() {
    let mut lm = LockManager::new();
    let full = LockResource::table_range(b"t", b"a", Some(b"z".to_vec()));
    let empty = LockResource::table_range(b"t", b"m", Some(b"m".to_vec()));
    lm.try_acquire(1, &full, LockMode::Exclusive).unwrap();
    assert!(!lm.conflicts_with_other(&empty, 2, LockMode::Exclusive));
    lm.try_acquire(2, &empty, LockMode::Exclusive).unwrap();
    lm.try_acquire(1, &empty, LockMode::Exclusive).unwrap();
    lm.release_all(1);
    lm.release_all(2);
}
