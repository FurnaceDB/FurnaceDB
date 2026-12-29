use furnacedb_kv as kv;

use crate::tests::{must_get, open_test_db};
use crate::{Error, Txn};

#[test]
fn txn_row_locks() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.lock(b"k").unwrap();
    // Same owner may re-lock.
    t1.lock(b"k").unwrap();
    assert_eq!(t2.set(b"k", b"vX"), Err(Error::LockConflict));
    assert_eq!(t2.delete(b"k"), Err(Error::LockConflict));
    assert_eq!(t2.merge(b"k", b"m"), Err(Error::LockConflict));
    assert_eq!(t2.lock(b"k"), Err(Error::LockConflict));
    // Same owner writes while holding the lock.
    t1.set(b"k", b"v1").unwrap();
    t2.set(b"other", b"o").unwrap();
    t1.commit().unwrap();
    t2.commit().unwrap();
    must_get(&db, b"k", b"v1");
    must_get(&db, b"other", b"o");

    // Commit released t1's lock.
    let mut t3 = Txn::begin(&db).unwrap();
    t3.lock(b"k").unwrap();
    t3.set(b"k", b"v2").unwrap();
    t3.commit().unwrap();
    must_get(&db, b"k", b"v2");

    // Rollback releases locks.
    let mut t4 = Txn::begin(&db).unwrap();
    t4.lock(b"ln").unwrap();
    t4.rollback();
    let mut t5 = Txn::begin(&db).unwrap();
    t5.lock(b"ln").unwrap();
    t5.set(b"ln", b"v").unwrap();
    t5.commit().unwrap();
    must_get(&db, b"ln", b"v");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_shared_exclusive_locks_and_upgrade() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    let mut t3 = Txn::begin(&db).unwrap();

    t1.lock_shared(b"k").unwrap();
    t2.lock_shared(b"k").unwrap();
    assert_eq!(t3.lock(b"k"), Err(Error::LockConflict));
    assert_eq!(t1.lock(b"k"), Err(Error::LockConflict));
    // Another shared holder conflicts with an implicit X write check.
    assert_eq!(t1.set(b"k", b"v"), Err(Error::LockConflict));

    t2.rollback();
    // With the other S holder gone, t1 upgrades S -> X.
    t1.lock(b"k").unwrap();
    assert_eq!(t1.held_lock_mode(b"k"), Some(kv::LockMode::Exclusive));
    assert_eq!(t3.lock_shared(b"k"), Err(Error::LockConflict));
    t1.lock_shared(b"k").unwrap(); // X already covers S
    t1.rollback();

    t3.lock_shared(b"k").unwrap();
    let st = db.lock_stats();
    assert_eq!(st.active_locks, 1);
    assert_eq!(st.upgrades, 1);
    assert_eq!(st.conflict_rejects, 3);
}

#[test]
fn txn_lock_wait_wakes_on_release_and_timeout_is_clean() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    t1.lock(b"k").unwrap();

    // Timeout path: no waiter left, exact timeout error and metric.
    let mut t2 = Txn::begin(&db).unwrap();
    let started = Instant::now();
    assert_eq!(
        t2.lock_exclusive(b"k", kv::LockWait::Timeout(Duration::from_millis(30))),
        Err(Error::LockTimeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(20));
    assert_eq!(db.lock_stats().waiting_transactions, 0);
    assert_eq!(db.lock_stats().timeouts, 1);
    assert_eq!(db.get_metrics().lock_timeouts, 1);

    // Blocking path: a waiter wakes when the holder rolls back.
    let handle = (*db).clone();
    let (tx, rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let mut t3 = Txn::begin(&handle).unwrap();
        let res = t3.lock_exclusive(b"k", kv::LockWait::Forever);
        tx.send(res).unwrap();
        t3.rollback();
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.lock_stats().waiting_transactions != 1 {
        assert!(Instant::now() < deadline, "waiter was not enqueued");
        std::thread::sleep(Duration::from_millis(1));
    }
    t1.rollback();
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
    thread.join().unwrap();
    let st = db.lock_stats();
    assert_eq!(st.waiting_transactions, 0);
    assert_eq!(st.active_locks, 0);
    assert!(st.waits >= 1);
}

#[test]
fn txn_table_range_prefix_locks_conflict_with_rows() {
    use std::time::{Duration, Instant};
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    t1.lock_table_prefix(b"t", b"p/", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    assert_eq!(
        t2.lock_table_row(b"t", b"p/a", kv::LockMode::Exclusive, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    t2.rollback();
    let mut t3 = Txn::begin(&db).unwrap();
    t3.lock_table_row(b"t", b"q/a", kv::LockMode::Exclusive, kv::LockWait::NoWait)
        .unwrap();
    let mut t4 = Txn::begin(&db).unwrap();
    assert_eq!(
        t4.lock_table_prefix(
            b"t",
            b"p/sub/",
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait
        ),
        Err(Error::LockConflict)
    );
    t4.rollback();
    t1.rollback();

    let mut t5 = Txn::begin(&db).unwrap();
    t5.lock_table_row(b"t", b"p/a", kv::LockMode::Exclusive, kv::LockWait::NoWait)
        .unwrap();
    let mut t6 = Txn::begin(&db).unwrap();
    let started = Instant::now();
    assert_eq!(
        t6.lock_table_prefix(
            b"t",
            b"p/",
            kv::LockMode::Shared,
            kv::LockWait::Timeout(Duration::from_millis(25))
        ),
        Err(Error::LockTimeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(15));
    t3.rollback();
    t5.rollback();
    t6.rollback();
    // Once the conflicting row X is gone, the range S lock succeeds.
    let mut t7 = Txn::begin(&db).unwrap();
    t7.lock_table_prefix(b"t", b"p/", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    t7.rollback();
}

#[test]
fn txn_table_row_and_metadata_lock_hierarchy() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    let mut t3 = Txn::begin(&db).unwrap();
    t1.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    t2.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    assert_eq!(
        t3.lock_table(b"t", kv::LockMode::Exclusive, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    // Row S acquires table IS automatically (covered by existing table S).
    t1.lock_table_row(b"t", b"r1", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    assert_eq!(
        t1.held_table_row_lock_mode(b"t", b"r1"),
        Some(kv::LockMode::Shared)
    );
    assert!(t1
        .lock_table_row(b"t", b"r1", kv::LockMode::Exclusive, kv::LockWait::NoWait)
        .is_err());
    // Two row-X locks on different rows only need compatible table IX.
    t2.rollback();
    t3.rollback();
    t1.rollback();

    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.lock_table_row(b"t", b"r1", kv::LockMode::Exclusive, kv::LockWait::NoWait)
        .unwrap();
    t2.lock_table_row(b"t", b"r2", kv::LockMode::Exclusive, kv::LockWait::NoWait)
        .unwrap();
    assert_eq!(
        t2.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    assert_eq!(
        t2.lock_metadata(b"cat:t", kv::LockMode::Shared, kv::LockWait::NoWait),
        Ok(())
    );
    let mut t3 = Txn::begin(&db).unwrap();
    assert_eq!(
        t3.lock_metadata(b"cat:t", kv::LockMode::Exclusive, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    t1.rollback();
    t2.rollback();
    t3.rollback();
}

#[test]
fn txn_lock_deadlock_detected_via_wait_for_graph() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.lock(b"a").unwrap();
    t2.lock(b"b").unwrap();

    let (tx, rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let res = t2.lock_exclusive(b"a", kv::LockWait::Forever);
        tx.send(res).unwrap();
        t2.rollback();
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.lock_stats().waiting_transactions != 1 {
        assert!(Instant::now() < deadline, "t2 did not wait on a");
        std::thread::sleep(Duration::from_millis(1));
    }
    // T1 waiting on b (held by T2) would form T1 -> T2 -> T1.
    assert_eq!(
        t1.lock_exclusive(b"b", kv::LockWait::Forever),
        Err(Error::Deadlock)
    );
    assert_eq!(db.lock_stats().deadlocks, 1);
    assert_eq!(db.get_metrics().lock_deadlocks, 1);
    t1.rollback();
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
    thread.join().unwrap();
    assert_eq!(db.lock_stats().active_locks, 0);
}

#[test]
fn txn_raw_and_table_scoped_locks_conflict_both_directions() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    t1.lock_table_row(b"t", b"rk", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    assert_eq!(t2.set(b"rk", b"v"), Err(Error::LockConflict));
    t2.rollback();
    t1.rollback();

    let mut t3 = Txn::begin(&db).unwrap();
    t3.lock_table_range(
        b"t",
        b"r",
        Some(b"s"),
        kv::LockMode::Shared,
        kv::LockWait::NoWait,
    )
    .unwrap();
    let mut t4 = Txn::begin(&db).unwrap();
    assert_eq!(t4.set(b"rk", b"v"), Err(Error::LockConflict));
    t4.rollback();
    t3.rollback();

    let mut t5 = Txn::begin(&db).unwrap();
    t5.lock_shared(b"rk").unwrap();
    let mut t6 = Txn::begin(&db).unwrap();
    assert_eq!(
        t6.lock_table_row(b"t", b"rk", kv::LockMode::Exclusive, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    t6.rollback();
    t5.rollback();
}

#[test]
fn txn_writes_upgrade_cross_namespace_locks_before_buffering() {
    let db = open_test_db();
    // Raw write upgrades a held table-row S lock to X.
    let mut t1 = Txn::begin(&db).unwrap();
    t1.lock_table_row(b"t", b"rk", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    t1.set(b"rk", b"v").unwrap();
    assert_eq!(
        t1.held_table_row_lock_mode(b"t", b"rk"),
        Some(kv::LockMode::Exclusive)
    );
    let mut t2 = Txn::begin(&db).unwrap();
    assert_eq!(
        t2.lock_table_row(b"t", b"rk", kv::LockMode::Shared, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    t2.rollback();
    t1.rollback();

    // In-table write upgrades a held raw row S lock to X.
    let mut t3 = Txn::begin(&db).unwrap();
    t3.lock_shared(b"rk").unwrap();
    t3.set_in_table(b"t", b"rk", b"v").unwrap();
    assert_eq!(t3.held_lock_mode(b"rk"), Some(kv::LockMode::Exclusive));
    let mut t4 = Txn::begin(&db).unwrap();
    assert_eq!(t4.lock_shared(b"rk"), Err(Error::LockConflict));
    t4.rollback();
    t3.rollback();
}

#[test]
fn txn_set_in_table_owns_table_intent_and_respects_shared_table_locks() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    t2.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait)
        .unwrap();
    // Writing a table row must fail while another transaction keeps table S,
    // even when the call did not go through SQL's begin_table_write helper.
    assert_eq!(
        t1.set_in_table(b"t", b"row/1", b"v"),
        Err(Error::LockConflict)
    );
    assert_eq!(t1.delete_in_table(b"t", b"row/1"), Err(Error::LockConflict));
    t2.rollback();
    // With the other S gone, the write upgrades the transaction's own S to
    // SIX (S + IX) and blocks a later table S.
    t1.set_in_table(b"t", b"row/1", b"v").unwrap();
    let mut t3 = Txn::begin(&db).unwrap();
    assert_eq!(
        t3.lock_table(b"t", kv::LockMode::Shared, kv::LockWait::NoWait),
        Err(Error::LockConflict)
    );
    t3.rollback();
    t1.rollback();
}
