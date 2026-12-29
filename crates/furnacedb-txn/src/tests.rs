use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

static NEXT_TEMP_DIR_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> TempDir {
        let id = NEXT_TEMP_DIR_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("furnacedb-txn-test-{}-{}", std::process::id(), id));
        std::fs::create_dir_all(&path).expect("create temp dir");
        TempDir { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Test database + its unique temp dir; closed and removed on drop.
struct TestDb {
    db: kv::DB,
    _dir: TempDir,
}

impl std::ops::Deref for TestDb {
    type Target = kv::DB;

    fn deref(&self) -> &kv::DB {
        &self.db
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = self.db.close();
    }
}

fn open_test_db() -> TestDb {
    let dir = TempDir::new();
    let db = kv::DB::open(&dir.path, kv::Options::for_tests()).expect("open test db");
    TestDb { db, _dir: dir }
}

fn must_get(db: &kv::DB, key: &[u8], want: &[u8]) {
    let got = db
        .get(key)
        .unwrap_or_else(|err| panic!("get {:?}: {err}", key));
    assert_eq!(got.as_slice(), want, "get {:?}", key);
}

fn expect_not_found(db: &kv::DB, key: &[u8]) {
    match db.get(key) {
        Err(kv::Error::NotFound) => {}
        other => panic!("get {:?}: expected NotFound, got {:?}", key, other),
    }
}

fn bytes(value: &[u8]) -> Vec<u8> {
    value.to_vec()
}

fn row(key: &[u8], value: &[u8]) -> Kv {
    Kv {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

#[test]
fn txn_read_your_writes_invisible_until_commit() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"v0"));
    tx.set(b"k", b"v1").unwrap();
    tx.set(b"new", b"n").unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"v1"));
    assert_eq!(tx.get(b"new").unwrap(), bytes(b"n"));
    must_get(&db, b"k", b"v0");
    expect_not_found(&db, b"new");
    tx.commit().unwrap();
    must_get(&db, b"k", b"v1");
    must_get(&db, b"new", b"n");
}

#[test]
fn txn_rollback_and_repeatable_read() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.set(b"k", b"v1").unwrap();
    tx.delete(b"gone").unwrap();
    db.set(b"k", b"v2").unwrap();
    db.set(b"other", b"o").unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"v1"));
    // Snapshot isolation: writes committed after begin are not visible.
    assert_eq!(tx.get(b"other"), Err(Error::Kv(kv::Error::NotFound)));
    tx.rollback();
    must_get(&db, b"k", b"v2");
    must_get(&db, b"other", b"o");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_scan_overlay() {
    let db = open_test_db();
    db.set(b"a", b"1").unwrap();
    db.set(b"b", b"2").unwrap();
    db.set(b"c", b"3").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.set(b"b", b"20").unwrap();
    tx.delete(b"c").unwrap();
    tx.set(b"d", b"4").unwrap();
    let rows = tx.scan_prefix(b"").unwrap();
    assert_eq!(
        rows,
        vec![row(b"a", b"1"), row(b"b", b"20"), row(b"d", b"4")]
    );
    // Prefix filter.
    let rows2 = tx.scan_prefix(b"b").unwrap();
    assert_eq!(rows2, vec![row(b"b", b"20")]);
    tx.rollback();
}

#[test]
fn txn_merge_folds_over_snapshot_base() {
    let db = open_test_db();
    db.set(b"k", b"base").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.merge(b"k", b"m1").unwrap();
    tx.merge(b"k", b"m2").unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"base,m1,m2"));
    must_get(&db, b"k", b"base");
    tx.commit().unwrap();
    must_get(&db, b"k", b"base,m1,m2");
}

#[test]
fn txn_merge_scan_overlay_and_missing_base() {
    let db = open_test_db();
    db.set(b"a", b"A").unwrap();
    db.set(b"b", b"B").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.merge(b"a", b"x").unwrap();
    tx.merge(b"a", b"y").unwrap();
    tx.delete(b"b").unwrap();
    tx.set(b"c", b"C").unwrap();
    tx.merge(b"d", b"D1").unwrap();
    tx.merge(b"d", b"D2").unwrap();
    let rows = tx.scan_prefix(b"").unwrap();
    assert_eq!(
        rows,
        vec![row(b"a", b"A,x,y"), row(b"c", b"C"), row(b"d", b"D1,D2"),]
    );
    tx.commit().unwrap();
    must_get(&db, b"a", b"A,x,y");
    expect_not_found(&db, b"b");
    must_get(&db, b"c", b"C");
    must_get(&db, b"d", b"D1,D2");
}

#[test]
fn txn_write_write_conflict() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.set(b"k", b"from-t1").unwrap();
    t2.set(b"k", b"from-t2").unwrap();
    t1.commit().unwrap();
    assert_eq!(t2.commit(), Err(Error::WriteConflict));
    must_get(&db, b"k", b"from-t1");
    assert_eq!(db.get_metrics().write_conflicts, 1);
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_disjoint_and_read_only_commit() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    let ro = Txn::begin(&db).unwrap();
    t1.set(b"a", b"1").unwrap();
    t2.set(b"b", b"2").unwrap();
    t1.commit().unwrap();
    t2.commit().unwrap();
    ro.commit().unwrap();
    assert_eq!(db.get_metrics().write_conflicts, 0);
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    must_get(&db, b"a", b"1");
    must_get(&db, b"b", b"2");
}

#[test]
fn txn_read_prefix_detects_phantom_writes_and_range_deletes() {
    let db = open_test_db();
    db.set(b"t/1", b"v1").unwrap();

    // Concurrent point insert into a scanned prefix conflicts at commit.
    let mut tx = Txn::begin(&db).unwrap();
    tx.note_read_prefix(b"t/").unwrap();
    let mut other = Txn::begin(&db).unwrap();
    other.set(b"t/2", b"v2").unwrap();
    other.commit().unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));

    // Read-only strict-serializable transaction also detects phantoms.
    let mut ro = Txn::begin(&db).unwrap();
    ro.note_read_prefix(b"t/").unwrap();
    db.set(b"t/3", b"v3").unwrap();
    assert_eq!(ro.commit(), Err(Error::WriteConflict));

    // A concurrent range delete may invalidate any read prefix.
    let mut tx2 = Txn::begin(&db).unwrap();
    tx2.note_read_prefix(b"t/").unwrap();
    let mut rb = db.new_batch();
    rb.delete_range(b"t/0", b"t0");
    db.apply(&mut rb).unwrap();
    assert_eq!(tx2.commit(), Err(Error::WriteConflict));

    // Disjoint prefix does not conflict with a concurrent write.
    let mut ok = Txn::begin(&db).unwrap();
    ok.note_read_prefix(b"u/").unwrap();
    db.set(b"t/4", b"v4").unwrap();
    ok.commit().unwrap();

    // Empty prefix fences the whole keyspace.
    let mut all = Txn::begin(&db).unwrap();
    all.note_read_prefix(b"").unwrap();
    db.set(b"z", b"1").unwrap();
    assert_eq!(all.commit(), Err(Error::WriteConflict));
}

#[test]
fn txn_concurrent_range_conflicts() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.set(b"k", b"v1").unwrap();
    let mut rb = db.new_batch();
    rb.delete_range(b"m", b"z");
    db.apply(&mut rb).unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));
    must_get(&db, b"k", b"v0");
}

#[test]
fn txn_schema_conflict() {
    let db = open_test_db();
    db.set(b"cat/T", b"schema-v1").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    let c = db.get(b"cat/T").unwrap();
    assert_eq!(c, bytes(b"schema-v1"));
    tx.note_schema(b"T", b"cat/T", Some(&c)).unwrap();
    tx.set(b"row/1", b"v").unwrap();
    tx.note_row_write(b"T").unwrap();
    db.set(b"cat/T", b"schema-v2").unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));
    expect_not_found(&db, b"row/1");

    // Concurrent create: both observe the catalog key absent at snapshot.
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.set(b"cat/U", b"s1").unwrap();
    t1.note_schema(b"U", b"cat/U", None).unwrap();
    t2.set(b"cat/U", b"s1").unwrap();
    t2.note_schema(b"U", b"cat/U", None).unwrap();
    t1.commit().unwrap();
    assert_eq!(t2.commit(), Err(Error::WriteConflict));
    must_get(&db, b"cat/U", b"s1");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_schema_untracked_first_wins_and_empty_value() {
    let db = open_test_db();
    db.set(b"cat/T", b"s1").unwrap();

    // Row write without any schema observation fails and auto-rolls back.
    let mut tx = Txn::begin(&db).unwrap();
    tx.set(b"row/1", b"v").unwrap();
    tx.note_row_write(b"T").unwrap();
    assert_eq!(tx.commit(), Err(Error::SchemaUntracked));
    expect_not_found(&db, b"row/1");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    // First schema observation wins; a later duplicate is ignored.
    let mut tx = Txn::begin(&db).unwrap();
    tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
    tx.note_schema(b"T", b"cat/T", None).unwrap();
    tx.set(b"row/2", b"v2").unwrap();
    tx.note_row_write(b"T").unwrap();
    db.set(b"cat/T", b"s2").unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));
    expect_not_found(&db, b"row/2");

    // Present empty catalog bytes are distinct from absence.
    db.set(b"cat/E", b"").unwrap();
    let mut ok = Txn::begin(&db).unwrap();
    ok.note_schema(b"E", b"cat/E", Some(b"")).unwrap();
    ok.set(b"row/e", b"ok").unwrap();
    ok.note_row_write(b"E").unwrap();
    ok.commit().unwrap();
    must_get(&db, b"row/e", b"ok");

    // Absent expectation succeeds while the catalog key stays absent.
    let mut absent = Txn::begin(&db).unwrap();
    absent.note_schema(b"N", b"cat/N", None).unwrap();
    absent.set(b"row/n", b"ok").unwrap();
    absent.note_row_write(b"N").unwrap();
    absent.commit().unwrap();
    must_get(&db, b"row/n", b"ok");

    // Absent expectation conflicts once the catalog key appears.
    let mut absent_conflict = Txn::begin(&db).unwrap();
    absent_conflict.note_schema(b"M", b"cat/M", None).unwrap();
    absent_conflict.set(b"row/m", b"v").unwrap();
    absent_conflict.note_row_write(b"M").unwrap();
    db.set(b"cat/M", b"created").unwrap();
    assert_eq!(absent_conflict.commit(), Err(Error::WriteConflict));
    expect_not_found(&db, b"row/m");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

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
fn txn_savepoints() {
    let db = open_test_db();
    let mut tx = Txn::begin(&db).unwrap();
    tx.set(b"a", b"1").unwrap();
    tx.savepoint(b"sp1").unwrap();
    tx.set(b"b", b"2").unwrap();
    tx.delete(b"a").unwrap();
    tx.rollback_to(b"sp1").unwrap();
    assert_eq!(tx.get(b"a").unwrap(), bytes(b"1"));
    assert_eq!(tx.get(b"b"), Err(Error::Kv(kv::Error::NotFound)));
    tx.set(b"c", b"3").unwrap();
    tx.rollback_to(b"sp1").unwrap();
    assert_eq!(tx.get(b"c"), Err(Error::Kv(kv::Error::NotFound)));
    assert_eq!(tx.savepoint(b"sp1"), Err(Error::DuplicateSavepoint));
    assert_eq!(tx.rollback_to(b"nope"), Err(Error::NoSuchSavepoint));
    assert_eq!(tx.release_savepoint(b"nope"), Err(Error::NoSuchSavepoint));
    tx.release_savepoint(b"sp1").unwrap();
    assert_eq!(tx.rollback_to(b"sp1"), Err(Error::NoSuchSavepoint));
    tx.commit().unwrap();
    must_get(&db, b"a", b"1");
    expect_not_found(&db, b"b");
    expect_not_found(&db, b"c");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_savepoint_rolls_back_merge_ops() {
    let db = open_test_db();
    db.set(b"k", b"base").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.savepoint(b"sp").unwrap();
    tx.merge(b"k", b"m1").unwrap();
    tx.set(b"k", b"override").unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"override"));
    tx.rollback_to(b"sp").unwrap();
    assert_eq!(tx.get(b"k").unwrap(), bytes(b"base"));
    tx.commit().unwrap();
    must_get(&db, b"k", b"base");
}

#[test]
fn txn_register_unique_pending_and_savepoint_truncation() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t1.register_unique(b"u").unwrap();
    assert_eq!(t2.register_unique(b"u"), Err(Error::LockConflict));
    // Re-claiming by the same owner succeeds.
    t1.register_unique(b"u").unwrap();
    t1.commit().unwrap();
    // Claim released on unregister: t2 may now claim it.
    t2.register_unique(b"u").unwrap();
    t2.rollback();

    let mut t3 = Txn::begin(&db).unwrap();
    t3.register_unique(b"v").unwrap();
    let mut t4 = Txn::begin(&db).unwrap();
    assert_eq!(t4.register_unique(b"v"), Err(Error::LockConflict));
    // A failed claim does not close the transaction.
    t4.rollback();

    // Savepoint rollback truncates pending claims registered at or after it.
    let mut t5 = Txn::begin(&db).unwrap();
    t5.register_unique(b"p1").unwrap(); // cursor 0
    t5.set(b"a", b"1").unwrap(); // ops length 1
    t5.savepoint(b"sp").unwrap(); // batch_len 1
    t5.register_unique(b"p2").unwrap(); // cursor 1
    t5.rollback_to(b"sp").unwrap();

    let mut t6 = Txn::begin(&db).unwrap();
    t6.register_unique(b"p2").unwrap(); // truncated, so claimable
    assert_eq!(t6.register_unique(b"p1"), Err(Error::LockConflict));
    t6.rollback();
    t3.rollback();
    t5.rollback();

    let mut t7 = Txn::begin(&db).unwrap();
    t7.register_unique(b"p1").unwrap();
    t7.register_unique(b"p2").unwrap();
    t7.rollback();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_commit_failure_releases_locks_snapshot_and_unique_pending() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    let mut t1 = Txn::begin(&db).unwrap();
    let mut t2 = Txn::begin(&db).unwrap();
    t2.lock(b"lk").unwrap();
    t2.set(b"lk", b"x").unwrap();
    t2.register_unique(b"u2").unwrap();
    t2.note_read_key(b"k").unwrap();
    t1.set(b"k", b"v1").unwrap();
    t1.commit().unwrap();

    // t2's read dependency on k conflicts with t1's committed write.
    assert_eq!(t2.commit(), Err(Error::WriteConflict));
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    expect_not_found(&db, b"lk");
    must_get(&db, b"k", b"v1");

    // Locks and pending unique claims were released by the failed commit.
    let mut t3 = Txn::begin(&db).unwrap();
    t3.lock(b"lk").unwrap();
    t3.register_unique(b"u2").unwrap();
    t3.rollback();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_snapshot_pins_released() {
    let db = open_test_db();
    db.set(b"k", b"v0").unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    let mut t1 = Txn::begin(&db).unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 1);
    t1.set(b"k", b"v1").unwrap();
    t1.commit().unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    let mut t2 = Txn::begin(&db).unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 1);
    t2.set(b"k", b"v2").unwrap();
    t2.rollback();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    let mut t3 = Txn::begin(&db).unwrap();
    let mut t4 = Txn::begin(&db).unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 2);
    t3.set(b"k", b"w3").unwrap();
    t4.set(b"k", b"w4").unwrap();
    t3.commit().unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 1);
    assert_eq!(t4.commit(), Err(Error::WriteConflict));
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    {
        let mut t5 = Txn::begin(&db).unwrap();
        t5.set(b"k", b"dropped").unwrap();
        assert_eq!(db.get_metrics().pinned_snapshots, 1);
        // t5 drops while active: Drop rolls back and releases the pin.
    }
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    // Drop also releases row locks.
    {
        let mut t6 = Txn::begin(&db).unwrap();
        t6.lock(b"drop-lock").unwrap();
    }
    let mut t7 = Txn::begin(&db).unwrap();
    t7.lock(b"drop-lock").unwrap();
    t7.rollback();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn txn_empty_snapshot_sees_nothing() {
    let db = open_test_db();
    let tx = Txn::begin(&db).unwrap();
    db.set(b"k", b"v").unwrap();
    assert_eq!(tx.get(b"k"), Err(Error::Kv(kv::Error::NotFound)));
    assert_eq!(tx.get_opt(b"k").unwrap(), None);
    let rows = tx.scan_prefix(b"").unwrap();
    assert!(rows.is_empty(), "empty snapshot scan saw rows: {rows:?}");
    // Read-only commit must not conflict.
    tx.commit().unwrap();
    must_get(&db, b"k", b"v");
}

#[test]
fn txn_note_read_key_conflict_and_success() {
    let db = open_test_db();
    db.set(b"rk", b"v0").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    assert_eq!(tx.get(b"rk").unwrap(), bytes(b"v0"));
    tx.note_read_key(b"rk").unwrap();
    db.set(b"rk", b"v1").unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    must_get(&db, b"rk", b"v1");

    let mut tx = Txn::begin(&db).unwrap();
    assert_eq!(tx.get(b"rk").unwrap(), bytes(b"v1"));
    tx.note_read_key(b"rk").unwrap();
    tx.commit().unwrap();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    // A missing key read is also a dependency: a concurrent insert conflicts.
    let mut absent = Txn::begin(&db).unwrap();
    assert_eq!(absent.get_opt(b"missing").unwrap(), None);
    absent.note_read_key(b"missing").unwrap();
    db.set(b"missing", b"v").unwrap();
    assert_eq!(absent.commit(), Err(Error::WriteConflict));
    must_get(&db, b"missing", b"v");
}

#[test]
fn txn_fence_rows_conflicts_on_prefix_writes() {
    let db = open_test_db();
    db.set(b"cat/T", b"s1").unwrap();

    // FenceRows marks the table row-written; missing schema is untracked.
    let mut tx = Txn::begin(&db).unwrap();
    tx.fence_rows(b"T", b"row/").unwrap();
    assert_eq!(tx.commit(), Err(Error::SchemaUntracked));
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    // Concurrent write under the fenced prefix causes a write conflict.
    let mut tx = Txn::begin(&db).unwrap();
    tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
    tx.fence_rows(b"T", b"row/").unwrap();
    tx.set(b"other", b"o").unwrap();
    db.set(b"row/1", b"v").unwrap();
    assert_eq!(tx.commit(), Err(Error::WriteConflict));
    expect_not_found(&db, b"other");
    assert_eq!(db.get_metrics().pinned_snapshots, 0);

    // Writes outside the fenced prefix do not conflict.
    let mut tx = Txn::begin(&db).unwrap();
    tx.note_schema(b"T", b"cat/T", Some(b"s1")).unwrap();
    tx.fence_rows(b"T", b"row/").unwrap();
    tx.set(b"other", b"ok").unwrap();
    db.set(b"unrelated", b"u").unwrap();
    tx.commit().unwrap();
    must_get(&db, b"other", b"ok");
    must_get(&db, b"unrelated", b"u");
    must_get(&db, b"row/1", b"v");
}

#[test]
fn txn_get_opt_distinguishes_absent_and_empty() {
    let db = open_test_db();
    db.set(b"empty", b"").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    assert_eq!(tx.get(b"empty").unwrap(), bytes(b""));
    assert_eq!(tx.get_opt(b"empty").unwrap(), Some(bytes(b"")));
    assert_eq!(tx.get_opt(b"missing").unwrap(), None);
    assert_eq!(tx.get(b"missing"), Err(Error::Kv(kv::Error::NotFound)));
    tx.set(b"new-empty", b"").unwrap();
    assert_eq!(tx.get_opt(b"new-empty").unwrap(), Some(bytes(b"")));
    tx.delete(b"empty").unwrap();
    assert_eq!(tx.get_opt(b"empty").unwrap(), None);
    assert_eq!(tx.get(b"empty"), Err(Error::Kv(kv::Error::NotFound)));
    tx.commit().unwrap();
    must_get(&db, b"new-empty", b"");
    expect_not_found(&db, b"empty");
}

#[test]
fn closed_txn_rejects_all_operations() {
    let db = open_test_db();
    db.set(b"k", b"v").unwrap();
    let mut tx = Txn::begin(&db).unwrap();
    tx.abort_active();
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
    assert_eq!(tx.get(b"k"), Err(Error::TxnClosed));
    assert_eq!(tx.get_opt(b"k"), Err(Error::TxnClosed));
    assert_eq!(tx.scan_prefix(b""), Err(Error::TxnClosed));
    assert_eq!(tx.lock(b"k"), Err(Error::TxnClosed));
    assert_eq!(tx.set(b"k", b"v2"), Err(Error::TxnClosed));
    assert_eq!(tx.delete(b"k"), Err(Error::TxnClosed));
    assert_eq!(tx.merge(b"k", b"m"), Err(Error::TxnClosed));
    assert_eq!(tx.note_schema(b"T", b"cat/T", None), Err(Error::TxnClosed));
    assert_eq!(tx.note_row_write(b"T"), Err(Error::TxnClosed));
    assert_eq!(tx.fence_rows(b"T", b"row/"), Err(Error::TxnClosed));
    assert_eq!(tx.note_read_key(b"k"), Err(Error::TxnClosed));
    assert_eq!(tx.note_read_prefix(b"p/"), Err(Error::TxnClosed));
    assert_eq!(tx.savepoint(b"sp"), Err(Error::TxnClosed));
    assert_eq!(tx.rollback_to(b"sp"), Err(Error::TxnClosed));
    assert_eq!(tx.release_savepoint(b"sp"), Err(Error::TxnClosed));
    assert_eq!(tx.register_unique(b"u"), Err(Error::TxnClosed));
    assert_eq!(tx.commit(), Err(Error::TxnClosed));
    assert_eq!(db.get_metrics().pinned_snapshots, 0);
}

#[test]
fn concurrent_commits_same_key_serialize_atomically() {
    let db = open_test_db();
    for round in 0..25 {
        db.set(b"race", b"base").unwrap();
        let mut tx1 = Txn::begin(&db).unwrap();
        let mut tx2 = Txn::begin(&db).unwrap();
        tx1.set(b"race", b"one").unwrap();
        tx2.set(b"race", b"two").unwrap();
        let start = Arc::new(Barrier::new(3));
        let (r1, r2) = std::thread::scope(|scope| {
            let start1 = Arc::clone(&start);
            let h1 = scope.spawn(move || {
                start1.wait();
                tx1.commit()
            });
            let start2 = Arc::clone(&start);
            let h2 = scope.spawn(move || {
                start2.wait();
                tx2.commit()
            });
            start.wait();
            (
                h1.join().expect("tx1 thread panicked"),
                h2.join().expect("tx2 thread panicked"),
            )
        });
        let mut ok_count = 0;
        for res in [&r1, &r2] {
            match res {
                Ok(()) => ok_count += 1,
                Err(Error::WriteConflict) => {}
                Err(err) => panic!("round {round}: unexpected commit err {err}"),
            }
        }
        assert_eq!(
            ok_count, 1,
            "round {round}: {ok_count} concurrent commits succeeded (r1={r1:?}, r2={r2:?})"
        );
        let expected: &[u8] = if r1.is_ok() { b"one" } else { b"two" };
        assert_eq!(db.get(b"race").unwrap().as_slice(), expected);
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
    }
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
    let handle = db.db.clone();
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
fn txn_rollback_to_discards_later_savepoints_and_their_mirror() {
    let db = open_test_db();
    let mut tx = Txn::begin(&db).unwrap();
    tx.savepoint(b"sp1").unwrap();
    tx.set(b"b", b"from-sp1").unwrap();
    tx.savepoint(b"sp2").unwrap();
    tx.set(b"c", b"from-sp2").unwrap();
    tx.rollback_to(b"sp1").unwrap();
    // sp2 was created after sp1 and must disappear together with its mirror.
    assert_eq!(tx.rollback_to(b"sp2"), Err(Error::NoSuchSavepoint));
    assert_eq!(tx.get(b"b"), Err(Error::Kv(kv::Error::NotFound)));
    assert_eq!(tx.get(b"c"), Err(Error::Kv(kv::Error::NotFound)));
    tx.commit().unwrap();
    expect_not_found(&db, b"b");
    expect_not_found(&db, b"c");
}

#[test]
fn txn_savepoint_rollback_keeps_claims_registered_before_it() {
    let db = open_test_db();
    let mut t1 = Txn::begin(&db).unwrap();
    t1.set(b"a", b"1").unwrap(); // ops.len() == 1
    t1.register_unique(b"before").unwrap();
    t1.savepoint(b"sp").unwrap(); // old bug: batch_len == claim cursor
    t1.register_unique(b"after").unwrap();
    t1.rollback_to(b"sp").unwrap();

    let mut t2 = Txn::begin(&db).unwrap();
    assert_eq!(t2.register_unique(b"before"), Err(Error::LockConflict));
    assert!(t2.register_unique(b"after").is_ok());
    t2.rollback();
    t1.rollback();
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
