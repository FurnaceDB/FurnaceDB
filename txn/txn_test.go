package txn

import (
	"errors"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func openTestDB(t *testing.T) *kv.DB {
	t.Helper()
	opts := kv.TestOptions()
	db, err := kv.Open(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustGet(t *testing.T, db *kv.DB, key, want string) {
	t.Helper()
	v, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if string(v) != want {
		t.Fatalf("get %s=%q want %q", key, v, want)
	}
}

func TestTxnReadYourWritesInvisibleUntilCommit(t *testing.T) {
	db := openTestDB(t)
	if err := db.Set([]byte("k"), []byte("v0")); err != nil {
		t.Fatal(err)
	}
	tx, err := Begin(db)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Deinit()
	v, err := tx.Get([]byte("k"))
	if err != nil || string(v) != "v0" {
		t.Fatalf("snap get: %q %v", v, err)
	}
	if err := tx.Set([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Set([]byte("new"), []byte("n")); err != nil {
		t.Fatal(err)
	}
	v, err = tx.Get([]byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("own write: %q %v", v, err)
	}
	mustGet(t, db, "k", "v0")
	if _, err := db.Get([]byte("new")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("outside new err=%v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "k", "v1")
	if err := tx.Set([]byte("k"), []byte("v2")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("closed set err=%v", err)
	}
	if _, err := tx.Get([]byte("k")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("closed get err=%v", err)
	}
}

func TestTxnRollbackAndRepeatableRead(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("k"), []byte("v0"))
	tx, _ := Begin(db)
	defer tx.Deinit()
	_ = tx.Set([]byte("k"), []byte("v1"))
	_ = tx.Delete([]byte("gone"))
	_ = db.Set([]byte("k"), []byte("v2"))
	_ = db.Set([]byte("other"), []byte("o"))
	v, err := tx.Get([]byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("own write wins: %q %v", v, err)
	}
	tx.Rollback()
	mustGet(t, db, "k", "v2")
	if err := tx.Commit(); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("commit after rollback err=%v", err)
	}
}

func TestTxnScanOverlay(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Set([]byte("c"), []byte("3"))
	tx, _ := Begin(db)
	defer tx.Deinit()
	_ = tx.Set([]byte("b"), []byte("20"))
	_ = tx.Delete([]byte("c"))
	_ = tx.Set([]byte("d"), []byte("4"))
	rows, err := tx.ScanPrefix(nil)
	if err != nil {
		t.Fatal(err)
	}
	want := [][2]string{{"a", "1"}, {"b", "20"}, {"d", "4"}}
	if len(rows) != len(want) {
		t.Fatalf("rows=%v", rows)
	}
	for i, w := range want {
		if string(rows[i].Key) != w[0] || string(rows[i].Value) != w[1] {
			t.Fatalf("row %d=%q/%q want %v", i, rows[i].Key, rows[i].Value, w)
		}
	}
	// prefix filter
	rows2, err := tx.ScanPrefix([]byte("b"))
	if err != nil || len(rows2) != 1 || string(rows2[0].Key) != "b" {
		t.Fatalf("prefix rows=%v err=%v", rows2, err)
	}
	tx.Rollback()
}

func TestTxnMergeFoldsOverSnapshotBase(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("k"), []byte("base"))
	tx, _ := Begin(db)
	defer tx.Deinit()
	_ = tx.Merge([]byte("k"), []byte("m1"))
	_ = tx.Merge([]byte("k"), []byte("m2"))
	v, err := tx.Get([]byte("k"))
	if err != nil || string(v) != "base,m1,m2" {
		t.Fatalf("merge in txn: %q %v", v, err)
	}
	mustGet(t, db, "k", "base")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "k", "base,m1,m2")
}

func TestTxnWriteWriteConflict(t *testing.T) {
	db := openTestDB(t)
	t1, _ := Begin(db)
	defer t1.Deinit()
	t2, _ := Begin(db)
	defer t2.Deinit()
	_ = t1.Set([]byte("k"), []byte("from-t1"))
	_ = t2.Set([]byte("k"), []byte("from-t2"))
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("t2 commit err=%v", err)
	}
	if err := t2.Set([]byte("k"), []byte("late")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("loser not closed: %v", err)
	}
	mustGet(t, db, "k", "from-t1")
	if db.GetMetrics().WriteConflicts != 1 {
		t.Fatalf("write conflicts=%d", db.GetMetrics().WriteConflicts)
	}
}

func TestTxnDisjointAndReadOnlyCommit(t *testing.T) {
	db := openTestDB(t)
	t1, _ := Begin(db)
	defer t1.Deinit()
	t2, _ := Begin(db)
	defer t2.Deinit()
	ro, _ := Begin(db)
	defer ro.Deinit()
	_ = t1.Set([]byte("a"), []byte("1"))
	_ = t2.Set([]byte("b"), []byte("2"))
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := ro.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.GetMetrics().WriteConflicts != 0 {
		t.Fatalf("conflicts=%d", db.GetMetrics().WriteConflicts)
	}
	mustGet(t, db, "a", "1")
	mustGet(t, db, "b", "2")
}

func TestTxnConcurrentRangeConflicts(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("k"), []byte("v0"))
	tx, _ := Begin(db)
	defer tx.Deinit()
	_ = tx.Set([]byte("k"), []byte("v1"))
	rb := db.NewBatch()
	rb.DeleteRange([]byte("m"), []byte("z"))
	if err := db.Apply(rb); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("range conflict err=%v", err)
	}
	mustGet(t, db, "k", "v0")
}

func TestTxnSchemaConflict(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("cat/T"), []byte("schema-v1"))
	tx, _ := Begin(db)
	defer tx.Deinit()
	c, err := db.Get([]byte("cat/T"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.NoteSchema([]byte("T"), []byte("cat/T"), c); err != nil {
		t.Fatal(err)
	}
	_ = tx.Set([]byte("row/1"), []byte("v"))
	_ = tx.NoteRowWrite([]byte("T"))
	_ = db.Set([]byte("cat/T"), []byte("schema-v2"))
	if err := tx.Commit(); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("schema conflict err=%v", err)
	}
	if _, err := db.Get([]byte("row/1")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("row/1 should not commit: %v", err)
	}
	// concurrent create both absent at snapshot
	t1, _ := Begin(db)
	defer t1.Deinit()
	t2, _ := Begin(db)
	defer t2.Deinit()
	_ = t1.Set([]byte("cat/U"), []byte("s1"))
	_ = t1.NoteSchema([]byte("U"), []byte("cat/U"), nil)
	_ = t2.Set([]byte("cat/U"), []byte("s1"))
	_ = t2.NoteSchema([]byte("U"), []byte("cat/U"), nil)
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("concurrent create err=%v", err)
	}
}

func TestTxnRowLocks(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("k"), []byte("v0"))
	t1, _ := Begin(db)
	defer t1.Deinit()
	t2, _ := Begin(db)
	defer t2.Deinit()
	if err := t1.Lock([]byte("k")); err != nil {
		t.Fatal(err)
	}
	for _, op := range []func() error{
		func() error { return t2.Set([]byte("k"), []byte("vX")) },
		func() error { return t2.Delete([]byte("k")) },
		func() error { return t2.Merge([]byte("k"), []byte("m")) },
		func() error { return t2.Lock([]byte("k")) },
	} {
		if err := op(); !errors.Is(err, kv.ErrLockConflict) {
			t.Fatalf("expected lock conflict, got %v", err)
		}
	}
	if err := t1.Set([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := t2.Set([]byte("other"), []byte("o")); err != nil {
		t.Fatal(err)
	}
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); err != nil {
		t.Fatal(err)
	}
	t3, _ := Begin(db)
	defer t3.Deinit()
	if err := t3.Lock([]byte("k")); err != nil {
		t.Fatal(err)
	}
	_ = t3.Set([]byte("k"), []byte("v2"))
	if err := t3.Commit(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "k", "v2")
	// rollback releases lock
	t4, _ := Begin(db)
	defer t4.Deinit()
	_ = t4.Lock([]byte("ln"))
	t4.Rollback()
	t5, _ := Begin(db)
	defer t5.Deinit()
	if err := t5.Lock([]byte("ln")); err != nil {
		t.Fatal(err)
	}
	_ = t5.Set([]byte("ln"), []byte("v"))
	if err := t5.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestTxnSavepoints(t *testing.T) {
	db := openTestDB(t)
	tx, _ := Begin(db)
	defer tx.Deinit()
	_ = tx.Set([]byte("a"), []byte("1"))
	if err := tx.Savepoint([]byte("sp1")); err != nil {
		t.Fatal(err)
	}
	_ = tx.Set([]byte("b"), []byte("2"))
	_ = tx.Delete([]byte("a"))
	if err := tx.RollbackTo([]byte("sp1")); err != nil {
		t.Fatal(err)
	}
	if v, err := tx.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("a after rollback: %q %v", v, err)
	}
	if _, err := tx.Get([]byte("b")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("b should vanish: %v", err)
	}
	_ = tx.Set([]byte("c"), []byte("3"))
	if err := tx.RollbackTo([]byte("sp1")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get([]byte("c")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("c should vanish: %v", err)
	}
	if err := tx.Savepoint([]byte("sp1")); !errors.Is(err, ErrDuplicateSavepoint) {
		t.Fatalf("dup savepoint err=%v", err)
	}
	if err := tx.RollbackTo([]byte("nope")); !errors.Is(err, ErrNoSuchSavepoint) {
		t.Fatalf("missing sp err=%v", err)
	}
	if err := tx.ReleaseSavepoint([]byte("sp1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.RollbackTo([]byte("sp1")); !errors.Is(err, ErrNoSuchSavepoint) {
		t.Fatalf("released sp err=%v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "a", "1")
	if _, err := db.Get([]byte("b")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("b committed unexpectedly")
	}
	if _, err := db.Get([]byte("c")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("c committed unexpectedly")
	}
}

func TestTxnSnapshotPinsReleased(t *testing.T) {
	db := openTestDB(t)
	_ = db.Set([]byte("k"), []byte("v0"))
	if db.GetMetrics().PinnedSnapshots != 0 {
		t.Fatal("pin leak at start")
	}
	t1, _ := Begin(db)
	if db.GetMetrics().PinnedSnapshots != 1 {
		t.Fatal("begin pin")
	}
	_ = t1.Set([]byte("k"), []byte("v1"))
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.GetMetrics().PinnedSnapshots != 0 {
		t.Fatal("commit pin leak")
	}
	t1.Deinit()
	t2, _ := Begin(db)
	_ = t2.Set([]byte("k"), []byte("v2"))
	t2.Rollback()
	if db.GetMetrics().PinnedSnapshots != 0 {
		t.Fatal("rollback pin leak")
	}
	t2.Deinit()
	t3, _ := Begin(db)
	t4, _ := Begin(db)
	_ = t3.Set([]byte("k"), []byte("w3"))
	_ = t4.Set([]byte("k"), []byte("w4"))
	_ = t3.Commit()
	if err := t4.Commit(); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("conflict err=%v", err)
	}
	if db.GetMetrics().PinnedSnapshots != 0 {
		t.Fatal("conflict pin leak")
	}
	t3.Deinit()
	t4.Deinit()
	{
		t5, _ := Begin(db)
		_ = t5.Set([]byte("k"), []byte("dropped"))
		if db.GetMetrics().PinnedSnapshots != 1 {
			t.Fatal("forgotten txn pin")
		}
		t5.Deinit()
	}
	if db.GetMetrics().PinnedSnapshots != 0 {
		t.Fatal("deinit pin leak")
	}
}

func TestTxnEmptySnapshotSeesNothing(t *testing.T) {
	db := openTestDB(t)
	tx, err := Begin(db)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Deinit()
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get([]byte("k")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("empty snapshot saw later write: %v", err)
	}
	rows, err := tx.ScanPrefix(nil)
	if err != nil || len(rows) != 0 {
		t.Fatalf("empty snapshot scan=%v err=%v", rows, err)
	}
	// Read-only commit must not conflict.
	if err := tx.Commit(); err != nil {
		t.Fatalf("ro commit: %v", err)
	}
}

func TestConcurrentCommitsSameKeySerializeAtomically(t *testing.T) {
	db := openTestDB(t)
	for round := 0; round < 25; round++ {
		key := []byte("race")
		if err := db.Set(key, []byte("base")); err != nil {
			t.Fatal(err)
		}
		tx1, err := Begin(db)
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := Begin(db)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx1.Set(key, []byte("one")); err != nil {
			t.Fatal(err)
		}
		if err := tx2.Set(key, []byte("two")); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		res := make(chan error, 2)
		go func() { <-start; res <- tx1.Commit() }()
		go func() { <-start; res <- tx2.Commit() }()
		close(start)
		e1, e2 := <-res, <-res
		okCount := 0
		for _, e := range []error{e1, e2} {
			switch {
			case e == nil:
				okCount++
			case errors.Is(e, ErrWriteConflict):
			default:
				t.Fatalf("round %d: unexpected commit err %v", round, e)
			}
		}
		if okCount != 1 {
			t.Fatalf("round %d: %d concurrent commits succeeded, want exactly 1 (e1=%v e2=%v)", round, okCount, e1, e2)
		}
		tx1.Deinit()
		tx2.Deinit()
	}
}
