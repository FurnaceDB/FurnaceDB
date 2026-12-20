package kv

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDBDeleteSizedHidesAndSurvivesFlush(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("k"), []byte("v"))
	_ = db.DeleteSized([]byte("k"), 1)
	if _, ok := getStr(t, db, "k"); ok {
		t.Fatal("deleteSized did not hide k")
	}
	_ = db.Flush()
	if _, ok := getStr(t, db, "k"); ok {
		t.Fatal("deleteSized lost after flush")
	}
	_ = db.Compact(nil, nil)
	if _, ok := getStr(t, db, "k"); ok {
		t.Fatal("deleteSized lost after compact")
	}
	_ = db.Set([]byte("m"), []byte("base"))
	_ = db.DeleteSized([]byte("m"), 4)
	_ = db.Merge([]byte("m"), []byte("late"))
	if _, ok := getStr(t, db, "m"); ok {
		t.Fatal("merge above sized tombstone resurrected key")
	}
}

func TestDBRangeCompactTouchesOnlyOverlap(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Flush()
	_ = db.Set([]byte("m"), []byte("3"))
	_ = db.Set([]byte("n"), []byte("4"))
	_ = db.Flush()
	if db.Levels()[0] != 2 {
		t.Fatalf("levels=%v", db.Levels())
	}
	if err := db.Compact([]byte("a"), []byte("c")); err != nil {
		t.Fatal(err)
	}
	if db.Levels()[0] != 1 {
		t.Fatalf("after range compact levels=%v", db.Levels())
	}
	for k, want := range map[string]string{"a": "1", "b": "2", "m": "3", "n": "4"} {
		if v, ok := getStr(t, db, k); !ok || v != want {
			t.Fatalf("%s=%q", k, v)
		}
	}
	if err := db.CompactLevelRange(0, []byte("z"), []byte("zz")); err != nil {
		t.Fatal(err)
	}
	if db.Levels()[0] != 1 {
		t.Fatalf("no-op range compact touched files: %v", db.Levels())
	}
}

func TestDBPropertyFilteredIterator(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("app/1"), []byte("a"))
	_ = db.Flush()
	pf := &PrefixFilter{Prefix: []byte("zzz-no-match/")}
	flt := pf.Filter()
	it, err := db.NewIterWithPropertyFilter(IterOptions{}, flt)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	if it.First() {
		t.Fatal("expected empty filtered iterator")
	}
	pf2 := &PrefixFilter{Prefix: []byte("app/")}
	it2, err := db.NewIterWithPropertyFilter(IterOptions{}, pf2.Filter())
	if err != nil {
		t.Fatal(err)
	}
	defer it2.Deinit()
	if !it2.First() || string(it2.Key()) != "app/1" {
		t.Fatal("expected app/1")
	}
}

func TestDBFormatRatchetForwardOnly(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	opts.FormatMajorVersion = FormatMostCompatible
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RatchetFormatMajorVersion(FormatFlushableIngest); err != nil {
		t.Fatal(err)
	}
	if db.FormatMajorVersion() != FormatFlushableIngest {
		t.Fatalf("fmt=%v", db.FormatMajorVersion())
	}
	// downgrade must fail loudly
	if err := db.RatchetFormatMajorVersion(FormatMostCompatible); err == nil {
		t.Fatal("downgrade should fail")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.FormatMajorVersion() < FormatFlushableIngest {
		t.Fatalf("format downgraded on reopen: %v", db2.FormatMajorVersion())
	}
}

func TestDBLogDataWALOnly(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("k"), []byte("v"))
	if err := db.LogData([]byte("only-in-wal")); err != nil {
		t.Fatal(err)
	}
	// log_data isn't a visible key; just must not break reads.
	if v, ok := getStr(t, db, "k"); !ok || v != "v" {
		t.Fatal("logData broke reads")
	}
	if db.GetMetrics().LogDataBytes == 0 {
		t.Fatal("log_data_bytes metric not updated")
	}
}

func TestDBNoSyncWriteOption(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	if err := db.SetWithOptions([]byte("k"), []byte("v"), WriteOptions{Sync: false}); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "k"); !ok || v != "v" {
		t.Fatal("nosync read failed")
	}
	if err := db.SyncAll(); err != nil {
		t.Fatal(err)
	}
	_ = dir
}

func TestDBCustomMergerSemicolon(t *testing.T) {
	opts := TestOptions()
	opts.MergerName = "test.SemicolonAppend"
	db, dir := openDB(t, opts)
	_ = db.Set([]byte("k"), []byte("base"))
	_ = db.Merge([]byte("k"), []byte("m1"))
	_ = db.Merge([]byte("k"), []byte("m2"))
	if v, ok := getStr(t, db, "k"); !ok || v != "base;m1;m2" {
		t.Fatalf("k=%q", v)
	}
	_ = db.Flush()
	_ = db.Compact(nil, nil)
	if v, ok := getStr(t, db, "k"); !ok || v != "base;m1;m2" {
		t.Fatalf("after compact k=%q", v)
	}
	it, _ := db.NewIter(IterOptions{})
	defer it.Deinit()
	it.SeekGE([]byte("k"))
	if !it.Valid() || string(it.Value()) != "base;m1;m2" {
		t.Fatalf("iter value=%q", it.Value())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if v, ok := getStr(t, db2, "k"); !ok || v != "base;m1;m2" {
		t.Fatalf("reopen custom merger k=%q", v)
	}
}

func TestDBReadOnlyLeavesDirectoryUntouched(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "missing")
	opts := TestOptions()
	opts.ReadOnly = true
	if _, err := Open(dir, opts); err == nil {
		t.Fatal("read-only open of missing db should fail")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("read-only open created directory")
	}
}

func TestDBBlockCacheRepeatReads(t *testing.T) {
	opts := TestOptions()
	opts.FileCacheCapacity = 1
	db, _ := openDB(t, opts)
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Flush()
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Flush()
	for i := 0; i < 4; i++ {
		if v, ok := getStr(t, db, "a"); !ok || v != "1" {
			t.Fatal("a")
		}
		if v, ok := getStr(t, db, "b"); !ok || v != "2" {
			t.Fatal("b")
		}
	}
	m := db.GetMetrics()
	if m.BlockCacheHits < 1 || m.BlockCacheMisses < 1 {
		t.Fatalf("cache metrics hits=%d misses=%d", m.BlockCacheHits, m.BlockCacheMisses)
	}
}

func TestDBSSTTableStats(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Flush()
	// 与 Zig 一致：tableStats 只统计已驻留 file cache 的表（读一次触发装载）。
	if v, ok := getStr(t, db, "a"); !ok || v != "1" {
		t.Fatal("read before tableStats")
	}
	st := db.TableStats()
	if st.NumFiles == 0 || st.NumEntries == 0 || st.TotalBytes == 0 {
		t.Fatalf("table stats=%+v", st)
	}
}

func TestDBDeleteRangeReopenAfterFlush(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Set([]byte("c"), []byte("3"))
	if err := db.DeleteRange([]byte("a"), []byte("c")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, ok := getStr(t, db2, "a"); ok {
		t.Fatal("a survived rangedel reopen")
	}
	if _, ok := getStr(t, db2, "b"); ok {
		t.Fatal("b survived rangedel reopen")
	}
	if v, ok := getStr(t, db2, "c"); !ok || v != "3" {
		t.Fatal("c lost")
	}
}

func TestDBIndexedBatchReadOwnWrites(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	ib := db.NewIndexedBatch()
	ib.Set([]byte("a"), []byte("1"))
	ib.Set([]byte("b"), []byte("2"))
	ib.Set([]byte("a"), []byte("3"))
	ib.Delete([]byte("b"))
	it, err := ib.Iter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	if !it.First() || string(it.Key()) != "a" || string(it.Value()) != "3" {
		t.Fatalf("batch iter: %q=%q", it.Key(), it.Value())
	}
	if it.Next(); it.Valid() {
		t.Fatalf("unexpected second key %q", it.Key())
	}
	if err := db.Apply(ib); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "a"); !ok || v != "3" {
		t.Fatal("batch apply a")
	}
	if _, ok := getStr(t, db, "b"); ok {
		t.Fatal("batch apply b delete")
	}
}

func TestDBClosePersistsAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Set([]byte("k"), []byte("v"))
	if err := db.CloseWithError(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("double close should be safe: %v", err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if v, ok := getStr(t, db2, "k"); !ok || v != "v" {
		t.Fatal("close did not persist")
	}
}

func TestDBGCBlobsConverges(t *testing.T) {
	opts := TestOptions()
	opts.BlobThresholdBytes = 16
	db, dir := openDB(t, opts)
	_ = db.Set([]byte("big"), bytes.Repeat([]byte("x"), 64))
	_ = db.Flush()
	for i := 0; i < 2; i++ {
		if _, err := db.GCBlobs(); err != nil {
			t.Fatal(err)
		}
	}
	if v, ok := getStr(t, db, "big"); !ok || len(v) != 64 {
		t.Fatalf("live blob after gc len=%d ok=%v", len(v), ok)
	}
	_ = dir
}

var _ = errors.Is
