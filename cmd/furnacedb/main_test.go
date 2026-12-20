package main

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func runQuiet(args ...string) error {
	var buf bytes.Buffer
	return run(args, &buf)
}

func TestCLIPutGetDeleteRoundtrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cli-db")
	if err := runQuiet("furnacedb", "put", dir, "hello", "world"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "put", dir, "foo", "bar"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "delete", dir, "foo"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "get", dir, "foo"); !errors.Is(err, errKeyNotFound) {
		t.Fatalf("get deleted err=%v", err)
	}
	db, err := kv.Open(dir, kv.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v, err := db.Get([]byte("hello"))
	if err != nil || string(v) != "world" {
		t.Fatalf("hello=%q err=%v", v, err)
	}
	for _, cmd := range [][]string{
		{"furnacedb", "scan", dir},
		{"furnacedb", "check", dir},
		{"furnacedb", "verify", dir},
		{"furnacedb", "dump", dir},
	} {
		if err := runQuiet(cmd...); err != nil {
			t.Fatalf("%v: %v", cmd, err)
		}
	}
}

func TestCLISQLVerb(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cli-sql")
	if err := runQuiet("furnacedb", "sql", dir, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "sql", dir, "INSERT INTO t VALUES (1, 'a'), (2, 'b');"); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run([]string{"furnacedb", "sql", dir, "SELECT v FROM t WHERE id = 2;"}, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "v\nb\n" {
		t.Fatalf("sql output=%q", buf.String())
	}
	if err := runQuiet("furnacedb", "sql", dir); !errors.Is(err, errUsage) {
		t.Fatalf("sql no stmt err=%v", err)
	}
	// Multi-statement scripts (including explicit transactions) take the
	// ExecScript path, matching the README quickstart.
	if err := runQuiet("furnacedb", "sql", dir,
		"BEGIN; UPDATE t SET v = 'z' WHERE id = 1; INSERT INTO t VALUES (3, 'c'); COMMIT;"); err != nil {
		t.Fatalf("script commit: %v", err)
	}
	if err := runQuiet("furnacedb", "sql", dir,
		"BEGIN; DELETE FROM t; ROLLBACK;"); err != nil {
		t.Fatalf("script rollback: %v", err)
	}
	buf.Reset()
	if err := run([]string{"furnacedb", "sql", dir, "SELECT id, v FROM t ORDER BY id;"}, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "id|v\n1|z\n2|b\n3|c\n" {
		t.Fatalf("sql after script=%q", buf.String())
	}
	if err := runQuiet("furnacedb", "sql", dir, "SELECT * FROM missing;"); err == nil {
		t.Fatal("missing table query succeeded")
	}
}

func TestCLIUsageErrors(t *testing.T) {
	if err := runQuiet("furnacedb"); !errors.Is(err, errUsage) {
		t.Fatalf("no args err=%v", err)
	}
	if err := runQuiet("furnacedb", "bogus", "d"); !errors.Is(err, errUsage) {
		t.Fatalf("bogus err=%v", err)
	}
	if err := runQuiet("furnacedb", "put", "d"); !errors.Is(err, errUsage) {
		t.Fatalf("put missing args err=%v", err)
	}
	if err := runQuiet("furnacedb", "ingest", t.TempDir()); !errors.Is(err, errUsage) {
		t.Fatalf("ingest missing files err=%v", err)
	}
}

func TestCLICompactCheckpointIngestFlow(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "db")
	dst := filepath.Join(base, "ckpt")
	if err := runQuiet("furnacedb", "put", dir, "a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "put", dir, "b", "2"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "compact", dir); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "compact", dir, "a", "z"); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "checkpoint", dir, dst); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "get", dst, "a"); err != nil {
		t.Fatal(err)
	}
	// Build an external SST with a valid internal key (seq=1, kind=Set).
	tb := kv.NewTableBuilder(256)
	ik := make([]byte, len("ext")+8)
	copy(ik, "ext")
	ik[len("ext")] = 1 // trailer = (seq=1 << 8) | kind.Set(1) = 0x101 LE
	ik[len("ext")+1] = 1
	if err := tb.Add(ik, []byte("ernal")); err != nil {
		t.Fatal(err)
	}
	img, err := tb.Finish()
	if err != nil {
		t.Fatal(err)
	}
	ext := filepath.Join(base, "external.sst")
	if err := writeFile(ext, img); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "ingest", dir, ext); err != nil {
		t.Fatal(err)
	}
	if err := runQuiet("furnacedb", "get", dir, "ext"); err != nil {
		t.Fatal(err)
	}
}

func TestCLIVecbenchVerb(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "vecbench")
	if err := runQuiet("furnacedb", "vecbench", dir, "120"); err != nil {
		t.Fatal(err)
	}
	db, err := kv.Open(dir, kv.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	it, err := db.NewIter(kv.IterOptions{Prefix: []byte("docs")})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	_ = it
}
