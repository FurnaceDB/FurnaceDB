package kv

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dst, 0o777); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		in, err := os.Open(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(filepath.Join(dst, e.Name()))
		if err != nil {
			in.Close()
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			in.Close()
			out.Close()
			t.Fatal(err)
		}
		in.Close()
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestZigDBFixtureOpensAndReads(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "zigdb")
	copyTree(t, filepath.Join("testdata", "zigdb"), dir)
	opts := TestOptions()
	opts.BlobThresholdBytes = 24
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open zig fixture: %v", err)
	}
	defer db.Close()
	// Sanity: fixture has SSTs + blob + rangedel manifest from Zig reference.
	cases := map[string]string{
		"alpha": "later",
		"beta":  "two,m1,m2",
		"gamma": "three",
		"zeta":  "six",
		"long":  "abcdefghijklmnopqrstuvwxyz-0123456789",
	}
	for k, want := range cases {
		v, err := db.Get([]byte(k))
		if err != nil || string(v) != want {
			t.Fatalf("zig fixture get %q = %q,%v want %q", k, v, err, want)
		}
	}
	for _, k := range []string{"delta", "epsilon"} {
		if _, err := db.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("zig fixture %q should be hidden by rangedel, err=%v", k, err)
		}
	}
	if _, err := db.CheckLevels(); err != nil {
		t.Fatalf("checkLevels on zig fixture: %v", err)
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	var keys []string
	it.SeekToFirst()
	for it.Valid() {
		keys = append(keys, string(it.Key()))
		it.Next()
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(keys) == 0 || keys[0] != "alpha" {
		t.Fatalf("scan keys=%v", keys)
	}
}
