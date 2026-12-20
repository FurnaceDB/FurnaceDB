package kv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func findSingleSST(t *testing.T, dir string) (uint64, string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			var n uint64
			if _, err := fmt.Sscanf(e.Name(), "%d.sst", &n); err == nil {
				return n, filepath.Join(dir, e.Name())
			}
		}
	}
	t.Fatal("no sst found")
	return 0, ""
}

func corruptLastDataBlock(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	probe, err := OpenTableReader(append([]byte(nil), data...))
	if err != nil {
		t.Fatal(err)
	}
	if len(probe.Index) < 2 {
		t.Fatalf("need >=2 blocks, got %d", len(probe.Index))
	}
	off := int(probe.Index[len(probe.Index)-1].Handle.Offset)
	probe.Deinit()
	if off >= len(data) {
		t.Fatal("bad block offset")
	}
	data[off] ^= 0xff
	if err := os.WriteFile(path, data, 0o666); err != nil {
		t.Fatal(err)
	}
}

func TestStreamingCompactionFailureLeavesVersionAndDiskClean(t *testing.T) {
	opts := TestOptions()
	opts.BlockSize = 64
	opts.TargetFileSize = 150
	opts.L0CompactionThreshold = 100
	dir := t.TempDir()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v := make([]byte, 90)
	for i := range v {
		v[i] = 'v'
	}
	for i := 0; i < 24; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%03d", i)), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	beforeLevels := db.Levels()
	fileNum, sp := findSingleSST(t, dir)
	corruptLastDataBlock(t, sp)
	if err := db.Compact(nil, nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("expected corruption from compact, got %v", err)
	}
	if db.Levels() != beforeLevels {
		t.Fatalf("levels changed on failed compaction: %v -> %v", beforeLevels, db.Levels())
	}
	// no orphan staged SSTs beyond the manifest-referenced original
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			count++
			if e.Name() != fmt.Sprintf("%d.sst", fileNum) {
				t.Fatalf("orphan staged SST left: %s", e.Name())
			}
		}
	}
	if count != 1 {
		t.Fatalf("staged files leaked, sst count=%d", count)
	}
}

func TestLazyIterSurfacesDataBlockCorruptionViaErr(t *testing.T) {
	opts := TestOptions()
	opts.BlockSize = 64
	opts.L0CompactionThreshold = 100
	dir := t.TempDir()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v := make([]byte, 64)
	for i := range v {
		v[i] = 'z'
	}
	for i := 0; i < 20; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%03d", i)), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	_, sp := findSingleSST(t, dir)
	corruptLastDataBlock(t, sp)
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekToFirst()
	seen := 0
	for it.Valid() {
		seen++
		it.Next()
	}
	if seen == 0 {
		t.Fatal("expected earlier good blocks to emit rows before corrupt block")
	}
	if !errors.Is(it.Err(), ErrCorruption) {
		t.Fatalf("iter err=%v, want ErrCorruption", it.Err())
	}
}
