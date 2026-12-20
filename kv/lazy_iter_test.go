package kv

import (
	"sort"
	"testing"
)

func mkEntries(items ...OwnedEntry) []OwnedEntry {
	sort.SliceStable(items, func(i, j int) bool {
		return CompareEncoded(items[i].EncKey, items[j].EncKey) < 0
	})
	return items
}

func collectIter(t *testing.T, l *LazyIterator, backward bool) []string {
	t.Helper()
	var out []string
	if backward {
		l.SeekToLast()
		for l.Valid() {
			out = append(out, string(l.Key())+"="+string(l.Value()))
			l.Prev()
		}
	} else {
		l.SeekToFirst()
		for l.Valid() {
			out = append(out, string(l.Key())+"="+string(l.Value()))
			l.Next()
		}
	}
	if l.Err() != nil {
		t.Fatalf("iterator err: %v", l.Err())
	}
	return out
}

func newTestLazy(opts LazyIterOptions) *LazyIterator {
	l := NewLazyIterator(opts, nil)
	l.AddOwnedEntries(mkEntries(
		OwnedEntry{EncKey: encKey("a", 5, KindSet), Value: []byte("a5")},
		OwnedEntry{EncKey: encKey("b", 3, KindMerge), Value: []byte("m3")},
		OwnedEntry{EncKey: encKey("c", 1, KindSet), Value: []byte("c1")},
		OwnedEntry{EncKey: encKey("d", 9, KindSet), Value: []byte("d9")},
	))
	l.AddOwnedEntries(mkEntries(
		OwnedEntry{EncKey: encKey("a", 3, KindSet), Value: []byte("a3")},
		OwnedEntry{EncKey: encKey("b", 2, KindSet), Value: []byte("b2")},
		OwnedEntry{EncKey: encKey("c", 4, KindDel), Value: []byte{}},
		OwnedEntry{EncKey: encKey("e", 1, KindSet), Value: []byte("e1")},
	))
	return l
}

func TestLazyIteratorForwardBackwardAndSeek(t *testing.T) {
	l := newTestLazy(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger})
	defer l.Close()
	want := []string{"a=a5", "b=b2,m3", "d=d9", "e=e1"}
	fwd := collectIter(t, l, false)
	if len(fwd) != len(want) {
		t.Fatalf("fwd=%v want %v", fwd, want)
	}
	for i := range want {
		if fwd[i] != want[i] {
			t.Fatalf("fwd[%d]=%q want %q", i, fwd[i], want[i])
		}
	}
	bwd := collectIter(t, l, true)
	if len(bwd) != len(want) {
		t.Fatalf("bwd=%v", bwd)
	}
	for i := range want {
		if bwd[len(want)-1-i] != want[i] {
			t.Fatalf("bwd[%d]=%q want %q", len(want)-1-i, bwd[len(want)-1-i], want[i])
		}
	}
	// seekGE / next / prev alternation
	l.SeekGE([]byte("b"))
	if !l.Valid() || string(l.Key()) != "b" || string(l.Value()) != "b2,m3" {
		t.Fatalf("seekGE b: valid=%v key=%q val=%q", l.Valid(), l.Key(), l.Value())
	}
	l.Next()
	if !l.Valid() || string(l.Key()) != "d" {
		t.Fatalf("next after b: %q", l.Key())
	}
	l.Prev()
	if !l.Valid() || string(l.Key()) != "b" {
		t.Fatalf("prev from d: %q", l.Key())
	}
	l.Prev()
	if !l.Valid() || string(l.Key()) != "a" {
		t.Fatalf("prev from b: %q", l.Key())
	}
	l.Prev()
	if l.Valid() {
		t.Fatalf("prev before first should be invalid, got %q", l.Key())
	}
	l.SeekLT([]byte("d"))
	if !l.Valid() || string(l.Key()) != "b" {
		t.Fatalf("seekLT d: %q", l.Key())
	}
	l.SeekGE([]byte("zzz"))
	if l.Valid() {
		t.Fatalf("seekGE zzz should be invalid")
	}
	l.SeekLT([]byte("a"))
	if l.Valid() {
		t.Fatalf("seekLT a should be invalid")
	}
	// clone preserves position and supports both directions
	l.SeekGE([]byte("b"))
	c, err := l.Clone()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.Valid() || string(c.Key()) != "b" {
		t.Fatalf("clone pos: %q", c.Key())
	}
	l.Next()
	c.Next()
	if string(l.Key()) != "d" || string(c.Key()) != "d" {
		t.Fatalf("clone next mismatch %q %q", l.Key(), c.Key())
	}
}

func TestLazyIteratorBoundsPrefixFilterSetBounds(t *testing.T) {
	l := newTestLazy(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger, Lower: []byte("b"), Upper: []byte("e")})
	defer l.Close()
	got := collectIter(t, l, false)
	if len(got) != 2 || got[0] != "b=b2,m3" || got[1] != "d=d9" {
		t.Fatalf("bounds got %v", got)
	}
	// tightening only; widening ignored
	l.SetBounds([]byte("c"), []byte("e"))
	got = collectIter(t, l, false)
	if len(got) != 1 || got[0] != "d=d9" {
		t.Fatalf("tightened got %v", got)
	}
	l.SetBounds([]byte("a"), []byte("z"))
	got = collectIter(t, l, false)
	if len(got) != 1 || got[0] != "d=d9" {
		t.Fatalf("widen should not restore got %v", got)
	}
	// prefix
	lp := newTestLazy(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger, Prefix: []byte("a")})
	defer lp.Close()
	if g := collectIter(t, lp, false); len(g) != 1 || g[0] != "a=a5" {
		t.Fatalf("prefix got %v", g)
	}
	// table filter + backward
	lf := newTestLazy(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger, TableFilter: func(k []byte) bool { return string(k) != "b" }})
	defer lf.Close()
	want := []string{"a=a5", "d=d9", "e=e1"}
	f := collectIter(t, lf, false)
	b := collectIter(t, lf, true)
	if len(f) != 3 || len(b) != 3 {
		t.Fatalf("filter f=%v b=%v", f, b)
	}
	for i := range want {
		if f[i] != want[i] || b[2-i] != want[i] {
			t.Fatalf("filter mismatch f=%v b=%v", f, b)
		}
	}
}

func TestLazyIteratorSnapshotAndEmptyValue(t *testing.T) {
	ls := newTestLazy(LazyIterOptions{Snapshot: 2, Merger: DefaultMerger})
	defer ls.Close()
	got := collectIter(t, ls, false)
	if len(got) != 3 || got[0] != "b=b2" || got[1] != "c=c1" || got[2] != "e=e1" {
		t.Fatalf("snap2 got %v", got)
	}
	// empty SET value must be visible as empty, not dropped
	le := NewLazyIterator(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger}, nil)
	defer le.Close()
	le.AddOwnedEntries([]OwnedEntry{{EncKey: encKey("e", 1, KindSet), Value: []byte{}}})
	got = collectIter(t, le, false)
	if len(got) != 1 || got[0] != "e=" {
		t.Fatalf("empty value got %v", got)
	}
	le.SeekToFirst()
	if !le.Valid() || le.Value() == nil || len(le.Value()) != 0 {
		t.Fatalf("empty value invalid: valid=%v nil=%v", le.Valid(), le.Value() == nil)
	}
}

func TestLazyIteratorWithTableSource(t *testing.T) {
	// Build table entries: a@5, b@4, c@3, d@2 (one table), plus owned source e@1 and b@6 merge etc.
	b := NewTableBuilder(64)
	entries := []struct {
		u string
		s SequenceNum
		k Kind
		v string
	}{
		{"a", 5, KindSet, "a5"}, {"b", 4, KindSet, "b4"}, {"c", 3, KindSet, "c3"}, {"d", 2, KindSet, "d2"},
	}
	for _, e := range entries {
		if err := b.Add(encKey(e.u, e.s, e.k), []byte(e.v)); err != nil {
			t.Fatal(err)
		}
	}
	data, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	tr, err := OpenTableReader(data)
	if err != nil {
		t.Fatal(err)
	}
	l := NewLazyIterator(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger}, nil)
	defer l.Close()
	l.AddTableReader(tr)
	l.AddOwnedEntries(mkEntries(
		OwnedEntry{EncKey: encKey("e", 1, KindSet), Value: []byte("e1")},
		OwnedEntry{EncKey: encKey("b", 6, KindSet), Value: []byte("b6")},
	))
	// b should resolve newest b6 (owned) and table versions below are shadowed.
	got := collectIter(t, l, false)
	want := []string{"a=a5", "b=b6", "c=c3", "d=d2", "e=e1"}
	if len(got) != len(want) {
		t.Fatalf("got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got=%v want=%v", got, want)
		}
	}
	// snapshot 3: b4 visible, c3 visible; d2 (>? seq2<=3 yes), e1; a5 hidden.
	l2 := NewLazyIterator(LazyIterOptions{Snapshot: 4, Merger: DefaultMerger}, nil)
	l2.AddTableReader(tr)
	l2.AddOwnedEntries(mkEntries(OwnedEntry{EncKey: encKey("e", 1, KindSet), Value: []byte("e1")}))
	got = collectIter(t, l2, false)
	want = []string{"b=b4", "c=c3", "d=d2", "e=e1"}
	if len(got) != len(want) {
		t.Fatalf("snap4 got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("snap4 got=%v want=%v", got, want)
		}
	}
	bwd := collectIter(t, l2, true)
	for i := range want {
		if bwd[len(want)-1-i] != want[i] {
			t.Fatalf("snap4 bwd got=%v want=%v", bwd, want)
		}
	}
}
