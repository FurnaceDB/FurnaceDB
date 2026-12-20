package kv

import (
	"bytes"
	"errors"
	"testing"
)

func TestMemStoreRoundTripAndPaging(t *testing.T) {
	m := NewMemStore()
	var s KvStore = m
	if err := StorePut(s, []byte("b/2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	_ = StorePut(s, []byte("a/1"), []byte("v1"))
	_ = StorePut(s, []byte("b/1"), []byte("v0"))
	_ = StorePut(s, []byte("b/3"), []byte("v3"))
	_ = StorePut(s, []byte("other"), []byte("x"))
	if v, err := s.Get([]byte("b/2")); err != nil || string(v) != "v2" {
		t.Fatalf("get: %q %v", v, err)
	}
	if _, err := s.Get([]byte("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}
	p1, err := s.ScanPage([]byte("b/"), nil, 2)
	if err != nil || len(p1) != 2 || string(p1[0].Key) != "b/1" || string(p1[1].Key) != "b/2" {
		t.Fatalf("p1=%+v err=%v", p1, err)
	}
	p2, err := s.ScanPage([]byte("b/"), p1[1].Key, 2)
	if err != nil || len(p2) != 1 || string(p2[0].Key) != "b/3" {
		t.Fatalf("p2=%+v err=%v", p2, err)
	}
	p3, err := s.ScanPage([]byte("b/"), p2[0].Key, 2)
	if err != nil || len(p3) != 0 {
		t.Fatalf("p3=%+v err=%v", p3, err)
	}
	p4, err := s.ScanPage([]byte("b/"), []byte("a/1"), 10)
	if err != nil || len(p4) != 3 {
		t.Fatalf("p4=%+v err=%v", p4, err)
	}
	if _, err := s.ScanPage([]byte("b/"), nil, 0); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("badlimit err=%v", err)
	}
	all, err := s.Scan(nil)
	if err != nil || len(all) != 5 {
		t.Fatalf("all=%+v err=%v", all, err)
	}
	_ = s.Apply([]Write{{Key: []byte("b/2"), Value: nil}, {Key: []byte("b/4"), Value: []byte("v4")}})
	if _, err := s.Get([]byte("b/2")); !errors.Is(err, ErrNotFound) {
		t.Fatal("delete in apply failed")
	}
	if v, err := s.Get([]byte("b/4")); err != nil || !bytes.Equal(v, []byte("v4")) {
		t.Fatal("set in apply failed")
	}
}
