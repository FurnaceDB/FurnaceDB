// backend.go 对应 Zig: src/kv/backend.zig
package kv

// MemtableBackend 选择 MemTable 的有序索引后端。
type MemtableBackend int

// Memtable backends.
const (
	MemtableBackendSkiplist MemtableBackend = iota
	MemtableBackendRbtree
)
