// Package kv implements FurnaceDB's LSM-tree storage engine: internal keys,
// memtables, WAL, SSTables, manifest/versioned state, batches, iterators,
// blob separation, compaction, snapshots and the public DB surface.
//
// 对应 Zig: src/kv/*.zig（每个文件顶部注明具体对应关系）。
package kv
