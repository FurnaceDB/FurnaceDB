// Package txn implements FurnaceDB snapshot-isolated transactions with
// first-committer-wins conflict detection, row locks, savepoints and
// schema-conflict tracking.
//
// 对应 Zig: src/txn/txn.zig
package txn
