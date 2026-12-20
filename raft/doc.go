// Package raft implements FurnaceDB's deterministic Raft consensus core:
// scalar protocol types, the in-memory replicated log, message envelopes,
// crash-safe persistence on a kv.KvStore, a Furnace-backed KV state machine,
// and the tick-driven Node state machine (elections, replication, commit and
// apply, ReadIndex reads, snapshots, single-step membership changes, and
// client-request dedup/forwarding).
//
// The package is transport-agnostic: Nodes exchange Envelopes through
// Inbox/Outbox slices drained by a harness (cluster simulator or TCP
// transport). Node itself is single-threaded and tick-driven; timeouts are
// wall-clock milliseconds compared against the nowMs passed to every Tick.
//
// 对应 Zig: src/raft/*.zig
package raft
