// Package replication implements FurnaceDB's replication protocols and
// placement control plane.
//
// The package contains:
//   - repl_core.go: the shared totally-ordered op journal, persisted applied
//     index, generation (epoch) fencing and the protocol selector.
//   - chain.go: Chain Replication (head writes, tail reads, tail-acked
//     receipts, fail-stop failover with explicit epoch fencing).
//   - primary_backup.go: synchronous primary-backup replication with all or
//     majority ack policies.
//   - replication.go: the user-facing primary-backup facade over the raft
//     cluster: live roles, tiered reads, lag accounting, bounded waits and
//     failover.
//   - ring.go: the riak_core-style consistent-hash ring control plane:
//     partition placement, stable membership claims, preference lists,
//     quorum arithmetic/policies, handoff collection/apply/verify/delete,
//     paged migration and anti-entropy digests.
//   - hints.go: durable hinted-handoff stash, generation-scoped handback and
//     operator discard.
//
// Fail-stop failure model: non-Raft protocols assume a stable membership
// view and explicit liveness marks; generation fencing rejects writes from
// superseded primaries instead of merging divergent forks. Partitions belong
// to Raft.
//
// 对应 Zig: src/replication/repl_core.zig, chain.zig, primary_backup.zig,
// replication.zig, ring.zig, hints.zig
package replication
