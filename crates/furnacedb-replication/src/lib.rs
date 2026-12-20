//! FurnaceDB replication protocols and placement control plane.
//!
//! Modules:
//! - [`repl_core`]: shared totally-ordered op journal, persisted applied
//!   index, generation (epoch) fencing and protocol selector.
//! - [`chain`]: Chain Replication (head writes, tail reads, tail-acked
//!   receipts, fail-stop failover with explicit epoch fencing).
//! - [`primary_backup`]: synchronous primary-backup replication with all or
//!   majority ack policies.
//! - [`replication`]: user-facing primary-backup facade over the raft cluster:
//!   live roles, tiered reads, lag accounting, bounded waits and failover.
//! - [`ring`]: riak_core-style consistent-hash ring control plane: partition
//!   placement, stable membership claims, preference lists, quorum
//!   arithmetic/policies, handoff collection/apply/verify/delete, paged
//!   migration and anti-entropy digests.
//! - [`hints`]: durable hinted-handoff stash, generation-scoped handback and
//!   operator discard.
//!
//! Fail-stop failure model: non-Raft protocols assume a stable membership
//! view and explicit liveness marks; generation fencing rejects writes from
//! superseded primaries instead of merging divergent forks. Partitions belong
//! to Raft.
//!
//! 对应 Zig: src/replication/repl_core.zig, chain.zig, primary_backup.zig,
//! replication.zig, ring.zig, hints.zig
//! 对应 Go: replication/*.go

pub mod chain;
pub mod error;
pub mod hints;
pub mod primary_backup;
pub mod repl_core;
pub mod replication;
pub mod ring;
mod support;

#[cfg(test)]
mod tests;

pub use chain::{open_chain_cluster, ChainCluster, ChainReceipt};
pub use error::{Error, Result};
pub use furnacedb_raft::Voter;
pub use hints::{
    discard_hints, handback_hints, hint_count, stash_hint, HandbackStats,
    DEFAULT_MAX_HINTS_PER_DEST, HINT_PREFIX,
};
pub use primary_backup::{open_pb_cluster, AckPolicy, BackupReceipt, PBCluster};
pub use repl_core::{
    apply_op, is_reserved_key, parse_protocol, read_applied, read_epoch, read_local, replay,
    try_parse_protocol, write_epoch, Journal, NodeId, Op, OpKind, Protocol, Seq, APPLIED_PREFIX,
};
pub use replication::{
    init_replication, Cluster, ClusterStatus, Index, Receipt, Replication, Role, WRITE_WAIT_ROUNDS,
};
pub use ring::{
    acks_met, apply_handoff_keys, build_ring, build_ring_from_voters, collect_handoff_keys,
    collect_handoff_keys_paged, collect_partition_keys, delete_handoff_keys, divergent_partitions,
    fold_ring, migrate_handoff_paged, new_coverage, new_quorum, new_quorum_policy, new_ring,
    partition_digest, partition_for_key, plan_handoff, ring_fingerprint, verify_handoff_keys,
    Coverage, HandoffBatch, HandoffStats, MigrateStats, Move, PageLimit, PagedBatch, Partition,
    Quorum, QuorumOverride, QuorumPolicy, Ring, StagedPlan, DEFAULT_PARTITIONS, DEFAULT_REPLICAS,
    MAX_PARTITIONS, MAX_REPLICAS,
};
