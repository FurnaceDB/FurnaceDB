//! Riak-core-style consistent-hash ring control plane: partition placement,
//! stable membership claims, preference lists, quorum arithmetic/policies,
//! handoff collection/apply/verify/delete, paged migration and anti-entropy
//! digests.
//!
//! Placement is deterministic: initial owners come from Wyhash of the
//! little-endian partition index modulo the sorted voter set. Membership
//! changes keep existing owners where possible, hand orphaned partitions to
//! the least-loaded members and rebalance toward the canonical balance with
//! deterministic tie-breaks. All mutating entry points validate inputs and
//! return [`crate::Error`] instead of panicking on hostile shapes.
//!
//! The public surface stays in this file as re-exports; behavior is split by
//! responsibility:
//! - `placement.rs`: ring shape, stable claims, coverage and preference lists;
//! - `quorum.rs`: `N/R/W` validation, ack checks and prefix policies;
//! - `handoff.rs`: bounded collection, atomic apply/verify/delete, paged
//!   migration and reserved-key enforcement;
//! - `anti_entropy.rs`: single-pass streaming partition digests.
//!
//! 对应 Zig: src/replication/ring.zig
//! 对应 Go: replication/ring.go

mod anti_entropy;
mod handoff;
mod placement;
mod quorum;
mod scan;

#[cfg(test)]
pub(crate) use placement::hash_partition;

pub use anti_entropy::{divergent_partitions, partition_digest, ring_fingerprint};
pub use handoff::{
    apply_handoff_keys, collect_handoff_keys, collect_handoff_keys_paged, collect_partition_keys,
    delete_handoff_keys, migrate_handoff_paged, verify_handoff_keys, HandoffBatch, HandoffStats,
    MigrateStats, PageLimit, PagedBatch,
};
pub use placement::{
    build_ring, build_ring_from_voters, fold_ring, new_coverage, new_ring, partition_for_key,
    plan_handoff, Coverage, Move, Partition, Ring, StagedPlan, DEFAULT_PARTITIONS,
    DEFAULT_REPLICAS, MAX_PARTITIONS,
};
pub use quorum::{
    acks_met, new_quorum, new_quorum_policy, Quorum, QuorumOverride, QuorumPolicy, MAX_REPLICAS,
};
