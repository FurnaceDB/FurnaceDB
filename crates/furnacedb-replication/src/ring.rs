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
//! return [`Error`] instead of panicking on hostile shapes.
//!
//! 对应 Zig: src/replication/ring.zig
//! 对应 Go: replication/ring.go

use std::collections::{BTreeSet, HashSet};

use furnacedb_kv as kv;
use furnacedb_raft as raft;

use crate::error::{Error, Result};
use crate::repl_core::{is_reserved_key, NodeId};

/// Ring partition index.
pub type Partition = u32;

/// Upper bound on ring partitions.
pub const MAX_PARTITIONS: u32 = 4096;
/// Default ring partition count.
pub const DEFAULT_PARTITIONS: u32 = 64;
/// Default replica count.
pub const DEFAULT_REPLICAS: u8 = 3;
/// Cap on replica counts where quorum arithmetic stays meaningful.
pub const MAX_REPLICAS: u8 = 32;

fn sorted_voters(voters: &[NodeId]) -> Result<Vec<NodeId>> {
    if voters.is_empty() {
        return Err(Error::EmptyMembership);
    }
    let mut out = voters.to_vec();
    if out.contains(&0) {
        return Err(Error::BadNodeId);
    }
    out.sort_unstable();
    for pair in out.windows(2) {
        if pair[0] == pair[1] {
            return Err(Error::DuplicateNode);
        }
    }
    Ok(out)
}

pub(crate) fn hash_partition(partition: Partition) -> u64 {
    kv::wyhash(&partition.to_le_bytes())
}

/// Partition for `key`: Wyhash of `key` modulo `partitions`.
///
/// Empty keys still land somewhere deterministic. A zero partition count
/// (only possible on a corrupt/hand-built ring) returns 0 instead of
/// panicking.
pub fn partition_for_key(key: &[u8], partitions: u32) -> Partition {
    if partitions == 0 {
        return 0;
    }
    (kv::wyhash(key) % u64::from(partitions)) as Partition
}

/// One ownership handoff: `(partition, old owner, new owner)` triple.
/// `from == to` never appears in a plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Move {
    /// Partition whose ownership changes.
    pub partition: Partition,
    /// Previous owner.
    pub from: NodeId,
    /// New owner (always different from `from`).
    pub to: NodeId,
}

/// Proposed owner table plus the moves it implies, computed without touching
/// the live ring. See [`Ring::stage_membership`] / [`Ring::commit_plan`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StagedPlan {
    /// Partition count shared with the ring the plan was staged from.
    pub partitions: u32,
    /// Proposed owner per partition.
    pub owners: Vec<NodeId>,
    /// Ownership moves implied by the proposed table.
    pub moves: Vec<Move>,
}

/// Placement truth plus explicit liveness marks. `owners` has exactly
/// `partitions` entries; `down` holds explicitly marked-down members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ring {
    /// Number of ring partitions.
    pub partitions: u32,
    /// Owner node id per partition.
    pub owners: Vec<NodeId>,
    /// Explicitly marked-down members.
    pub down: HashSet<NodeId>,
}

impl Ring {
    /// Builds a fresh ring: every partition goes to a deterministic owner
    /// derived from the sorted voter set. The bootstrap is deterministic but
    /// not minimal-move; membership changes use [`Ring::sync_membership`] /
    /// [`Ring::stage_membership`] to compute stable claims.
    pub fn build(partitions: u32, voters: &[NodeId]) -> Result<Self> {
        if partitions == 0 || partitions > MAX_PARTITIONS {
            return Err(Error::BadPartitionCount);
        }
        let sorted = sorted_voters(voters)?;
        let n = sorted.len() as u64;
        let mut owners = Vec::with_capacity(partitions as usize);
        for p in 0..partitions {
            let h = hash_partition(p);
            owners.push(sorted[(h % n) as usize]);
        }
        Ok(Ring {
            partitions,
            owners,
            down: HashSet::new(),
        })
    }

    /// Builds directly from Raft-confirmed voters. Addresses are opaque to
    /// placement.
    pub fn build_from_voters(partitions: u32, voters: &[raft::Voter]) -> Result<Self> {
        let mut ids = Vec::with_capacity(voters.len());
        for voter in voters {
            if voter.id == 0 {
                return Err(Error::BadNodeId);
            }
            ids.push(voter.id);
        }
        Ring::build(partitions, &ids)
    }

    /// Replaces the voter set, adopting a stable claim for the existing
    /// owners and returning the moves the handoff path must execute. The
    /// ring is untouched when this fails.
    pub fn sync_membership(&mut self, voters: &[NodeId]) -> Result<Vec<Move>> {
        let staged = self.stage_membership(voters)?;
        self.commit_plan(staged)
    }

    /// Previews a membership change without touching the live ring. The
    /// returned plan owns the proposed owners and implied moves.
    pub fn stage_membership(&self, voters: &[NodeId]) -> Result<StagedPlan> {
        let members = sorted_voters(voters)?;
        let owners = claim_owners(self.partitions, &self.owners, &members)?;
        let mut moves = Vec::new();
        for (p, &from) in self.owners.iter().enumerate() {
            let to = *owners.get(p).ok_or(Error::RingMismatch)?;
            if from != to {
                moves.push(Move {
                    partition: p as Partition,
                    from,
                    to,
                });
            }
        }
        Ok(StagedPlan {
            partitions: self.partitions,
            owners,
            moves,
        })
    }

    /// Adopts a staged plan: the live ring takes the proposed owners, down
    /// marks for departed members are pruned, and the plan's moves are
    /// returned for the handoff path. The plan is consumed.
    ///
    /// A plan whose shape does not match this ring fails with
    /// [`Error::RingMismatch`] and leaves the ring untouched.
    pub fn commit_plan(&mut self, plan: StagedPlan) -> Result<Vec<Move>> {
        let StagedPlan {
            partitions,
            owners,
            moves,
        } = plan;
        if partitions != self.partitions || owners.len() != self.partitions as usize {
            return Err(Error::RingMismatch);
        }
        self.owners = owners;
        let owner_set: BTreeSet<NodeId> = self.owners.iter().copied().collect();
        self.down.retain(|id| owner_set.contains(id));
        Ok(moves)
    }

    /// Whether `id` owns any partition on the ring.
    pub fn contains_owner(&self, id: NodeId) -> bool {
        self.owners.contains(&id)
    }

    /// Owner of partition `p`, or [`Error::BadPartition`] when out of range.
    pub fn owner(&self, p: Partition) -> Result<NodeId> {
        if p >= self.partitions {
            return Err(Error::BadPartition);
        }
        self.owners
            .get(p as usize)
            .copied()
            .ok_or(Error::RingMismatch)
    }

    /// Owner of the partition `key` hashes to. Returns 0 only for a
    /// malformed/empty ring (valid rings always have owners).
    pub fn owner_for_key(&self, key: &[u8]) -> NodeId {
        let p = partition_for_key(key, self.partitions);
        self.owners.get(p as usize).copied().unwrap_or(0)
    }

    /// Distinct owners in ascending order.
    pub fn distinct_owners(&self) -> Vec<NodeId> {
        let mut out: Vec<NodeId> = self.owners.clone();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Partitions owned by `id` in ascending order. Unknown owners fail with
    /// [`Error::UnknownOwner`].
    pub fn partitions_owned_by(&self, id: NodeId) -> Result<Vec<Partition>> {
        if !self.contains_owner(id) {
            return Err(Error::UnknownOwner);
        }
        let mut out = Vec::new();
        for (p, &owner) in self.owners.iter().enumerate() {
            if owner == id {
                out.push(p as Partition);
            }
        }
        Ok(out)
    }

    /// Fills `out` with the first distinct owners walking forward from
    /// `key`'s partition (wrapping). Returns how many were written; fewer
    /// than `out.len()` means the ring has fewer distinct owners.
    pub fn preference_list(&self, key: &[u8], out: &mut [NodeId]) -> Result<usize> {
        if out.is_empty() {
            return Err(Error::EmptyPreference);
        }
        let p = partition_for_key(key, self.partitions);
        self.fill_preference_list(p, out, false)
    }

    /// [`Ring::preference_list`] skipping explicitly-down members.
    pub fn alive_preference_list(&self, key: &[u8], out: &mut [NodeId]) -> Result<usize> {
        if out.is_empty() {
            return Err(Error::EmptyPreference);
        }
        let p = partition_for_key(key, self.partitions);
        self.fill_preference_list(p, out, true)
    }

    fn fill_preference_list(
        &self,
        start: Partition,
        out: &mut [NodeId],
        alive_only: bool,
    ) -> Result<usize> {
        let mut p = start;
        let mut count = 0usize;
        for _ in 0..self.partitions {
            if count >= out.len() {
                break;
            }
            let owner = *self.owners.get(p as usize).ok_or(Error::RingMismatch)?;
            if alive_only && self.down.contains(&owner) {
                p = next_partition(p, self.partitions);
                continue;
            }
            if !out[..count].contains(&owner) {
                out[count] = owner;
                count += 1;
            }
            p = next_partition(p, self.partitions);
        }
        Ok(count)
    }

    /// Returns exactly `n` distinct owners, or a loud error.
    pub fn require_preference_list<'a>(
        &self,
        key: &[u8],
        n: usize,
        out: &'a mut [NodeId],
    ) -> Result<&'a [NodeId]> {
        if n == 0 {
            return Err(Error::BadQuorum);
        }
        if out.len() < n {
            return Err(Error::SmallBuffer);
        }
        let got = self.preference_list(key, &mut out[..n])?;
        if got < n {
            return Err(Error::NotEnoughOwners);
        }
        Ok(&out[..n])
    }

    /// Returns exactly `n` distinct alive owners, or a loud error.
    pub fn require_alive_targets<'a>(
        &self,
        key: &[u8],
        n: usize,
        out: &'a mut [NodeId],
    ) -> Result<&'a [NodeId]> {
        if n == 0 {
            return Err(Error::BadQuorum);
        }
        if out.len() < n {
            return Err(Error::SmallBuffer);
        }
        let got = self.alive_preference_list(key, &mut out[..n])?;
        if got < n {
            return Err(Error::NotEnoughReplicas);
        }
        Ok(&out[..n])
    }

    /// Marks a member explicitly down. Unknown ids fail with
    /// [`Error::UnknownNode`].
    pub fn mark_down(&mut self, id: NodeId) -> Result<()> {
        if !self.contains_owner(id) {
            return Err(Error::UnknownNode);
        }
        self.down.insert(id);
        Ok(())
    }

    /// Clears a member's down mark. Unknown ids fail with
    /// [`Error::UnknownNode`].
    pub fn mark_up(&mut self, id: NodeId) -> Result<()> {
        if !self.contains_owner(id) {
            return Err(Error::UnknownNode);
        }
        self.down.remove(&id);
        Ok(())
    }

    /// Whether `id` is an owner and not marked down.
    pub fn is_up(&self, id: NodeId) -> bool {
        self.contains_owner(id) && !self.down.contains(&id)
    }
}

fn next_partition(p: Partition, partitions: u32) -> Partition {
    let next = p.wrapping_add(1);
    if next >= partitions {
        0
    } else {
        next
    }
}

/// Builds a fresh ring from `voters`; alias for [`Ring::build`].
pub fn build_ring(partitions: u32, voters: &[NodeId]) -> Result<Ring> {
    Ring::build(partitions, voters)
}

/// Alias for [`build_ring`].
pub fn new_ring(partitions: u32, voters: &[NodeId]) -> Result<Ring> {
    build_ring(partitions, voters)
}

/// Builds directly from Raft-confirmed voters.
pub fn build_ring_from_voters(partitions: u32, voters: &[raft::Voter]) -> Result<Ring> {
    Ring::build_from_voters(partitions, voters)
}

/// Full-ring scan order starting at a partition, wrapping so every partition
/// is visited exactly once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Coverage {
    /// Total partitions in the ring.
    pub partitions: u32,
    /// Next partition to yield.
    pub cursor: u32,
    /// Partitions not yet visited.
    pub remaining: u32,
}

impl Coverage {
    /// Starts a coverage iterator at `start`. Invalid shapes fail with
    /// [`Error::BadPartitionCount`] / [`Error::BadPartition`] instead of
    /// panicking.
    pub fn new(partitions: u32, start: u32) -> Result<Self> {
        if partitions == 0 {
            return Err(Error::BadPartitionCount);
        }
        if start >= partitions {
            return Err(Error::BadPartition);
        }
        Ok(Coverage {
            partitions,
            cursor: start,
            remaining: partitions,
        })
    }

    /// Next partition, or `None` when exhausted.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<Partition> {
        if self.remaining == 0 {
            return None;
        }
        let p = self.cursor;
        self.cursor = self.cursor.wrapping_add(1);
        if self.cursor >= self.partitions {
            self.cursor = 0;
        }
        self.remaining -= 1;
        Some(p)
    }
}

/// Creates a [`Coverage`] iterator starting at `start`.
pub fn new_coverage(partitions: u32, start: u32) -> Result<Coverage> {
    Coverage::new(partitions, start)
}

/// Ownership moves between two same-shape rings: every partition whose
/// owner differs, once, in ascending partition order. Different shapes fail
/// with [`Error::RingMismatch`].
pub fn plan_handoff(old: &Ring, new: &Ring) -> Result<Vec<Move>> {
    if old.partitions != new.partitions
        || old.owners.len() != old.partitions as usize
        || new.owners.len() != new.partitions as usize
    {
        return Err(Error::RingMismatch);
    }
    let mut out = Vec::new();
    for (p, &from) in old.owners.iter().enumerate() {
        let to = new.owners[p];
        if from != to {
            out.push(Move {
                partition: p as Partition,
                from,
                to,
            });
        }
    }
    Ok(out)
}

/// Computes a stable claim for a membership change: keep every owner that
/// remains a member, hand orphaned partitions to the least-loaded members,
/// then rebalance toward the canonical balance (first `partitions % n`
/// members hold one extra). Deterministic in every tie-break (ascending
/// member id, ascending partition).
fn claim_owners(partitions: u32, old_owners: &[NodeId], members: &[NodeId]) -> Result<Vec<NodeId>> {
    if members.is_empty() {
        return Err(Error::EmptyMembership);
    }
    let np = partitions as usize;
    if old_owners.len() != np {
        return Err(Error::RingMismatch);
    }
    let n = members.len();
    let mut owners = old_owners.to_vec();
    // Orphan partitions whose owner left. 0 is never a valid NodeId, so it
    // is a safe "unclaimed" sentinel inside this function only.
    for owner in &mut owners {
        if index_of_node(members, *owner).is_none() {
            *owner = 0;
        }
    }
    let base = np / n;
    let rem = np % n;
    let mut counts = vec![0usize; n];
    let mut targets = vec![0usize; n];
    for (i, target) in targets.iter_mut().enumerate() {
        *target = base + usize::from(i < rem);
    }
    for &owner in &owners {
        if owner == 0 {
            continue;
        }
        if let Some(j) = index_of_node(members, owner) {
            counts[j] += 1;
        }
    }
    // Orphans, ascending partition, to the least-loaded under-target member
    // (tie: lowest member).
    for slot in owners.iter_mut() {
        if *slot != 0 {
            continue;
        }
        let mut best: Option<usize> = None;
        for j in 0..n {
            if counts[j] >= targets[j] {
                continue;
            }
            if best.is_none_or(|b| counts[j] < counts[b]) {
                best = Some(j);
            }
        }
        let Some(best) = best else {
            // Mathematically unreachable for a valid owner table (total
            // counts < total targets while an orphan remains); fail closed if
            // a corrupt table ever violates it.
            return Err(Error::RingMismatch);
        };
        *slot = members[best];
        counts[best] += 1;
    }
    // Rebalance over-target donors into under-target recipients. Donor and
    // recipient are re-picked every step; ties go to the lowest member id,
    // and the moved partition is always the donor's lowest-numbered one.
    loop {
        let mut donor: Option<usize> = None;
        let mut recip: Option<usize> = None;
        for j in 0..n {
            if counts[j] > targets[j] && donor.is_none_or(|d| counts[j] > counts[d]) {
                donor = Some(j);
            }
            if counts[j] < targets[j] && recip.is_none_or(|r| counts[j] < counts[r]) {
                recip = Some(j);
            }
        }
        let (Some(donor), Some(recip)) = (donor, recip) else {
            break;
        };
        let donor_member = members[donor];
        let recipient_member = members[recip];
        let Some(q) = owners.iter().position(|&o| o == donor_member) else {
            return Err(Error::RingMismatch);
        };
        owners[q] = recipient_member;
        counts[donor] -= 1;
        counts[recip] += 1;
    }
    Ok(owners)
}

fn index_of_node(ids: &[NodeId], id: NodeId) -> Option<usize> {
    ids.iter().position(|&v| v == id)
}

/// Riak-core-style `N/R/W` parameters: `N` replicas coordinate, `W` acks
/// complete a write, `R` matching reads complete a read. `R + W > N` is
/// required so every read quorum overlaps every write quorum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Quorum {
    /// Coordination replica count.
    pub n: u8,
    /// Read quorum size.
    pub r: u8,
    /// Write ack quorum size.
    pub w: u8,
}

/// Validates and constructs a [`Quorum`].
pub fn new_quorum(n: u8, r: u8, w: u8) -> Result<Quorum> {
    if n == 0 || n > MAX_REPLICAS {
        return Err(Error::BadQuorum);
    }
    if r == 0 || r > n || w == 0 || w > n {
        return Err(Error::BadQuorum);
    }
    if u16::from(r) + u16::from(w) <= u16::from(n) {
        return Err(Error::WeakQuorum);
    }
    Ok(Quorum { n, r, w })
}

/// Whether `acks` satisfy `need`. `need == 0` is a caller bug and counts as
/// unmet.
pub fn acks_met(acks: usize, need: usize) -> bool {
    if need == 0 {
        return false;
    }
    acks >= need
}

/// One per-prefix quorum override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumOverride {
    /// Key prefix this override applies to (never empty).
    pub prefix: Vec<u8>,
    /// Quorum settings for keys starting with `prefix`.
    pub quorum: Quorum,
}

/// Maps key prefixes (longest-prefix match) to quorum settings, falling back
/// to `default`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumPolicy {
    /// Fallback quorum when no override prefix matches.
    pub default: Quorum,
    /// Per-prefix overrides in insertion order.
    pub overrides: Vec<QuorumOverride>,
}

impl QuorumPolicy {
    /// Returns a policy with `default` and no overrides.
    pub fn new(default: Quorum) -> Self {
        QuorumPolicy {
            default,
            overrides: Vec::new(),
        }
    }

    /// Installs or replaces the quorum for `prefix`. Empty prefixes fail with
    /// [`Error::BadPrefix`].
    pub fn set(&mut self, prefix: &[u8], quorum: Quorum) -> Result<()> {
        if prefix.is_empty() {
            return Err(Error::BadPrefix);
        }
        for existing in &mut self.overrides {
            if existing.prefix.as_slice() == prefix {
                existing.quorum = quorum;
                return Ok(());
            }
        }
        self.overrides.push(QuorumOverride {
            prefix: prefix.to_vec(),
            quorum,
        });
        Ok(())
    }

    /// Quorum for `key`: longest-prefix override, else `default`.
    pub fn for_key(&self, key: &[u8]) -> Quorum {
        let mut best = self.default;
        let mut best_len = 0usize;
        for override_entry in &self.overrides {
            if override_entry.prefix.len() > best_len && key.starts_with(&override_entry.prefix) {
                best = override_entry.quorum;
                best_len = override_entry.prefix.len();
            }
        }
        best
    }
}

/// Creates a policy with `default` and no overrides.
pub fn new_quorum_policy(default: Quorum) -> QuorumPolicy {
    QuorumPolicy::new(default)
}

/// Folds `f` over the whole ring in coverage order starting at `start`. `f`
/// sees every `(partition, owner)` exactly once, threading an accumulator.
/// A callback error aborts immediately and is returned.
pub fn fold_ring<Ctx, F>(ring: &Ring, start: Partition, ctx: Ctx, mut f: F) -> Result<Ctx>
where
    F: FnMut(Ctx, Partition, NodeId) -> Result<Ctx>,
{
    if start >= ring.partitions {
        return Err(Error::BadPartition);
    }
    let mut coverage = Coverage::new(ring.partitions, start)?;
    let mut acc = ctx;
    while let Some(partition) = coverage.next() {
        let owner = ring.owner(partition)?;
        acc = f(acc, partition, owner)?;
    }
    Ok(acc)
}

/// XOR of every partition digest over `prefix`.
pub fn ring_fingerprint(store: &dyn kv::KvStore, ring: &Ring, prefix: &[u8]) -> Result<u64> {
    let mut acc: u64 = 0;
    for partition in 0..ring.partitions {
        let digest = partition_digest(store, ring, partition, prefix)?;
        acc ^= digest;
    }
    Ok(acc)
}

/// Counts keys seen, collected and skipped during a handoff scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HandoffStats {
    /// Keys returned by the underlying scan.
    pub scanned: usize,
    /// Keys collected for the destination.
    pub collected: usize,
    /// Control-space keys skipped and left in place.
    pub skipped_reserved: usize,
}

/// Owned key set for one handoff destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffBatch {
    /// Collected user key/value entries.
    pub keys: Vec<kv::Kv>,
    /// Scan accounting for the collection.
    pub stats: HandoffStats,
}

/// Collects keys under `prefix` whose current owner is `new_owner`. Reserved
/// keys are counted in `skipped_reserved` and left in place. Unknown owners
/// fail with [`Error::UnknownOwner`].
pub fn collect_handoff_keys(
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
) -> Result<HandoffBatch> {
    if !ring.contains_owner(new_owner) {
        return Err(Error::UnknownOwner);
    }
    let all = source.scan(prefix)?;
    let mut out = Vec::new();
    let mut stats = HandoffStats {
        scanned: all.len(),
        ..HandoffStats::default()
    };
    for entry in all {
        if is_reserved_key(&entry.key) {
            stats.skipped_reserved += 1;
            continue;
        }
        if ring.owner_for_key(&entry.key) != new_owner {
            continue;
        }
        out.push(entry);
        stats.collected += 1;
    }
    Ok(HandoffBatch { keys: out, stats })
}

/// Copies a batch to the destination in one atomic backend batch.
pub fn apply_handoff_keys(dest: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    let writes: Vec<kv::Write> = batch
        .keys
        .iter()
        .map(|entry| kv::Write {
            key: entry.key.clone(),
            value: Some(entry.value.clone()),
        })
        .collect();
    dest.apply(&writes)?;
    Ok(())
}

/// Verifies every batched key is present with identical bytes at the
/// destination. First absence fails with [`Error::NotReplicated`]; first
/// mismatch fails with [`Error::Mismatch`].
pub fn verify_handoff_keys(dest: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    for entry in &batch.keys {
        let Some(got) = dest.get(&entry.key)? else {
            return Err(Error::NotReplicated);
        };
        if got.as_slice() != entry.value.as_slice() {
            return Err(Error::Mismatch);
        }
    }
    Ok(())
}

/// Collects one partition's keys under `prefix` (same reserved-key skipping
/// as [`collect_handoff_keys`]). Repair uses this: copy and verify, no
/// delete.
pub fn collect_partition_keys(
    source: &dyn kv::KvStore,
    ring: &Ring,
    partition: Partition,
    prefix: &[u8],
) -> Result<HandoffBatch> {
    if partition >= ring.partitions {
        return Err(Error::BadPartition);
    }
    let all = source.scan(prefix)?;
    let mut out = Vec::new();
    let mut stats = HandoffStats {
        scanned: all.len(),
        ..HandoffStats::default()
    };
    for entry in all {
        if is_reserved_key(&entry.key) {
            stats.skipped_reserved += 1;
            continue;
        }
        if partition_for_key(&entry.key, ring.partitions) != partition {
            continue;
        }
        out.push(entry);
        stats.collected += 1;
    }
    Ok(HandoffBatch { keys: out, stats })
}

/// Order-free digest of one partition's live user keys under `prefix`: XOR
/// of per-key `Wyhash(key) ^ Wyhash(value)`. Reserved keys are excluded.
pub fn partition_digest(
    store: &dyn kv::KvStore,
    ring: &Ring,
    partition: Partition,
    prefix: &[u8],
) -> Result<u64> {
    if partition >= ring.partitions {
        return Err(Error::BadPartition);
    }
    let all = store.scan(prefix)?;
    let mut acc: u64 = 0;
    for entry in all {
        if is_reserved_key(&entry.key) {
            continue;
        }
        if partition_for_key(&entry.key, ring.partitions) != partition {
            continue;
        }
        acc ^= kv::wyhash(&entry.key) ^ kv::wyhash(&entry.value);
    }
    Ok(acc)
}

/// Ascending partitions whose digests differ between two stores.
pub fn divergent_partitions(
    a: &dyn kv::KvStore,
    b: &dyn kv::KvStore,
    ring: &Ring,
    prefix: &[u8],
) -> Result<Vec<Partition>> {
    let mut out = Vec::new();
    for partition in 0..ring.partitions {
        let da = partition_digest(a, ring, partition, prefix)?;
        let db = partition_digest(b, ring, partition, prefix)?;
        if da != db {
            out.push(partition);
        }
    }
    Ok(out)
}

/// Deletes a verified batch from the source in one atomic backend batch.
pub fn delete_handoff_keys(source: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    let writes: Vec<kv::Write> = batch
        .keys
        .iter()
        .map(|entry| kv::Write {
            key: entry.key.clone(),
            value: None,
        })
        .collect();
    source.apply(&writes)?;
    Ok(())
}

/// Per-page budget for streaming migration: at most `max_keys` collected
/// keys, and (when `max_bytes > 0`) at most that many key+value bytes.
///
/// `max_keys == 0` is rejected by [`PageLimit::validate`]; `max_bytes == 0`
/// means unlimited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PageLimit {
    /// Maximum keys collected per page (must be > 0).
    pub max_keys: usize,
    /// Maximum key+value bytes collected per page; 0 means unlimited.
    pub max_bytes: usize,
}

impl PageLimit {
    /// Rejects a zero key limit. Negative budgets are unrepresentable in
    /// this unsigned representation.
    pub fn validate(&self) -> Result<()> {
        if self.max_keys == 0 {
            return Err(Error::BadLimit);
        }
        Ok(())
    }
}

/// One streaming-migration page: a batch plus the resume cursor.
///
/// `next` is `Some` when more keys may remain; `Some(vec![])` resumes after
/// the empty key, while `None` means the stream is exhausted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedBatch {
    /// Keys and stats collected for this page.
    pub batch: HandoffBatch,
    /// Resume cursor; `Some(vec![])` resumes after the empty key, `None`
    /// means the stream is exhausted.
    pub next: Option<Vec<u8>>,
}

/// Collects one page of `new_owner`'s keys under `prefix`, resuming strictly
/// after `start_after` (`None` starts at the beginning). Same ownership/filter
/// rules as [`collect_handoff_keys`] plus [`PageLimit`] caps.
pub fn collect_handoff_keys_paged(
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
    start_after: Option<&[u8]>,
    limit: PageLimit,
) -> Result<PagedBatch> {
    if !ring.contains_owner(new_owner) {
        return Err(Error::UnknownOwner);
    }
    limit.validate()?;
    let mut after: Option<Vec<u8>> = start_after.map(|b| b.to_vec());
    let mut out: Vec<kv::Kv> = Vec::new();
    let mut stats = HandoffStats::default();
    let mut total_bytes: usize = 0;
    let mut next: Option<Vec<u8>> = None;
    let scan_limit = limit.max_keys.max(64);

    while out.len() < limit.max_keys && (limit.max_bytes == 0 || total_bytes < limit.max_bytes) {
        let page = source.scan_page(prefix, after.as_deref(), scan_limit)?;
        if page.is_empty() {
            break;
        }
        let mut took_any = false;
        let mut last_taken: Option<Vec<u8>> = None;
        for entry in &page {
            if is_reserved_key(&entry.key) {
                stats.skipped_reserved += 1;
                continue;
            }
            if ring.owner_for_key(&entry.key) != new_owner {
                continue;
            }
            if out.len() >= limit.max_keys
                || (limit.max_bytes > 0 && total_bytes >= limit.max_bytes)
            {
                break; // limit hit: unexamined tail is revisited next page
            }
            let key = entry.key.clone();
            let value = entry.value.clone();
            total_bytes += key.len() + value.len();
            stats.collected += 1;
            took_any = true;
            last_taken = Some(key.clone());
            out.push(kv::Kv { key, value });
        }
        stats.scanned += page.len();
        if let Some(last) = last_taken {
            after = Some(last);
        } else if let Some(last_entry) = page.last() {
            after = Some(last_entry.key.clone());
        }
        if !took_any {
            continue;
        }
        if out.len() >= limit.max_keys || (limit.max_bytes > 0 && total_bytes >= limit.max_bytes) {
            next = after.clone();
            break;
        }
    }
    Ok(PagedBatch {
        batch: HandoffBatch { keys: out, stats },
        next,
    })
}

/// Totals across a streaming migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MigrateStats {
    /// Pages processed (including a final exhausted page).
    pub pages: usize,
    /// Keys copied, verified and deleted.
    pub keys: usize,
    /// Key+value bytes copied across all collected keys.
    pub bytes: usize,
}

/// Migrates a whole namespace in bounded pages: per page, copy, verify, then
/// delete. Completed pages are verified replicas; a verification failure
/// aborts with the source intact for the failed page.
pub fn migrate_handoff_paged(
    dest: &dyn kv::KvStore,
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
    limit: PageLimit,
) -> Result<MigrateStats> {
    let mut stats = MigrateStats::default();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let PagedBatch { batch, next } =
            collect_handoff_keys_paged(source, ring, new_owner, prefix, after.as_deref(), limit)?;
        for entry in &batch.keys {
            stats.bytes += entry.key.len() + entry.value.len();
        }
        stats.keys += batch.keys.len();
        stats.pages += 1;
        apply_handoff_keys(dest, &batch)?;
        verify_handoff_keys(dest, &batch)?;
        delete_handoff_keys(source, &batch)?;
        if let Some(next) = next {
            after = Some(next);
        } else {
            break;
        }
    }
    Ok(stats)
}
