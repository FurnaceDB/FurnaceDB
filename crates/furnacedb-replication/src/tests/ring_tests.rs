//! Port of `replication/ring_test.go` (ring.zig embedded tests and hostile /
//! boundary coverage).

use furnacedb_kv as kv;
use furnacedb_kv::KvStore;
use furnacedb_raft as raft;

use crate::error::Error;
use crate::repl_core::NodeId;
use crate::ring::{
    acks_met, apply_handoff_keys, build_ring, build_ring_from_voters, collect_handoff_keys,
    collect_handoff_keys_paged, collect_partition_keys, delete_handoff_keys, divergent_partitions,
    fold_ring, hash_partition, migrate_handoff_paged, new_coverage, new_quorum, new_quorum_policy,
    partition_digest, partition_for_key, plan_handoff, ring_fingerprint, verify_handoff_keys,
    HandoffBatch, PageLimit, Partition, Ring, StagedPlan, MAX_PARTITIONS, MAX_REPLICAS,
};
use crate::tests::common::{del, get, new_memstore, put};

fn must_ring(partitions: u32, voters: &[NodeId]) -> Ring {
    build_ring(partitions, voters)
        .unwrap_or_else(|e| panic!("BuildRing({partitions}, {voters:?}): {e}"))
}

#[test]
fn test_ring_rejects_hostile_shapes() {
    assert_eq!(build_ring(8, &[]).unwrap_err(), Error::EmptyMembership);
    assert_eq!(build_ring(8, &[1, 0]).unwrap_err(), Error::BadNodeId);
    assert_eq!(build_ring(8, &[2, 1, 2]).unwrap_err(), Error::DuplicateNode);
    assert_eq!(build_ring(0, &[1]).unwrap_err(), Error::BadPartitionCount);
    assert_eq!(
        build_ring(MAX_PARTITIONS + 1, &[1]).unwrap_err(),
        Error::BadPartitionCount
    );
    let r0 = must_ring(8, &[1]);
    assert_eq!(r0.owner(8).unwrap_err(), Error::BadPartition);
    let mut ring = must_ring(8, &[1]);
    let mut empty: [NodeId; 0] = [];
    assert_eq!(
        ring.preference_list(b"k", &mut empty).unwrap_err(),
        Error::EmptyPreference
    );
    assert_eq!(ring.owner(9).unwrap_err(), Error::BadPartition);
    assert_eq!(
        ring.partitions_owned_by(7).unwrap_err(),
        Error::UnknownOwner
    );
    assert_eq!(ring.mark_down(7).unwrap_err(), Error::UnknownNode);
    assert_eq!(ring.mark_up(7).unwrap_err(), Error::UnknownNode);
}

#[test]
fn test_ring_build_from_voters_mirrors_raft_membership() {
    let voters = vec![
        raft::Voter {
            id: 3,
            addr: Vec::new(),
        },
        raft::Voter {
            id: 1,
            addr: Vec::new(),
        },
        raft::Voter {
            id: 2,
            addr: Vec::new(),
        },
    ];
    let ring = build_ring_from_voters(16, &voters).unwrap();
    assert_eq!(ring.distinct_owners(), vec![1, 2, 3]);
    let bad = [raft::Voter {
        id: 0,
        addr: Vec::new(),
    }];
    assert_eq!(
        build_ring_from_voters(8, &bad).unwrap_err(),
        Error::BadNodeId
    );
    assert_eq!(
        build_ring_from_voters(8, &[]).unwrap_err(),
        Error::EmptyMembership
    );
}

#[test]
fn test_placement_is_deterministic_and_preflists_walk_forward() {
    let voters = [1u64, 2, 3];
    let a = must_ring(32, &voters);
    let b = must_ring(32, &voters);
    assert_eq!(a.owners, b.owners, "placement owners are not deterministic");
    let keys: [&[u8]; 5] = [
        b"",
        b"k",
        b"user/1",
        b"user/2",
        b"a-very-long-key-xxxxxxxxxxxxxxxx",
    ];
    for key in keys {
        let o1 = a.owner_for_key(key);
        let o2 = b.owner_for_key(key);
        assert_eq!(o1, o2, "ownerForKey({key:?}) differs");
        assert!(a.contains_owner(o1), "owner {o1} not a voter");
        let mut buf = [0u64; 3];
        let n = a.preference_list(key, &mut buf).unwrap();
        assert_eq!(n, 3);
        assert_eq!(buf[0], o1);
        assert!(buf[0] != buf[1] && buf[1] != buf[2] && buf[0] != buf[2]);
        assert_eq!(
            a.require_preference_list(key, 3, &mut buf).unwrap().len(),
            3
        );
        let mut wide = [0u64; 4];
        assert_eq!(
            a.require_preference_list(key, 4, &mut wide).unwrap_err(),
            Error::NotEnoughOwners
        );
        let mut small = [0u64; 2];
        assert_eq!(
            a.require_preference_list(key, 3, &mut small).unwrap_err(),
            Error::SmallBuffer
        );
        // Go tests both 0 and negative n (ErrBadQuorum); n is usize here so 0
        // covers the invalid-n path.
        assert_eq!(
            a.require_preference_list(key, 0, &mut small).unwrap_err(),
            Error::BadQuorum
        );
    }
}

#[test]
fn test_sync_membership_is_stable_balanced_complete_and_prunes() {
    let mut ring = must_ring(12, &[1, 2, 3]);
    let before = ring.owners.clone();
    ring.mark_down(2).unwrap();
    let moves = ring.sync_membership(&[1, 2, 3, 4]).unwrap();
    assert!(!moves.is_empty(), "join produced no moves");
    for m in &moves {
        assert_ne!(m.from, m.to, "no-op move listed: {m:?}");
        assert!(m.from == 1 || m.from == 2 || m.from == 3);
        assert!(m.to == 1 || m.to == 2 || m.to == 3 || m.to == 4);
        assert_eq!(
            before[m.partition as usize], m.from,
            "move source != before owner at p{}",
            m.partition
        );
    }
    let staged = ring.stage_membership(&[1, 2, 3, 4]).unwrap();
    assert!(staged.moves.is_empty(), "already applied stage has moves");
    let mut counts = [0usize; 4];
    for &owner in &ring.owners {
        counts[(owner - 1) as usize] += 1;
    }
    for (i, &c) in counts.iter().enumerate() {
        assert_eq!(c, 3, "member {} holds {c} partitions, want 3", i + 1);
    }
    let listed = before
        .iter()
        .zip(ring.owners.iter())
        .filter(|(from, to)| from != to)
        .count();
    assert_eq!(listed, moves.len(), "plan completeness");
    assert!(
        ring.down.contains(&2),
        "down mark for still-member 2 was lost"
    );
    let mid = ring.owners.clone();
    let moves2 = ring.sync_membership(&[1, 2, 4]).unwrap();
    let mut orphans = 0usize;
    for (p, &owner) in mid.iter().enumerate() {
        if owner != 3 {
            continue;
        }
        orphans += 1;
        let mut found = false;
        for m in &moves2 {
            if m.partition == p as Partition {
                found = true;
                assert_eq!(m.from, 3, "orphan move bad: {m:?}");
                assert_ne!(m.to, 3, "orphan move bad: {m:?}");
            }
        }
        assert!(found, "orphan partition {p} not listed in moves2");
    }
    assert!(orphans > 0, "expected member 3 to own some partitions");
    for m in &moves2 {
        assert_eq!(ring.owner(m.partition).unwrap(), m.to);
    }
    assert!(
        !ring.down.contains(&3),
        "down mark for departed member 3 was not pruned"
    );
    let mut counts2 = [0usize; 5];
    for &owner in &ring.owners {
        counts2[(owner - 1) as usize] += 1;
    }
    assert_eq!(&counts2[..4], &[4, 4, 0, 4]);
    let other = must_ring(16, &[1, 2]);
    assert_eq!(
        plan_handoff(&ring, &other).unwrap_err(),
        Error::RingMismatch
    );
}

#[test]
fn test_stage_previews_without_touching_commit_adopts() {
    let mut ring = must_ring(8, &[1, 2]);
    let before = ring.owners.clone();
    let staged = ring.stage_membership(&[1, 2, 3]).unwrap();
    assert_eq!(before, ring.owners, "stage mutated live ring");
    assert_eq!(staged.partitions, 8);
    assert_eq!(staged.owners.len(), 8);
    for m in &staged.moves {
        assert_eq!(before[m.partition as usize], m.from);
    }
    let want_moves = staged.moves.len();
    let want_owners = staged.owners.clone();
    let moves = ring.commit_plan(staged).unwrap();
    assert_eq!(moves.len(), want_moves);
    assert_eq!(
        ring.owners, want_owners,
        "commit did not adopt staged owners"
    );
    for m in &moves {
        assert_eq!(ring.owners[m.partition as usize], m.to);
    }
    let staged2 = ring.stage_membership(&[1, 2, 3]).unwrap();
    assert!(staged2.moves.is_empty(), "already applied stage has moves");
    let steady = ring.owners.clone();
    assert_eq!(
        ring.stage_membership(&[]).unwrap_err(),
        Error::EmptyMembership
    );
    assert_eq!(
        ring.stage_membership(&[1, 1]).unwrap_err(),
        Error::DuplicateNode
    );
    assert_eq!(
        ring.stage_membership(&[1, 0]).unwrap_err(),
        Error::BadNodeId
    );
    assert_eq!(steady, ring.owners, "hostile stage mutated live ring");
}

#[test]
fn test_alive_preflists_skip_down_members_and_fail_loudly_when_short() {
    let mut ring = must_ring(16, &[1, 2, 3]);
    ring.mark_down(1).unwrap();
    ring.mark_down(2).unwrap();
    let mut buf = [0u64; 3];
    assert_eq!(
        ring.require_alive_targets(b"any-key", 2, &mut buf)
            .unwrap_err(),
        Error::NotEnoughReplicas
    );
    {
        let one = ring.require_alive_targets(b"any-key", 1, &mut buf).unwrap();
        assert_eq!(one, &[3]);
    }
    ring.mark_up(1).unwrap();
    {
        let two = ring.require_alive_targets(b"any-key", 2, &mut buf).unwrap();
        assert_eq!(two.len(), 2);
    }
    assert_eq!(
        ring.require_alive_targets(b"any-key", 0, &mut buf)
            .unwrap_err(),
        Error::BadQuorum
    );
    let mut small = [0u64; 1];
    assert_eq!(
        ring.require_alive_targets(b"any-key", 2, &mut small)
            .unwrap_err(),
        Error::SmallBuffer
    );
    assert!(ring.is_up(1));
    assert!(ring.is_up(3));
    assert!(!ring.is_up(2));
}

#[test]
fn test_quorum_parameters_reject_weak_and_malformed_settings() {
    let q = new_quorum(3, 2, 2).unwrap();
    assert_eq!((q.n, q.r, q.w), (3, 2, 2));
    assert!(acks_met(2, 2));
    assert!(!acks_met(1, 2));
    assert!(!acks_met(5, 0));
    let cases: [(u8, u8, u8, Error); 8] = [
        (0, 1, 1, Error::BadQuorum),
        (3, 0, 3, Error::BadQuorum),
        (3, 4, 1, Error::BadQuorum),
        (3, 1, 1, Error::WeakQuorum),
        (2, 1, 1, Error::WeakQuorum),
        (MAX_REPLICAS + 1, 1, 1, Error::BadQuorum),
        (3, 2, 0, Error::BadQuorum),
        (3, 2, 4, Error::BadQuorum),
    ];
    for (n, r, w, want) in cases {
        assert_eq!(
            new_quorum(n, r, w).unwrap_err(),
            want,
            "NewQuorum({n},{r},{w})"
        );
    }
    // Strict overlap boundary: r+w == n+1 is valid.
    new_quorum(3, 1, 3).unwrap();
    new_quorum(3, 2, 2).unwrap();
    new_quorum(2, 1, 2).unwrap();
}

#[test]
fn test_quorum_policy_matches_longest_prefix_else_default() {
    let def = new_quorum(3, 2, 2).unwrap();
    let mut pol = new_quorum_policy(def);
    assert_eq!(pol.for_key(b"cold/k").r, 2);
    let q5 = new_quorum(5, 3, 3).unwrap();
    pol.set(b"hot/", q5).unwrap();
    let q_vip = new_quorum(5, 4, 4).unwrap();
    pol.set(b"hot/vip/", q_vip).unwrap();
    assert_eq!(pol.for_key(b"hot/k").w, 3);
    assert_eq!(pol.for_key(b"hot/vip/k").r, 4);
    assert_eq!(pol.for_key(b"cold/k").w, 2);
    assert_eq!(pol.for_key(b"ho").w, 2);
    // Replace, don't duplicate.
    let q3 = new_quorum(3, 2, 2).unwrap();
    pol.set(b"hot/", q3).unwrap();
    assert_eq!(pol.for_key(b"hot/k").w, 2);
    assert_eq!(pol.overrides.len(), 2);
    assert_eq!(pol.set(b"", q3).unwrap_err(), Error::BadPrefix);
    assert_eq!(pol.set(&[], q3).unwrap_err(), Error::BadPrefix);
}

#[test]
fn test_fold_ring_visits_every_partition_once_fingerprint_agrees_iff_converged() {
    let ring = must_ring(8, &[1, 2]);
    #[derive(Debug, Clone, Copy)]
    struct Ctx {
        count: usize,
        owners_ok: bool,
    }
    let done = fold_ring(
        &ring,
        3,
        Ctx {
            count: 0,
            owners_ok: true,
        },
        |c, p, o| {
            Ok(Ctx {
                count: c.count + 1,
                owners_ok: c.owners_ok && (o == 1 || o == 2) && p < 8,
            })
        },
    )
    .unwrap();
    assert_eq!(done.count, 8);
    assert!(done.owners_ok);
    let bad = fold_ring(
        &ring,
        8,
        Ctx {
            count: 0,
            owners_ok: true,
        },
        |c, _p, _o| Ok(c),
    );
    assert_eq!(bad.unwrap_err(), Error::BadPartition);
    let ma = new_memstore();
    let mb = new_memstore();
    put(&ma, b"u/k1", b"v1");
    put(&mb, b"u/k1", b"v1");
    let fa = ring_fingerprint(&ma, &ring, b"u/").unwrap();
    let fb = ring_fingerprint(&mb, &ring, b"u/").unwrap();
    assert_eq!(fa, fb, "fingerprints differ for converged stores");
    put(&mb, b"u/k1", b"evil");
    let fb = ring_fingerprint(&mb, &ring, b"u/").unwrap();
    assert_ne!(fa, fb, "fingerprints agree after tamper");
    // Reserved keys are excluded from partition digests/fingerprints.
    put(&ma, b"\x00__raft__/term", b"1");
    let fa2 = ring_fingerprint(&ma, &ring, &[]).unwrap();
    assert_eq!(fa, fa2, "reserved key changed fingerprint");
}

#[test]
fn test_fold_ring_callback_error_aborts() {
    let ring = must_ring(8, &[1, 2]);
    let mut calls = 0;
    let result = fold_ring(&ring, 0, 0i32, |acc, _p, _o| {
        calls += 1;
        if calls == 3 {
            Err(Error::Corruption)
        } else {
            Ok(acc + 1)
        }
    });
    assert_eq!(result.unwrap_err(), Error::Corruption);
    assert_eq!(calls, 3);
}

#[test]
fn test_paged_handoff_empty_key_cursor_is_non_nil() {
    let ring = must_ring(8, &[1, 2, 3]);
    let src = new_memstore();
    put(&src, b"", b"v");
    let owner = ring.owner_for_key(b"");
    let page = collect_handoff_keys_paged(
        &src,
        &ring,
        owner,
        &[],
        None,
        PageLimit {
            max_keys: 1,
            max_bytes: 0,
        },
    )
    .unwrap();
    assert_eq!(page.batch.keys.len(), 1);
    assert!(page.batch.keys[0].key.is_empty());
    assert_eq!(page.batch.keys[0].value.as_slice(), b"v");
    // A page that took the empty key must still return a cursor so the driver
    // resumes strictly after it; `Some(vec![])` is the non-nil empty cursor.
    assert_eq!(page.next, Some(Vec::new()));
    let next_cursor = page.next.clone();
    let page2 = collect_handoff_keys_paged(
        &src,
        &ring,
        owner,
        &[],
        next_cursor.as_deref(),
        PageLimit {
            max_keys: 1,
            max_bytes: 0,
        },
    )
    .unwrap();
    assert!(page2.batch.keys.is_empty());
    assert_eq!(page2.next, None);
}

#[test]
fn test_coverage_visits_every_partition_exactly_once() {
    assert_eq!(new_coverage(0, 0).unwrap_err(), Error::BadPartitionCount);
    assert_eq!(new_coverage(8, 8).unwrap_err(), Error::BadPartition);
    let mut coverage = new_coverage(8, 5).unwrap();
    let mut seen = [false; 8];
    let mut count = 0usize;
    let want_order = [5u32, 6, 7, 0, 1, 2, 3, 4];
    while let Some(p) = coverage.next() {
        assert!(!seen[p as usize], "partition {p} visited twice");
        assert_eq!(p, want_order[count], "visit {count}");
        seen[p as usize] = true;
        count += 1;
    }
    assert_eq!(count, 8);
    assert!(seen.iter().all(|&s| s));
    assert_eq!(coverage.next(), None);
}

#[test]
fn test_paged_migration_moves_namespace_in_bounded_chunks_with_resume() {
    let ring = must_ring(8, &[1, 2, 3]);
    let src = new_memstore();
    let dst = new_memstore();
    for i in 0..20 {
        let k = format!("u/k{i:02}");
        let v = format!("v{i:02}");
        put(&src, k.as_bytes(), v.as_bytes());
    }
    let first = collect_handoff_keys_paged(
        &src,
        &ring,
        2,
        b"u/",
        None,
        PageLimit {
            max_keys: 3,
            max_bytes: 0,
        },
    )
    .unwrap();
    assert!(first.batch.keys.len() <= 3, "first page over cap 3");
    assert!(first.next.is_some(), "first page Next nil, want cursor");
    for entry in &first.batch.keys {
        assert_eq!(
            ring.owner_for_key(&entry.key),
            2,
            "first page key {:?}",
            entry.key
        );
    }
    let stats = migrate_handoff_paged(
        &dst,
        &src,
        &ring,
        2,
        b"u/",
        PageLimit {
            max_keys: 3,
            max_bytes: 0,
        },
    )
    .unwrap();
    assert!(stats.pages >= 1);
    let mut want = 0usize;
    for j in 0..20 {
        let k = format!("u/k{j:02}");
        if ring.owner_for_key(k.as_bytes()) == 2 {
            want += 1;
        }
    }
    assert_eq!(stats.keys, want, "moved keys");
    assert!(want > 0, "test data has no owner-2 keys");
    let rest = src.scan(b"u/").unwrap();
    for entry in &rest {
        assert_ne!(ring.owner_for_key(&entry.key), 2);
    }
    let at_dst = dst.scan(b"u/").unwrap();
    assert_eq!(at_dst.len(), want);
    for entry in &at_dst {
        assert_eq!(ring.owner_for_key(&entry.key), 2);
    }
    // Hostile limits and owners fail loudly.
    assert_eq!(
        collect_handoff_keys_paged(
            &src,
            &ring,
            2,
            b"u/",
            None,
            PageLimit {
                max_keys: 0,
                max_bytes: 0
            }
        )
        .unwrap_err(),
        Error::BadLimit
    );
    assert_eq!(
        collect_handoff_keys_paged(
            &src,
            &ring,
            9,
            b"u/",
            None,
            PageLimit {
                max_keys: 3,
                max_bytes: 0
            }
        )
        .unwrap_err(),
        Error::UnknownOwner
    );
}

#[test]
fn test_paged_migration_byte_budget_and_resume_cursors() {
    let ring = must_ring(8, &[1, 2, 3]);
    let src = new_memstore();
    let dst = new_memstore();
    // Generate enough keys owned by node 2 so paging has multiple pages.
    let mut keys: Vec<String> = Vec::new();
    let mut i = 0usize;
    while keys.len() < 12 && i < 5000 {
        let k = format!("u/b{i:04}");
        if ring.owner_for_key(k.as_bytes()) == 2 {
            keys.push(k);
        }
        i += 1;
    }
    assert!(
        keys.len() >= 12,
        "could not generate enough owner-2 keys: {}",
        keys.len()
    );
    for (idx, k) in keys.iter().take(12).enumerate() {
        let v = format!("val-{idx:02}");
        put(&src, k.as_bytes(), v.as_bytes());
    }
    // 7-byte key + 6-byte value = 13 bytes per entry; cap 20 fits only one.
    let page = collect_handoff_keys_paged(
        &src,
        &ring,
        2,
        b"u/",
        None,
        PageLimit {
            max_keys: 100,
            max_bytes: 20,
        },
    )
    .unwrap();
    assert_eq!(page.batch.keys.len(), 1);
    assert!(page.next.is_some(), "byte-capped page Next nil");
    assert_eq!(
        page.next.as_deref(),
        Some(page.batch.keys.last().unwrap().key.as_slice()),
        "next cursor != last taken"
    );
    // Resume from the page cursor: strictly after the last taken key.
    let page2 = collect_handoff_keys_paged(
        &src,
        &ring,
        2,
        b"u/",
        page.next.as_deref(),
        PageLimit {
            max_keys: 100,
            max_bytes: 20,
        },
    )
    .unwrap();
    assert!(!page2.batch.keys.is_empty(), "resumed page empty");
    if let Some(cursor) = page.next.as_deref() {
        for entry in &page2.batch.keys {
            assert!(entry.key.as_slice() > cursor);
        }
    }
    let stats = migrate_handoff_paged(
        &dst,
        &src,
        &ring,
        2,
        b"u/",
        PageLimit {
            max_keys: 100,
            max_bytes: 20,
        },
    )
    .unwrap();
    assert_eq!(stats.keys, 12);
    assert_eq!(stats.bytes, 156);
    assert_eq!(stats.pages, 12, "one 13-byte entry per 20-byte page");
    let rest = src.scan(b"u/").unwrap();
    assert_eq!(rest.len(), 0, "source left {} keys", rest.len());
}

#[test]
fn test_anti_entropy_finds_exactly_divergent_partitions_and_repairs_them() {
    let ring = must_ring(8, &[1, 2]);
    let a = new_memstore();
    let b = new_memstore();
    for i in 0..16 {
        let k = format!("u/k{i:02}");
        let v = format!("v{i:02}");
        put(&a, k.as_bytes(), v.as_bytes());
        put(&b, k.as_bytes(), v.as_bytes());
    }
    let clean = divergent_partitions(&a, &b, &ring, b"u/").unwrap();
    assert!(clean.is_empty());
    put(&b, b"u/k03", b"evil");
    del(&b, b"u/k07");
    let bad = divergent_partitions(&a, &b, &ring, b"u/").unwrap();
    let p3 = partition_for_key(b"u/k03", 8);
    let p7 = partition_for_key(b"u/k07", 8);
    assert_ne!(p3, p7, "test keys hash to the same partition {p3}");
    let mut want = vec![p3, p7];
    want.sort_unstable();
    assert_eq!(bad, want);
    for &partition in &bad {
        let batch = collect_partition_keys(&a, &ring, partition, b"u/").unwrap();
        apply_handoff_keys(&b, &batch).unwrap();
        verify_handoff_keys(&b, &batch).unwrap();
    }
    let clean2 = divergent_partitions(&a, &b, &ring, b"u/").unwrap();
    assert!(clean2.is_empty());
    assert_eq!(
        partition_digest(&a, &ring, 8, b"u/").unwrap_err(),
        Error::BadPartition
    );
    assert_eq!(
        collect_partition_keys(&a, &ring, 99, b"u/").unwrap_err(),
        Error::BadPartition
    );
}

#[test]
fn test_ownership_handoff_copies_verifies_then_deletes_one_namespace() {
    let old = must_ring(8, &[1, 2]);
    let new_ring = must_ring(8, &[1, 2, 3]);
    let moves = plan_handoff(&old, &new_ring).unwrap();
    assert!(!moves.is_empty(), "PlanHandoff want non-empty");
    let src = new_memstore();
    let dst = new_memstore();
    for i in 0..24 {
        let k = format!("u/k{i:02}");
        let v = format!("v{i:02}");
        put(&src, k.as_bytes(), v.as_bytes());
    }
    put(&src, b"\x00__raft__/term", b"t");
    put(&src, b"other/k", b"untouched");
    let batch = collect_handoff_keys(&src, &new_ring, 3, b"u/").unwrap();
    assert!(batch.stats.collected > 0, "collected nothing");
    assert_eq!(
        batch.stats.skipped_reserved, 0,
        "skipped_reserved (reserved key is outside prefix)"
    );
    apply_handoff_keys(&dst, &batch).unwrap();
    verify_handoff_keys(&dst, &batch).unwrap();
    delete_handoff_keys(&src, &batch).unwrap();
    let rest = src.scan(b"u/").unwrap();
    for entry in &rest {
        assert_ne!(new_ring.owner_for_key(&entry.key), 3);
    }
    let at_dst = dst.scan(b"u/").unwrap();
    assert_eq!(
        rest.len() + at_dst.len(),
        24,
        "namespace accounting rest={} dst={}",
        rest.len(),
        at_dst.len()
    );
    for entry in &at_dst {
        assert_eq!(new_ring.owner_for_key(&entry.key), 3);
    }
    assert_eq!(
        get(&src, b"\x00__raft__/term").as_deref(),
        Some(b"t".as_slice())
    );
    assert_eq!(
        get(&src, b"other/k").as_deref(),
        Some(b"untouched".as_slice())
    );
}

#[test]
fn test_handoff_verify_and_reserved_counting() {
    let ring = must_ring(8, &[1, 2]);
    let src = new_memstore();
    let dst = new_memstore();
    let mut key: Option<Vec<u8>> = None;
    for i in 0..1000 {
        let cand = format!("u/k{i}");
        if ring.owner_for_key(cand.as_bytes()) == 2 {
            key = Some(cand.into_bytes());
            break;
        }
    }
    let key = key.expect("could not find an owner-2 key");
    put(&src, &key, b"v");
    put(&src, b"\x00__raft__/term", b"t");
    // Empty prefix scans control state too: reserved keys are counted, not
    // collected or migrated.
    let all = collect_handoff_keys(&src, &ring, 2, &[]).unwrap();
    assert_eq!(all.stats.scanned, 2);
    assert_eq!(all.stats.skipped_reserved, 1);
    for entry in &all.keys {
        assert_ne!(entry.key.first(), Some(&0), "reserved key collected");
    }
    assert_eq!(
        collect_handoff_keys(&src, &ring, 9, &[]).unwrap_err(),
        Error::UnknownOwner
    );
    // Missing key at destination fails with ErrNotReplicated.
    let batch = collect_handoff_keys(&src, &ring, 2, b"u/").unwrap();
    assert!(!batch.keys.is_empty());
    assert_eq!(
        verify_handoff_keys(&dst, &batch).unwrap_err(),
        Error::NotReplicated
    );
    // Apply correct then tamper with the destination: ErrMismatch.
    apply_handoff_keys(&dst, &batch).unwrap();
    verify_handoff_keys(&dst, &batch).unwrap();
    let tamper_key = batch.keys[0].key.clone();
    put(&dst, &tamper_key, b"corrupt");
    assert_eq!(
        verify_handoff_keys(&dst, &batch).unwrap_err(),
        Error::Mismatch
    );
}

#[test]
fn test_partition_hashing_matches_wyhash_over_little_endian_partition() {
    for p in 0..16u32 {
        let b = p.to_le_bytes();
        assert_eq!(hash_partition(p), kv::wyhash(&b));
    }
    let keys: [&[u8]; 4] = [b"", &[], b"a", b"user/123"];
    for key in keys {
        let got = partition_for_key(key, 8);
        assert!(got < 8, "PartitionForKey({key:?}) = {got} out of range");
        assert_eq!(partition_for_key(key, 8), got);
    }
}

#[test]
fn test_paged_handoff_byte_budget_edges_and_scanned_stats() {
    let ring = must_ring(8, &[1, 2]);
    let src = new_memstore();
    let mut keys: Vec<String> = Vec::new();
    let mut i = 0usize;
    while keys.len() < 2 && i < 1000 {
        let k = format!("u/s{i:03}");
        if ring.owner_for_key(k.as_bytes()) == 2 {
            keys.push(k);
        }
        i += 1;
    }
    assert_eq!(keys.len(), 2);
    put(&src, keys[0].as_bytes(), &[b'x'; 30]);
    // A single matching entry larger than max_bytes must fail loudly rather
    // than exceed the page budget or loop forever.
    assert_eq!(
        collect_handoff_keys_paged(
            &src,
            &ring,
            2,
            b"u/",
            None,
            PageLimit {
                max_keys: 100,
                max_bytes: 20,
            },
        )
        .unwrap_err(),
        Error::BadLimit
    );
    // With a second small key, max_keys=1 stops after the first examined
    // entry: stats.scanned must not count the unexamined tail of the page.
    put(&src, keys[1].as_bytes(), b"v");
    let page = collect_handoff_keys_paged(
        &src,
        &ring,
        2,
        b"u/",
        None,
        PageLimit {
            max_keys: 1,
            max_bytes: 0,
        },
    )
    .unwrap();
    assert_eq!(page.batch.keys.len(), 1);
    assert_eq!(page.batch.stats.scanned, 1);
    assert_eq!(page.batch.stats.collected, 1);
}

#[test]
fn test_handoff_batch_rejects_reserved_keys_atomically() {
    let src = new_memstore();
    let dst = new_memstore();
    put(&src, b"u/move", b"v");
    put(&src, b"\x00__repl__/epoch", b"1");
    let batch = HandoffBatch {
        keys: vec![
            kv::Kv {
                key: b"u/move".to_vec(),
                value: b"v".to_vec(),
            },
            kv::Kv {
                key: b"\x00__repl__/epoch".to_vec(),
                value: b"evil".to_vec(),
            },
        ],
        stats: Default::default(),
    };
    assert_eq!(
        verify_handoff_keys(&dst, &batch).unwrap_err(),
        Error::ReservedKey
    );
    assert_eq!(
        apply_handoff_keys(&dst, &batch).unwrap_err(),
        Error::ReservedKey
    );
    assert_eq!(get(&dst, b"u/move"), None, "partial apply leaked");
    assert_eq!(
        delete_handoff_keys(&src, &batch).unwrap_err(),
        Error::ReservedKey
    );
    assert_eq!(get(&src, b"u/move").as_deref(), Some(b"v".as_slice()));
    assert_eq!(
        get(&src, b"\x00__repl__/epoch").as_deref(),
        Some(b"1".as_slice())
    );
}

#[test]
fn test_commit_plan_rejects_forged_stale_and_zero_owner_plans() {
    let mut ring = must_ring(8, &[1, 2]);
    let before = ring.owners.clone();
    let staged = ring.stage_membership(&[1, 2, 3]).unwrap();
    let forged = StagedPlan {
        partitions: staged.partitions,
        owners: staged.owners.clone(),
        moves: Vec::new(),
    };
    assert_eq!(ring.commit_plan(forged).unwrap_err(), Error::RingMismatch);
    assert_eq!(ring.owners, before);
    let mut zero = staged.clone();
    zero.owners[0] = 0;
    assert_eq!(ring.commit_plan(zero).unwrap_err(), Error::BadNodeId);
    assert_eq!(ring.owners, before);
    let mut tampered = staged.clone();
    if let Some(first) = tampered.moves.first_mut() {
        first.to = 99;
    }
    assert_eq!(ring.commit_plan(tampered).unwrap_err(), Error::RingMismatch);
    assert_eq!(ring.owners, before);
    // A plan staged before another membership change must not clobber it.
    ring.sync_membership(&[1, 3]).unwrap();
    let after_other = ring.owners.clone();
    assert_eq!(ring.commit_plan(staged).unwrap_err(), Error::RingMismatch);
    assert_eq!(ring.owners, after_other);
}

#[test]
fn test_migrate_handoff_rejects_same_store() {
    let ring = must_ring(8, &[1, 2]);
    let src = new_memstore();
    let mut key = None;
    for i in 0..1000 {
        let cand = format!("u/same{i}");
        if ring.owner_for_key(cand.as_bytes()) == 2 {
            key = Some(cand);
            break;
        }
    }
    let key = key.expect("owner-2 key");
    put(&src, key.as_bytes(), b"v");
    assert_eq!(
        migrate_handoff_paged(
            &src,
            &src,
            &ring,
            2,
            b"u/",
            PageLimit {
                max_keys: 1,
                max_bytes: 0,
            },
        )
        .unwrap_err(),
        Error::SameStore
    );
    assert_eq!(get(&src, key.as_bytes()).as_deref(), Some(b"v".as_slice()));
}

struct PagedOnlyStore {
    inner: kv::MemStore,
    pages: std::sync::atomic::AtomicUsize,
}

impl PagedOnlyStore {
    fn new() -> Self {
        Self {
            inner: kv::MemStore::new(),
            pages: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn page_calls(&self) -> usize {
        self.pages.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl KvStore for PagedOnlyStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, kv::Error> {
        self.inner.get(key)
    }
    fn apply(&self, writes: &[kv::Write]) -> Result<(), kv::Error> {
        self.inner.apply(writes)
    }
    fn scan(&self, _prefix: &[u8]) -> Result<Vec<kv::Kv>, kv::Error> {
        panic!("anti-entropy must stream through scan_page, not materialize scan")
    }
    fn scan_page(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<kv::Kv>, kv::Error> {
        assert!(limit <= 1024, "page limit {limit} exceeds bound");
        self.pages
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.scan_page(prefix, start_after, limit)
    }
}

#[test]
fn test_anti_entropy_is_single_pass_streaming_not_per_partition_scan() {
    let ring = must_ring(8, &[1, 2]);
    let a = PagedOnlyStore::new();
    let b = PagedOnlyStore::new();
    for i in 0..5 {
        let k = format!("u/k{i}");
        let v = format!("v{i}");
        put(&a, k.as_bytes(), v.as_bytes());
        put(&b, k.as_bytes(), v.as_bytes());
    }
    let fp = ring_fingerprint(&a, &ring, b"u/").unwrap();
    // One full page of 5 keys + one empty terminating page, regardless of 8
    // partitions.
    assert_eq!(
        a.page_calls(),
        2,
        "ring_fingerprint rescanned per partition"
    );
    assert_eq!(ring_fingerprint(&b, &ring, b"u/").unwrap(), fp);
    put(&b, b"u/k0", b"changed");
    let bad = divergent_partitions(&a, &b, &ring, b"u/").unwrap();
    let want = vec![partition_for_key(b"u/k0", 8)];
    assert_eq!(bad, want);
    assert_eq!(a.page_calls(), 4, "divergent_partitions not one pass/store");
    assert_eq!(b.page_calls(), 4, "divergent_partitions not one pass/store");
}
