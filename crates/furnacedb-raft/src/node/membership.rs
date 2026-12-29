//! Raft node membership.

use super::*;

impl Node {
    /// Apply a committed conf entry: mutate membership, persist it, and fix
    /// up leader tracking. Runs on every node at the same log position.
    pub(super) fn apply_conf_change(&mut self, index: Index, cf: &ConfChange) -> Result<()> {
        // Monotonicity guard: a snapshot may already have carried a newer
        // config than this entry.
        if index <= self.voters_index {
            return Ok(());
        }
        // Build and persist the new voter set BEFORE mutating in-memory
        // membership/index, so a storage error leaves memory and disk
        // consistent and a retry does not hit the monotonicity guard.
        let mut new_voter_addrs = self.voter_addrs.clone();
        match cf.op {
            ConfOp::Add => {
                new_voter_addrs.insert(cf.node, cf.addr.clone());
            }
            ConfOp::Remove => {
                new_voter_addrs.remove(&cf.node);
            }
        }
        let mut voters: Vec<Voter> = new_voter_addrs
            .iter()
            .map(|(&id, addr)| Voter {
                id,
                addr: addr.clone(),
            })
            .collect();
        voters.sort_by_key(|v| v.id);
        save_voters(self.store.as_ref(), index, &voters)?;
        self.voter_addrs = new_voter_addrs;
        self.rebuild_peers();
        self.voters_index = index;
        // Candidate votes were cast under the old config: drop them all.
        if let RoleState::Candidate(c) = &mut self.role {
            c.votes.clear();
        }
        let voter_ids: HashSet<NodeId> = self.voter_addrs.keys().copied().collect();
        let new_peers = self.peers.clone();
        let fresh_next = if self.log.base_index != 0 {
            self.log.base_index
        } else {
            1
        };
        if let RoleState::Leader(l) = &mut self.role {
            // Drop tracking for removed peers.
            let removed: Vec<NodeId> = l
                .progress
                .keys()
                .copied()
                .filter(|pid| !voter_ids.contains(pid))
                .collect();
            for pid in removed {
                l.progress.remove(&pid);
                l.snapshot_inflight.remove(&pid);
            }
            // Seed tracking for fresh voters (never replicated to before).
            for p in &new_peers {
                if !l.progress.contains_key(p) {
                    l.progress.insert(
                        *p,
                        PeerProgress {
                            match_index: 0,
                            next_index: fresh_next,
                            read_ack: 0,
                        },
                    );
                }
            }
        }
        // A leader that just removed ITSELF steps down immediately.
        if self.is_leader() && !self.is_voter() {
            self.abort_pending();
            self.reset_to_follower();
            self.reset_election_timer();
        }
        Ok(())
    }

    /// Leader-only membership-change entrypoint: append exactly one voter
    /// add/remove as a replicated log entry. Single-step discipline: at most
    /// one unapplied conf entry may exist anywhere.
    pub fn propose_conf_change(
        &mut self,
        op: ConfOp,
        node: NodeId,
        addr: &[u8],
        reply_to: NodeId,
        id: RequestId,
    ) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        if node == 0 {
            return Err(Error::InvalidNode);
        }
        if addr.len() > MAX_CONF_ADDR {
            return Err(Error::InvalidNode);
        }
        let member = node == self.id || self.is_voter_member(node);
        match op {
            ConfOp::Add => {
                if member {
                    return Err(Error::AlreadyVoter);
                }
                if addr.is_empty() {
                    return Err(Error::InvalidNode);
                }
            }
            ConfOp::Remove => {
                if !member {
                    return Err(Error::NotVoter);
                }
                if !addr.is_empty() {
                    return Err(Error::InvalidNode);
                }
                // The last voter cannot be removed.
                if self.voter_count() <= 1 {
                    return Err(Error::LastVoter);
                }
            }
        }
        if self.unapplied_conf()?.is_some() {
            return Err(Error::ConfChangeInFlight);
        }
        match self.dedup_begin(id)? {
            DedupOutcome::Fresh => {}
            DedupOutcome::InFlight => return Err(Error::RequestInFlight),
            DedupOutcome::Done(r) => match r.kind {
                ResponseKind::Write => {
                    let idx = if r.data.len() >= 8 {
                        let mut arr = [0u8; 8];
                        arr.copy_from_slice(&r.data[..8]);
                        Index::from_le_bytes(arr)
                    } else {
                        0
                    };
                    self.respond(reply_to, id, r);
                    return Ok(idx);
                }
                ResponseKind::Err => {
                    let err = r.err;
                    self.respond(reply_to, id, r);
                    return Err(match err {
                        ClientError::Abort => Error::Aborted,
                        ClientError::NotLeader => Error::NotLeader,
                    });
                }
                ResponseKind::Read | ResponseKind::Status => {
                    return Err(Error::RequestIdReused);
                }
            },
        }
        let cf = ConfChange {
            op,
            node,
            addr: addr.to_vec(),
        };
        let idx = match self.append_conf_entry(cf) {
            Ok(idx) => idx,
            Err(e) => {
                self.dedup_cancel(id);
                return Err(e);
            }
        };
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_writes.insert(idx, PendingWrite { reply_to, id });
        }
        // May apply synchronously (already-quorate): if this change removed
        // us, apply_conf_change stepped down and aborted other pending work.
        if let Err(e) = self.advance_commit() {
            if let RoleState::Leader(l) = &mut self.role {
                l.pending_writes.remove(&idx);
            }
            self.dedup_cancel(id);
            return Err(e);
        }
        Ok(idx)
    }

    pub(super) fn is_voter_member(&self, node: NodeId) -> bool {
        if node == self.id {
            self.is_voter()
        } else {
            self.peers.contains(&node)
        }
    }

    pub(super) fn voter_count(&self) -> usize {
        self.voter_addrs.len()
    }

    /// Oldest unapplied conf entry index, or `None`.
    pub(super) fn unapplied_conf(&self) -> Result<Option<Index>> {
        let Some(mut idx) = self.applied_index.checked_add(1) else {
            return Ok(None);
        };
        let last = self.log.last_index();
        while idx <= last {
            let e = self.log.get(idx).ok_or(Error::Corruption)?;
            if e.is_conf() {
                return Ok(Some(idx));
            }
            let Some(next) = idx.checked_add(1) else {
                return Ok(None);
            };
            idx = next;
        }
        Ok(None)
    }

    /// Append a conf entry at the current term and replicate it.
    pub(super) fn append_conf_entry(&mut self, cf: ConfChange) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        let idx = self.log.append_conf(self.term, cf)?;
        let stored = self.log.get(idx).cloned().ok_or(Error::Corruption)?;
        write_log_entry(self.store.as_ref(), &stored)?;
        for p in self.peers.clone() {
            self.replicate_to(p)?;
        }
        Ok(idx)
    }
}
