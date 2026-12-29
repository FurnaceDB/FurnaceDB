//! Raft node follower.

use super::*;

impl Node {
    // -- role dispatch -------------------------------------------------------

    pub(super) fn on_follower_message(&mut self, env: &Envelope) -> Result<()> {
        let msg = &env.message;
        match msg {
            Message::Campaign(c) => {
                let vote_ok = self.voted_for.is_none() || self.voted_for == Some(env.from);
                let last_term = self.log.last_term();
                let last_index = self.log.last_index();
                let up_to_date = c.last_term > last_term
                    || (c.last_term == last_term && c.last_index >= last_index);
                // Removed nodes never grant votes, and configured voters only
                // grant to candidates in their own voter set. Deny fast
                // without touching hard state (denials persist nothing).
                let candidate_is_voter = self.voter_addrs.contains_key(&env.from);
                let grant = self.is_voter() && candidate_is_voter && vote_ok && up_to_date;
                if grant {
                    self.voted_for = Some(env.from);
                    save_hard_state(self.store.as_ref(), self.term, self.voted_for)?;
                    self.reset_election_timer();
                    self.send(
                        env.from,
                        Message::CampaignResponse(CampaignResponseMessage { vote: true }),
                    );
                } else {
                    self.send(
                        env.from,
                        Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                    );
                }
                Ok(())
            }
            Message::Heartbeat(h) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                if !self.log.has(h.last_index, self.term) {
                    // Divergent or lagging: report no match.
                    self.send(
                        env.from,
                        Message::HeartbeatResponse(HeartbeatResponseMessage {
                            match_index: 0,
                            read_seq: h.read_seq,
                        }),
                    );
                    return Ok(());
                }
                let commit_to = h.commit_index.min(h.last_index);
                if commit_to > self.log.commit_index {
                    self.log.commit(commit_to)?;
                    save_commit(self.store.as_ref(), commit_to, self.term)?;
                }
                self.apply_committed()?;
                self.send(
                    env.from,
                    Message::HeartbeatResponse(HeartbeatResponseMessage {
                        match_index: h.last_index,
                        read_seq: h.read_seq,
                    }),
                );
                Ok(())
            }
            Message::Append(a) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                // BaseIndex 0 is only valid against an uncompacted log. A
                // snapshot-compacted follower must reject it rather than feed
                // Splice an index below its base.
                if a.base_index < self.log.base_index
                    || (a.base_index != 0 && !self.log.has(a.base_index, a.base_term))
                {
                    let mut reject = a.base_index.min(self.log.last_index().saturating_add(1));
                    if a.base_index < self.log.base_index {
                        reject = self.log.base_index.saturating_add(1);
                    }
                    self.send(
                        env.from,
                        Message::AppendResponse(AppendResponseMessage {
                            match_index: 0,
                            reject_index: reject,
                        }),
                    );
                    return Ok(());
                }
                // Terms never exceed the current term.
                for e in &a.entries {
                    if e.term > self.term {
                        return Err(Error::Corruption);
                    }
                }
                let first_index = a.base_index.saturating_add(1);
                let change = self.log.splice(first_index, &a.entries)?;
                if change.changed {
                    // Persist every rewritten entry, not just newly appended
                    // ones: a conflicting suffix inside the old tail must hit
                    // disk too.
                    let base = self.log.base_index;
                    let offset = change
                        .cut_at
                        .checked_sub(base)
                        .and_then(|v| v.checked_sub(1))
                        .ok_or(Error::Corruption)?;
                    let start = usize::try_from(offset).map_err(|_| Error::Corruption)?;
                    let suffix = self.log.entries.get(start..).ok_or(Error::Corruption)?;
                    write_log_entries(self.store.as_ref(), suffix)?;
                    if change.new_last < change.old_last {
                        let from = change.new_last.checked_add(1).ok_or(Error::Overflow)?;
                        delete_log_range(self.store.as_ref(), from, change.old_last)?;
                    }
                }
                self.send(
                    env.from,
                    Message::AppendResponse(AppendResponseMessage {
                        match_index: self.log.last_index(),
                        reject_index: 0,
                    }),
                );
                Ok(())
            }
            Message::Read(r) => {
                // Only the followed leader gets a confirmation.
                let confirm = match &self.role {
                    RoleState::Follower(f) => f.leader != 0 && f.leader == env.from,
                    _ => false,
                };
                if confirm {
                    self.send(
                        env.from,
                        Message::ReadResponse(ReadResponseMessage { seq: r.seq }),
                    );
                }
                Ok(())
            }
            Message::Snapshot(s) => {
                if !self.note_follower_leader(env.from) {
                    return Ok(());
                }
                self.reset_election_timer();
                if s.last_index <= self.log.commit_index {
                    self.send(
                        env.from,
                        Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
                    );
                    return Ok(());
                }
                if s.last_term == 0 || s.last_term > self.term {
                    return Err(Error::Corruption);
                }
                // Validate membership to adopt completely before touching
                // persistence or the state machine.
                let adopt_voters = !s.voters.is_empty() && s.voters_index >= self.voters_index;
                let mut new_voters: HashMap<NodeId, Vec<u8>> = HashMap::new();
                if adopt_voters {
                    for v in &s.voters {
                        if v.id == 0 || v.addr.len() > MAX_CONF_ADDR {
                            return Err(Error::Corruption);
                        }
                        new_voters.entry(v.id).or_insert_with(|| v.addr.clone());
                    }
                }
                let snap = Snapshot {
                    last_index: s.last_index,
                    last_term: s.last_term,
                    data: s.data.clone(),
                    voters: Vec::new(),
                    voters_index: 0,
                };
                save_snapshot(self.store.as_ref(), &snap)?;
                let old_base = self.log.base_index;
                let old_last = self.log.last_index();
                // Reset the in-memory log around the snapshot base. The
                // snapshot discards every old suffix entry, so persisted log
                // rows above the snapshot base must go too: deleting only
                // old_base+1..s.last_index would leave stale rows beyond
                // s.last_index on disk, and a later restart would load them
                // as phantom entries (or fail recovery with Corruption when
                // their terms regress below the snapshot term).
                self.log.entries.clear();
                self.log.base_index = s.last_index;
                self.log.base_term = s.last_term;
                if self.log.commit_index < s.last_index {
                    self.log.commit_index = s.last_index;
                    save_commit(self.store.as_ref(), s.last_index, s.last_term)?;
                }
                let from = old_base.checked_add(1).ok_or(Error::Overflow)?;
                let clear_to = old_last.max(s.last_index);
                delete_log_range(self.store.as_ref(), from, clear_to)?;
                self.sm.install_snapshot(&s.data)?;
                self.applied_index = s.last_index;
                // Adopt the snapshot's membership iff it is live and at least
                // as new as ours.
                if adopt_voters {
                    self.voter_addrs = new_voters;
                    self.rebuild_peers();
                    self.voters_index = s.voters_index;
                    let voters = self.voters();
                    save_voters(self.store.as_ref(), self.voters_index, &voters)?;
                }
                self.metrics.snapshots_installed += 1;
                self.send(
                    env.from,
                    Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
                );
                Ok(())
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            Message::ClientResponse(c) => {
                // Complete only requests we actually forwarded.
                let had = if let RoleState::Follower(f) = &mut self.role {
                    f.forwarded.remove(&c.id).is_some()
                } else {
                    false
                };
                if had {
                    self.complete_client(LOCAL_CLIENT, c.id, c.response.clone());
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Record/verify the current leader from a follower's perspective.
    /// Returns `false` when a different leader in the same term is already
    /// known (competing claim: ignore).
    pub(super) fn note_follower_leader(&mut self, from: NodeId) -> bool {
        let RoleState::Follower(f) = &mut self.role else {
            return false;
        };
        if f.leader != 0 {
            f.leader == from
        } else {
            f.leader = from;
            true
        }
    }
}
