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
                    // Persist every rewritten entry plus tombstones for the
                    // truncated old tail in ONE apply batch, so a crash cannot
                    // expose a half-rewritten log.
                    let base = self.log.base_index;
                    let offset = change
                        .cut_at
                        .checked_sub(base)
                        .and_then(|v| v.checked_sub(1))
                        .ok_or(Error::Corruption)?;
                    let start = usize::try_from(offset).map_err(|_| Error::Corruption)?;
                    let suffix = self.log.entries.get(start..).ok_or(Error::Corruption)?;
                    let delete_from = change.new_last.checked_add(1).ok_or(Error::Overflow)?;
                    replace_log_suffix(self.store.as_ref(), suffix, delete_from, change.old_last)?;
                }
                // Acknowledge only the prefix covered by this RPC, not any
                // pre-existing stale suffix the follower may still hold.
                let matched = a
                    .base_index
                    .checked_add(a.entries.len() as u64)
                    .ok_or(Error::Overflow)?
                    .min(self.log.last_index());
                self.send(
                    env.from,
                    Message::AppendResponse(AppendResponseMessage {
                        match_index: matched,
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
                let old_base = self.log.base_index;
                let old_last = self.log.last_index();
                // Validate/install the opaque state image before changing any
                // Raft metadata; FurnaceStateMachine validates before touching
                // storage and installs all keys atomically.
                self.sm.install_snapshot(&s.data)?;
                let stored_voters: Vec<Voter> = new_voters
                    .iter()
                    .map(|(id, addr)| Voter {
                        id: *id,
                        addr: addr.clone(),
                    })
                    .collect();
                let stored_voters = {
                    let mut v = stored_voters;
                    v.sort_by_key(|v| v.id);
                    v
                };
                let snap = Snapshot {
                    last_index: s.last_index,
                    last_term: s.last_term,
                    data: s.data.clone(),
                    voters: if adopt_voters {
                        stored_voters.clone()
                    } else {
                        Vec::new()
                    },
                    voters_index: if adopt_voters { s.voters_index } else { 0 },
                };
                let commit_update = if self.log.commit_index < s.last_index {
                    Some((s.last_index, s.last_term))
                } else {
                    None
                };
                let delete_from = old_base.checked_add(1).ok_or(Error::Overflow)?;
                let clear_to = old_last.max(s.last_index);
                save_snapshot_state(
                    self.store.as_ref(),
                    &snap,
                    commit_update,
                    if adopt_voters {
                        Some((s.voters_index, &stored_voters))
                    } else {
                        None
                    },
                    Some((delete_from, clear_to)),
                )?;
                // Only mutate in-memory Raft state after both the state image
                // and the metadata batch are durable.
                self.log.entries.clear();
                self.log.base_index = s.last_index;
                self.log.base_term = s.last_term;
                if let Some((index, _)) = commit_update {
                    self.log.commit_index = index;
                }
                self.applied_index = s.last_index;
                if adopt_voters {
                    self.voter_addrs = new_voters;
                    self.rebuild_peers();
                    self.voters_index = s.voters_index;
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
                // Complete only requests we actually forwarded to the current
                // leader; a response from any other node must not inject or
                // terminate local client work.
                let forwarded = match &mut self.role {
                    RoleState::Follower(f) if f.leader != 0 && f.leader == env.from => {
                        f.forwarded.remove(&c.id)
                    }
                    _ => None,
                };
                if let Some(req) = forwarded {
                    self.complete_client(req.reply_to, c.id, c.response.clone());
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
