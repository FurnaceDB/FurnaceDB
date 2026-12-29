//! Raft node election.

use super::*;

impl Node {
    pub(super) fn rand_below(&mut self, bound: u32) -> u32 {
        if bound == 0 {
            return 0;
        }
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        let v = x.wrapping_mul(2_685_821_657_736_338_717);
        (v % u64::from(bound)) as u32
    }

    pub(super) fn draw_election_timeout(&mut self) -> u32 {
        let span = self
            .config
            .election_timeout_max_ms
            .saturating_sub(self.config.election_timeout_min_ms);
        self.config
            .election_timeout_min_ms
            .saturating_add(self.rand_below(span))
    }

    pub(super) fn reset_election_timer(&mut self) {
        let timeout = self.draw_election_timeout();
        let deadline = self.now_ms.saturating_add(i64::from(timeout));
        match &mut self.role {
            RoleState::Follower(f) => f.election_deadline_ms = deadline,
            RoleState::Candidate(c) => c.election_deadline_ms = deadline,
            RoleState::Leader(_) => {}
        }
    }

    /// Campaign for leadership: bump term, vote self, solicit peer votes.
    pub(super) fn start_election(&mut self) -> Result<()> {
        self.abort_pending();
        self.metrics.elections_started += 1;
        self.term = self.term.checked_add(1).ok_or(Error::Overflow)?;
        self.voted_for = Some(self.id);
        save_hard_state(self.store.as_ref(), self.term, self.voted_for)?;
        let mut votes = HashSet::new();
        votes.insert(self.id);
        self.role = RoleState::Candidate(CandidateState {
            votes,
            election_deadline_ms: 0,
        });
        self.reset_election_timer();
        let last_index = self.log.last_index();
        let last_term = self.log.last_term();
        for p in self.peers.clone() {
            self.send(
                p,
                Message::Campaign(CampaignMessage {
                    last_index,
                    last_term,
                }),
            );
        }
        self.check_election_won()
    }

    pub(super) fn check_election_won(&mut self) -> Result<()> {
        let votes = match &self.role {
            RoleState::Candidate(c) => c.votes.len(),
            _ => return Ok(()),
        };
        // A removed candidate must never win on stale votes.
        if !self.is_voter() {
            return Ok(());
        }
        if votes >= self.majority() {
            return self.become_leader();
        }
        Ok(())
    }

    pub(super) fn become_leader(&mut self) -> Result<()> {
        if !matches!(self.role, RoleState::Candidate(_)) {
            return Err(Error::Corruption);
        }
        self.metrics.elections_won += 1;
        let next = self
            .log
            .last_index()
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        let mut progress = HashMap::new();
        for p in self.peers.clone() {
            progress.insert(
                p,
                PeerProgress {
                    match_index: 0,
                    next_index: next,
                    read_ack: 0,
                },
            );
        }
        self.role = RoleState::Leader(LeaderState {
            progress,
            pending_writes: HashMap::new(),
            pending_reads: Vec::new(),
            snapshot_inflight: HashMap::new(),
            read_seq: 0,
            last_heartbeat_ms: 0,
        });
        // Commit a noop in the new term (§5.4.2) and announce immediately.
        self.append_and_replicate(None)?;
        self.advance_commit()?;
        self.broadcast_heartbeat()?;
        // Just announced: next heartbeat due a full interval from now.
        if let RoleState::Leader(l) = &mut self.role {
            l.last_heartbeat_ms = self.now_ms;
        }
        Ok(())
    }

    pub(super) fn on_candidate_message(&mut self, env: &Envelope) -> Result<()> {
        match &env.message {
            Message::CampaignResponse(r) => {
                if !r.vote {
                    return Ok(());
                }
                // One vote per voter, from the current configuration only.
                if !self.voter_addrs.contains_key(&env.from) {
                    return Ok(());
                }
                let inserted = if let RoleState::Candidate(c) = &mut self.role {
                    c.votes.insert(env.from)
                } else {
                    false
                };
                if !inserted {
                    return Ok(());
                }
                self.check_election_won()
            }
            Message::Campaign(_) => {
                // A same-term campaign changes nothing: deny fast.
                self.send(
                    env.from,
                    Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                );
                Ok(())
            }
            Message::Heartbeat(_) | Message::Append(_) | Message::Snapshot(_) => {
                // Any same-term leader claim ends the candidacy.
                self.step_down_same_term();
                self.on_follower_message(env)
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            _ => Ok(()),
        }
    }
}
