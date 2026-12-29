//! Raft node driver.

use super::*;

impl Node {
    /// Open a node, recovering durable state (term/vote/log/commit/snapshot).
    ///
    /// `peers` must exclude `id`. `now_ms` seeds the initial election
    /// deadline. The backend and state machine stay owned by the caller via
    /// their `Arc`s.
    pub fn open(
        id: NodeId,
        peers: &[NodeId],
        config: Config,
        sm: Arc<dyn StateMachine>,
        store: Arc<dyn KvStore>,
        seed: u64,
        now_ms: i64,
    ) -> Result<Node> {
        if id == 0 || peers.contains(&id) || peers.contains(&0) {
            return Err(Error::InvalidNode);
        }
        config.validate()?;

        // Membership sources, in precedence order:
        // 1. persisted voters (restart after conf changes resumes the current
        //    set);
        // 2. static open args (fresh cluster).
        let persisted_snap = load_snapshot(store.as_ref())?;
        let mut voter_addrs: HashMap<NodeId, Vec<u8>> = HashMap::new();
        let mut init_voters_index: Index = 0;
        let had_persisted_voters = if let Some(vs) = load_voters(store.as_ref())? {
            init_voters_index = vs.voters_index;
            for v in vs.voters {
                voter_addrs.entry(v.id).or_insert(v.addr);
            }
            true
        } else {
            voter_addrs.insert(id, Vec::new());
            for &p in peers {
                voter_addrs.entry(p).or_default();
            }
            false
        };

        let rng = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        let dedup = DedupCache::new(config.dedup_capacity);
        let mut node = Node {
            id,
            peers: Vec::new(),
            voter_addrs,
            voters_index: init_voters_index,
            config,
            term: 0,
            voted_for: None,
            log: RaftLog::new(),
            commit_index: 0,
            applied_index: 0,
            now_ms,
            inbox: Vec::new(),
            outbox: Vec::new(),
            responses: Vec::new(),
            sm,
            store,
            metrics: RaftMetrics::default(),
            dedup,
            rng,
            role: RoleState::Follower(FollowerState::new()),
        };
        node.rebuild_peers();

        // Recover durable state.
        let hs = load_hard_state(node.store.as_ref())?;
        node.term = hs.term;
        node.voted_for = hs.voted_for;
        if let Some(snap) = persisted_snap {
            if snap.last_index == 0 {
                if snap.last_term != 0 {
                    return Err(Error::Corruption);
                }
            } else if snap.last_term == 0 {
                return Err(Error::Corruption);
            }
            if !snap.voters.is_empty() {
                let mut prev: NodeId = 0;
                for v in &snap.voters {
                    if v.id == 0 || (prev != 0 && v.id <= prev) {
                        return Err(Error::Corruption);
                    }
                    prev = v.id;
                }
                if !had_persisted_voters || snap.voters_index > node.voters_index {
                    node.voter_addrs.clear();
                    for v in &snap.voters {
                        node.voter_addrs.insert(v.id, v.addr.clone());
                    }
                    node.voters_index = snap.voters_index;
                    node.rebuild_peers();
                } else if snap.voters_index == node.voters_index && node.voters() != snap.voters {
                    return Err(Error::Corruption);
                }
            }
            node.log.base_index = snap.last_index;
            node.log.base_term = snap.last_term;
        }
        let from = node.log.base_index.checked_add(1).ok_or(Error::Overflow)?;
        let loaded = load_log_entries(node.store.as_ref(), from)?;
        // Validate recovered log invariants before exposing the node.
        let mut expected: Option<Index> = Some(from);
        let mut prev_term = node.log.base_term;
        for e in loaded {
            if expected != Some(e.index) {
                return Err(Error::Corruption);
            }
            e.validate()?;
            if e.term == 0 || e.term < prev_term {
                return Err(Error::Corruption);
            }
            prev_term = e.term;
            expected = e.index.checked_add(1);
            node.log.entries.push(e);
        }
        let commit = load_commit(node.store.as_ref())?;
        let last = node.log.last_index();
        if node.voters_index > last {
            return Err(Error::Corruption);
        }
        if (commit.index == 0) != (commit.term == 0) {
            return Err(Error::Corruption);
        }
        if commit.index > last || commit.index < node.log.base_index {
            return Err(Error::Corruption);
        }
        let recovered_commit = commit.index;
        node.commit_index = recovered_commit;
        // Keep recover-time field and live Log.CommitIndex in sync so reads
        // never observe a gap before the next tick/election.
        node.log.commit_index = recovered_commit;
        let sm_applied = node.sm.get_applied_index();
        if sm_applied < node.log.base_index || sm_applied > recovered_commit {
            return Err(Error::Corruption);
        }
        node.applied_index = sm_applied;
        node.role = RoleState::Follower(FollowerState::new());
        node.reset_election_timer();
        // Replay committed-but-unapplied entries now that log.commit_index is
        // restored.
        node.apply_committed()?;
        Ok(node)
    }

    /// Release the node's internal references (the store and state machine
    /// remain owned by the caller).
    pub fn close(&mut self) {
        self.inbox.clear();
        self.outbox.clear();
        self.responses.clear();
        self.dedup = DedupCache::new(0);
        self.role = RoleState::Follower(FollowerState::new());
    }

    /// Current voter set including self, sorted by ID, as a deep copy.
    pub fn voters(&self) -> Vec<Voter> {
        let mut out: Vec<Voter> = self
            .voter_addrs
            .iter()
            .map(|(&id, addr)| Voter {
                id,
                addr: addr.clone(),
            })
            .collect();
        out.sort_by_key(|v| v.id);
        out
    }

    /// Whether this node is currently a voter.
    pub fn is_voter(&self) -> bool {
        self.voter_addrs.contains_key(&self.id)
    }

    /// Rebuild `peers` (sorted, excludes self) from the membership table.
    pub(super) fn rebuild_peers(&mut self) {
        let mut list: Vec<NodeId> = self
            .voter_addrs
            .keys()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        list.sort_unstable();
        self.peers = list;
    }

    /// Current role.
    pub fn role_tag(&self) -> RoleTag {
        self.role.tag()
    }

    /// Whether this node currently leads.
    pub fn is_leader(&self) -> bool {
        matches!(self.role, RoleState::Leader(_))
    }

    /// Known leader ID, or [`LOCAL_CLIENT`] (0) when unknown.
    pub fn leader_id(&self) -> NodeId {
        match &self.role {
            RoleState::Follower(f) => f.leader,
            RoleState::Leader(_) => self.id,
            RoleState::Candidate(_) => 0,
        }
    }

    /// Voter count of this node's current config. Self counts only while it
    /// is actually a voter.
    pub fn cluster_size(&self) -> usize {
        let mut size = self.peers.len();
        if self.is_voter() {
            size += 1;
        }
        size
    }

    /// Strict majority quorum size for the current config.
    pub fn majority(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    pub(super) fn send(&mut self, to: NodeId, message: Message) {
        self.outbox.push(Envelope {
            from: self.id,
            to,
            term: self.term,
            message,
        });
    }

    /// Move the outbox out for transport; the node starts a fresh one.
    pub fn take_outbox(&mut self) -> Vec<Envelope> {
        std::mem::take(&mut self.outbox)
    }

    /// Move completed client responses out for the harness.
    pub fn take_responses(&mut self) -> Vec<ClientResponse> {
        std::mem::take(&mut self.responses)
    }

    /// Remove and return the first completed response for `id`, leaving other
    /// callers' pending responses queued. Used by linearizable-read helpers so
    /// they do not steal unrelated client traffic.
    pub fn take_response_for(&mut self, id: RequestId) -> Option<ClientResponse> {
        let pos = self.responses.iter().position(|r| r.id == id)?;
        Some(self.responses.remove(pos))
    }

    /// Deliver one remote envelope into the inbox.
    pub fn receive(&mut self, env: Envelope) {
        self.inbox.push(env);
    }

    /// Advance one deterministic step: drain the inbox, then run role timers.
    pub fn tick(&mut self, now_ms: i64) -> Result<()> {
        self.now_ms = now_ms;
        while !self.inbox.is_empty() {
            let env = self.inbox.remove(0);
            self.on_message(&env)?;
        }
        match self.role_tag() {
            RoleTag::Follower => {
                let deadline = match &self.role {
                    RoleState::Follower(f) => f.election_deadline_ms,
                    _ => return Ok(()),
                };
                if now_ms >= deadline {
                    if !self.is_voter() {
                        // Removed nodes never campaign.
                        self.reset_election_timer();
                    } else {
                        return self.start_election();
                    }
                }
            }
            RoleTag::Candidate => {
                let deadline = match &self.role {
                    RoleState::Candidate(c) => c.election_deadline_ms,
                    _ => return Ok(()),
                };
                if now_ms >= deadline {
                    if !self.is_voter() {
                        // Removed mid-candidacy: campaigns would only bump
                        // terms.
                        self.step_down_same_term();
                    } else {
                        return self.start_election();
                    }
                }
            }
            RoleTag::Leader => {
                let interval = i64::from(self.config.heartbeat_interval_ms);
                let last_hb = match &self.role {
                    RoleState::Leader(l) => l.last_heartbeat_ms,
                    _ => return Ok(()),
                };
                if now_ms.saturating_sub(last_hb) >= interval {
                    if let RoleState::Leader(l) = &mut self.role {
                        l.last_heartbeat_ms = now_ms;
                    }
                    self.broadcast_heartbeat()?;
                }
            }
        }
        Ok(())
    }

    /// Dispatch one envelope through term and role rules.
    pub fn on_message(&mut self, env: &Envelope) -> Result<()> {
        // Client traffic is an application-level relay, not a Raft term
        // claim: stale terms must not drop it and higher terms must not
        // depose the receiver.
        let is_client = matches!(
            &env.message,
            Message::ClientRequest(_) | Message::ClientResponse(_)
        );
        if !is_client {
            // Election and leader-claim RPCs are only accepted from members
            // of the current voter configuration. A removed or rogue node
            // must not be able to depose a live leader, overwrite the log,
            // or vote/be counted in a candidate's quorum.
            let from_is_voter = self.voter_addrs.contains_key(&env.from);
            let is_election = matches!(
                &env.message,
                Message::Campaign(_) | Message::CampaignResponse(_)
            );
            let is_leader_claim = matches!(
                &env.message,
                Message::Heartbeat(_) | Message::Append(_) | Message::Snapshot(_)
            );
            if (is_election || is_leader_claim) && env.from != self.id && !from_is_voter {
                return Ok(());
            }
            if env.term < self.term {
                return Ok(()); // stale: drop
            }
            if env.term > self.term {
                self.step_down(env.term)?;
            }
        }
        match self.role_tag() {
            RoleTag::Follower => self.on_follower_message(env),
            RoleTag::Candidate => self.on_candidate_message(env),
            RoleTag::Leader => self.on_leader_message(env),
        }
    }

    /// Step down to a leaderless follower in a newer term, aborting
    /// everything tied to the old term.
    pub(super) fn step_down(&mut self, term: Term) -> Result<()> {
        if term < self.term {
            return Err(Error::Corruption);
        }
        self.term = term;
        self.voted_for = None;
        save_hard_state(self.store.as_ref(), term, None)?;
        self.abort_pending();
        self.reset_to_follower();
        self.reset_election_timer();
        Ok(())
    }

    /// Step down within the same term on a competing leader/candidate claim.
    /// Term and vote are preserved.
    pub(super) fn step_down_same_term(&mut self) {
        self.abort_pending();
        self.reset_to_follower();
        self.reset_election_timer();
    }

    pub(super) fn reset_to_follower(&mut self) {
        self.role = RoleState::Follower(FollowerState::new());
    }

    /// Abort everything tied to the current role/term with client-visible
    /// aborts.
    pub(super) fn abort_pending(&mut self) {
        let work = match &mut self.role {
            RoleState::Follower(f) => {
                let mut ids: Vec<(RequestId, NodeId)> = f
                    .forwarded
                    .iter()
                    .map(|(&id, req)| (id, req.reply_to))
                    .collect();
                ids.sort_unstable_by_key(|&(id, _)| id);
                f.forwarded.clear();
                AbortWork::Follower(ids)
            }
            RoleState::Candidate(_) => AbortWork::None,
            RoleState::Leader(l) => {
                let mut indices: Vec<Index> = l.pending_writes.keys().copied().collect();
                indices.sort_unstable();
                let mut writes = Vec::with_capacity(indices.len());
                for idx in indices {
                    if let Some(pw) = l.pending_writes.remove(&idx) {
                        writes.push(pw);
                    }
                }
                l.pending_writes.clear();
                let reads = std::mem::take(&mut l.pending_reads);
                l.snapshot_inflight.clear();
                AbortWork::Leader(writes, reads)
            }
        };
        match work {
            AbortWork::None => {}
            AbortWork::Follower(ids) => {
                for (id, reply_to) in ids {
                    self.complete_client(reply_to, id, Response::from_error(ClientError::Abort));
                    self.metrics.client_aborts += 1;
                }
            }
            AbortWork::Leader(writes, reads) => {
                for pw in writes {
                    self.complete_client(
                        pw.reply_to,
                        pw.id,
                        Response::from_error(ClientError::Abort),
                    );
                    self.metrics.client_aborts += 1;
                }
                for r in reads {
                    self.complete_client(
                        r.reply_to,
                        r.id,
                        Response::from_error(ClientError::Abort),
                    );
                    self.metrics.client_aborts += 1;
                }
            }
        }
    }
}
