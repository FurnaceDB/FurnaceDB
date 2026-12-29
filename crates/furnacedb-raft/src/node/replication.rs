//! Raft node replication.

use super::*;

impl Node {
    /// Append one entry at the current term, persist it, and eagerly push it
    /// to every peer. `None` is the leader-election noop; `Some` is a client
    /// command subject to admission control.
    pub(super) fn append_and_replicate(&mut self, command: Option<Vec<u8>>) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        if let Some(cmd) = &command {
            if cmd.len() > self.config.max_command_bytes {
                return Err(Error::CommandTooLarge);
            }
            if cmd.first() == Some(&RESERVED_CMD_BYTE) {
                return Err(Error::ReservedCommand);
            }
        }
        let idx = self.log.append(self.term, command)?;
        let stored = self.log.get(idx).cloned().ok_or(Error::Corruption)?;
        write_log_entry(self.store.as_ref(), &stored)?;
        for p in self.peers.clone() {
            self.replicate_to(p)?;
        }
        // Deliberately does NOT advance the commit index: callers register
        // pending client state first.
        Ok(idx)
    }

    pub(super) fn broadcast_heartbeat(&mut self) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::Corruption);
        }
        if !(self.log.last_term() == self.term || self.log.last_index() == self.log.base_index) {
            return Err(Error::Corruption);
        }
        self.metrics.heartbeats_sent += self.peers.len() as u64;
        let last_index = self.log.last_index();
        let commit_index = self.log.commit_index;
        let read_seq = match &self.role {
            RoleState::Leader(l) => l.read_seq,
            _ => 0,
        };
        for p in self.peers.clone() {
            self.send(
                p,
                Message::Heartbeat(HeartbeatMessage {
                    last_index,
                    commit_index,
                    read_seq,
                }),
            );
        }
        Ok(())
    }

    /// Push entries (or a snapshot) toward one peer's `next_index`.
    pub(super) fn replicate_to(&mut self, peer: NodeId) -> Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let last_idx = self.log.last_index();
        let last_plus_one = last_idx.checked_add(1).ok_or(Error::Overflow)?;
        let (mut next_idx, match_idx) = match &self.role {
            RoleState::Leader(l) => match l.progress.get(&peer) {
                Some(p) => (p.next_index, p.match_index),
                None => return Ok(()),
            },
            _ => return Ok(()),
        };
        // Cap stale tracking at log end + 1.
        if next_idx > last_plus_one {
            next_idx = last_plus_one;
            if let RoleState::Leader(l) = &mut self.role {
                if let Some(p) = l.progress.get_mut(&peer) {
                    p.next_index = next_idx;
                }
            }
        }
        let caught_up = next_idx == last_plus_one && match_idx == last_idx;
        if caught_up {
            return Ok(());
        }
        if next_idx <= self.log.base_index {
            // Retry stale inflight snapshots: the marker only clears on a
            // response, so a dropped image would otherwise wedge this peer
            // forever. A live transfer is left alone.
            if let RoleState::Leader(l) = &self.role {
                if let Some(inflight) = l.snapshot_inflight.get(&peer) {
                    if self.now_ms.saturating_sub(inflight.sent_ms)
                        < i64::from(self.config.snapshot_retry_ms)
                    {
                        return Ok(());
                    }
                }
            }
            let snap = load_snapshot(self.store.as_ref())?.ok_or(Error::Corruption)?;
            if let RoleState::Leader(l) = &mut self.role {
                l.snapshot_inflight.insert(
                    peer,
                    SnapshotInflight {
                        last_index: snap.last_index,
                        sent_ms: self.now_ms,
                    },
                );
            }
            let data = snap.data.clone();
            let (send_voters, send_voters_index) = if !snap.voters.is_empty() {
                (snap.voters.clone(), snap.voters_index)
            } else {
                (self.voters(), self.voters_index)
            };
            self.send(
                peer,
                Message::Snapshot(SnapshotMessage {
                    last_index: snap.last_index,
                    last_term: snap.last_term,
                    data,
                    voters: send_voters,
                    voters_index: send_voters_index,
                }),
            );
            self.metrics.snapshots_sent += 1;
            return Ok(());
        }
        let base_idx = next_idx.checked_sub(1).ok_or(Error::Corruption)?;
        let base_term = if base_idx == 0 {
            0
        } else if base_idx == self.log.base_index {
            self.log.base_term
        } else {
            self.log.get(base_idx).ok_or(Error::Corruption)?.term
        };
        let max_entries =
            u64::try_from(self.config.max_append_entries).map_err(|_| Error::Overflow)?;
        let end = match next_idx.checked_add(max_entries) {
            Some(v) if v < last_plus_one => v,
            _ => last_plus_one,
        };
        let mut entries = Vec::new();
        // Byte budget alongside the count cap: estimated as payload + fixed
        // per-entry overhead. The first entry always ships even over budget.
        const ENTRY_OVERHEAD: u64 = 64;
        let mut budgeted: u64 = 0;
        let mut idx = next_idx;
        while idx < end {
            let e = self.log.get(idx).ok_or(Error::Corruption)?;
            let mut e_size = ENTRY_OVERHEAD;
            if let Some(cmd) = &e.command {
                e_size = e_size.saturating_add(cmd.len() as u64);
            }
            if idx > next_idx
                && budgeted.saturating_add(e_size) > self.config.max_append_bytes as u64
            {
                break;
            }
            budgeted = budgeted.saturating_add(e_size);
            entries.push(e.clone());
            idx = idx.checked_add(1).ok_or(Error::Overflow)?;
        }
        self.send(
            peer,
            Message::Append(AppendMessage {
                base_index: base_idx,
                base_term,
                entries,
            }),
        );
        self.metrics.appends_sent += 1;
        // Optimistic bump to what was ACTUALLY sent; regresses on reject.
        if let RoleState::Leader(l) = &mut self.role {
            if let Some(p) = l.progress.get_mut(&peer) {
                p.next_index = idx;
            }
        }
        Ok(())
    }

    /// Advance commit to the majority median (current-term only).
    pub(super) fn advance_commit(&mut self) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::Corruption);
        }
        let mut matches: Vec<Index> = Vec::new();
        matches.push(self.log.last_index());
        if let RoleState::Leader(l) = &self.role {
            matches.reserve(l.progress.len());
            for p in l.progress.values() {
                matches.push(p.match_index);
            }
        }
        matches.sort_unstable();
        // Lower median: present on a majority (upper median over-commits on
        // even cluster sizes).
        let median_pos = matches.len().saturating_sub(1) / 2;
        let median = matches.get(median_pos).copied().unwrap_or(0);
        if median > self.log.commit_index {
            let Some(e) = self.log.get(median) else {
                return Ok(());
            };
            if e.term != self.term {
                return Ok(()); // §5.4.2: only current-term entries
            }
            self.log.commit(median)?;
            save_commit(self.store.as_ref(), median, self.term)?;
        }
        self.apply_committed()
    }

    /// Apply newly committed entries in order, completing client writes.
    pub(super) fn apply_committed(&mut self) -> Result<()> {
        while self.applied_index < self.log.commit_index {
            let next = self.applied_index.checked_add(1).ok_or(Error::Overflow)?;
            let Some(e) = self.log.get(next).cloned() else {
                break; // compacted away; snapshot covers it
            };
            if let Some(conf) = e.conf.clone() {
                e.validate()?;
                // Fetch pending write BEFORE applying: a leader that removes
                // itself steps down inside apply_conf_change.
                let own = if let RoleState::Leader(l) = &mut self.role {
                    l.pending_writes.remove(&next)
                } else {
                    None
                };
                if let Err(err) = self.apply_conf_change(next, &conf) {
                    // Persistence failed before membership mutated; restore the
                    // pending client write so a retry can complete it.
                    if let Some(pw) = own {
                        if let RoleState::Leader(l) = &mut self.role {
                            l.pending_writes.insert(next, pw);
                        }
                    }
                    return Err(err);
                }
                self.applied_index = next;
                self.metrics.entries_applied += 1;
                if let Some(pw) = own {
                    let out = next.to_le_bytes().to_vec();
                    self.complete_client(pw.reply_to, pw.id, Response::write(out));
                }
                continue;
            }
            match self.sm.apply(&e) {
                Err(err) => {
                    // Deterministic machines must not fail; a failure still
                    // counts as applied (toydb) and aborts the client.
                    eprintln!("raft: state machine apply failed at index {next}: {err}");
                    self.applied_index = next;
                    self.metrics.entries_applied += 1;
                    let pw = if let RoleState::Leader(l) = &mut self.role {
                        l.pending_writes.remove(&next)
                    } else {
                        None
                    };
                    if let Some(pw) = pw {
                        self.complete_client(
                            pw.reply_to,
                            pw.id,
                            Response::from_error(ClientError::Abort),
                        );
                    }
                    continue;
                }
                Ok(res) => {
                    self.applied_index = next;
                    self.metrics.entries_applied += 1;
                    let pw = if let RoleState::Leader(l) = &mut self.role {
                        l.pending_writes.remove(&next)
                    } else {
                        None
                    };
                    if let Some(pw) = pw {
                        self.complete_client(pw.reply_to, pw.id, Response::write(res));
                    }
                }
            }
        }
        self.maybe_snapshot()
    }

    /// Confirm queued reads whose sequence reached a quorum (ReadIndex).
    pub(super) fn advance_reads(&mut self) {
        if !self.is_leader() {
            return;
        }
        let quorum = {
            let mut acks: Vec<ReadSequence> = Vec::new();
            if let RoleState::Leader(l) = &self.role {
                acks.reserve(l.progress.len() + 1);
                acks.push(l.read_seq); // leader counts itself
                for p in l.progress.values() {
                    acks.push(p.read_ack);
                }
            } else {
                return;
            }
            acks.sort_unstable();
            let pos = acks.len().saturating_sub(1) / 2;
            acks.get(pos).copied().unwrap_or(0)
        };
        let pending = if let RoleState::Leader(l) = &mut self.role {
            std::mem::take(&mut l.pending_reads)
        } else {
            return;
        };
        let mut kept = Vec::new();
        for r in pending {
            if r.seq > quorum {
                kept.push(r);
                continue;
            }
            // Only serve when a committed entry from the current term is
            // applied. If commit_index is the compacted snapshot base, use
            // base_term; never fall back to self.term (a fresh leader must
            // commit its own noop before serving ReadIndex reads).
            let commit_term = if self.log.commit_index == self.log.base_index {
                self.log.base_term
            } else {
                self.log
                    .get(self.log.commit_index)
                    .map(|e| e.term)
                    .unwrap_or(0)
            };
            if commit_term != self.term || self.applied_index < self.log.commit_index {
                kept.push(r);
                continue;
            }
            match self.sm.read(&r.command) {
                Err(err) => {
                    eprintln!("raft: state machine read failed: {err}");
                    self.complete_client(
                        r.reply_to,
                        r.id,
                        Response::from_error(ClientError::Abort),
                    );
                }
                Ok(out) => {
                    self.complete_client(r.reply_to, r.id, Response::read(out));
                    self.metrics.reads_served += 1;
                }
            }
        }
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_reads = kept;
        }
    }
}
