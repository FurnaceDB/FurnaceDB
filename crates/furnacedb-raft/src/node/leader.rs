//! Raft node leader.

use super::*;

impl Node {
    pub(super) fn on_leader_message(&mut self, env: &Envelope) -> Result<()> {
        match &env.message {
            Message::Campaign(_) => {
                // A same-term campaign is not a leadership claim: deny fast.
                self.send(
                    env.from,
                    Message::CampaignResponse(CampaignResponseMessage { vote: false }),
                );
                Ok(())
            }
            Message::Heartbeat(_) | Message::Append(_) | Message::Snapshot(_) => {
                // A competing same-term leader claim: step down, then follow.
                self.step_down_same_term();
                self.on_follower_message(env)
            }
            Message::HeartbeatResponse(h) => {
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        if h.read_seq > prog.read_ack {
                            prog.read_ack = h.read_seq;
                        }
                        if h.match_index > prog.match_index {
                            prog.match_index = h.match_index;
                            if let Some(next) = h.match_index.checked_add(1) {
                                if prog.next_index < next {
                                    prog.next_index = next;
                                }
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_commit()?;
                if !self.is_leader() {
                    return Ok(()); // applied our own removal
                }
                self.advance_reads();
                self.replicate_to(env.from)
            }
            Message::AppendResponse(r) => {
                let last_plus_one = self.log.last_index().checked_add(1).unwrap_or(Index::MAX);
                let mut progressed = false;
                let mut did_reject = false;
                if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        progressed = true;
                        if r.match_index > 0 {
                            if r.match_index > prog.match_index {
                                prog.match_index = r.match_index;
                            }
                            if let Some(next) = r.match_index.checked_add(1) {
                                if prog.next_index < next {
                                    prog.next_index = next;
                                }
                            }
                        } else if r.reject_index > 0 && r.reject_index > prog.match_index {
                            prog.next_index = r.reject_index.min(last_plus_one);
                            did_reject = true;
                        }
                    }
                }
                if !progressed {
                    return Ok(());
                }
                if r.match_index > 0 {
                    self.advance_commit()?;
                    if !self.is_leader() {
                        return Ok(()); // applied our own removal
                    }
                    self.advance_reads();
                    self.replicate_to(env.from)
                } else if did_reject {
                    self.replicate_to(env.from)
                } else {
                    Ok(())
                }
            }
            Message::ReadResponse(r) => {
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        if r.seq > prog.read_ack {
                            prog.read_ack = r.seq;
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_reads();
                Ok(())
            }
            Message::SnapshotResponse(r) => {
                if !r.ok {
                    return Ok(()); // follower retries via heartbeat probes
                }
                let inflight = if let RoleState::Leader(l) = &mut self.role {
                    l.snapshot_inflight.remove(&env.from)
                } else {
                    None
                };
                let Some(inflight) = inflight else {
                    return Ok(());
                };
                let next_index = inflight.last_index.checked_add(1).ok_or(Error::Overflow)?;
                let updated = if let RoleState::Leader(l) = &mut self.role {
                    if let Some(prog) = l.progress.get_mut(&env.from) {
                        prog.match_index = inflight.last_index;
                        prog.next_index = next_index;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !updated {
                    return Ok(());
                }
                self.advance_commit()?;
                if !self.is_leader() {
                    return Ok(()); // applied our own removal
                }
                self.advance_reads();
                self.replicate_to(env.from)
            }
            Message::ClientRequest(c) => self.on_client_request(c.reply_to, c.id, &c.request),
            _ => Ok(()),
        }
    }
}
