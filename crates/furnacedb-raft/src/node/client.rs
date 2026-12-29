//! Raft node client.

use super::*;

impl Node {
    pub(super) fn respond(&mut self, reply_to: NodeId, id: RequestId, response: Response) {
        if reply_to == LOCAL_CLIENT || reply_to == self.id {
            self.responses.push(ClientResponse { id, response });
        } else {
            self.send(
                reply_to,
                Message::ClientResponse(ClientResponseMessage {
                    reply_to,
                    id,
                    response,
                }),
            );
        }
    }

    /// Answer a request with `Abort` without touching the dedup cache.
    ///
    /// Used for admission/role rejections before a request owns a slot: the
    /// existing entry (if any) may be another in-flight request or a cached
    /// completed result that retries depend on for idempotency.
    pub(super) fn reject_client(&mut self, reply_to: NodeId, id: RequestId) {
        self.respond(reply_to, id, Response::from_error(ClientError::Abort));
    }

    pub(super) fn dedup_begin(&mut self, id: RequestId) -> Result<DedupOutcome> {
        if let Some(slot) = self.dedup.map.get(&id) {
            self.metrics.requests_deduped += 1;
            if !slot.done {
                return Ok(DedupOutcome::InFlight);
            }
            return Ok(DedupOutcome::Done(slot.response.clone()));
        }
        if self.dedup.map.len() >= self.dedup.capacity {
            let mut victim: Option<(usize, RequestId)> = None;
            for (i, &oid) in self.dedup.order.iter().enumerate() {
                if let Some(slot) = self.dedup.map.get(&oid) {
                    if !slot.done {
                        continue; // never evict a live request
                    }
                    victim = Some((i, oid));
                    break;
                }
            }
            let Some((i, oid)) = victim else {
                // All slots in flight: more concurrent distinct requests than
                // the operator sized for. Loud, never silently double-apply.
                return Err(Error::TooManyPendingRequests);
            };
            self.dedup.map.remove(&oid);
            self.dedup.order.remove(i);
        }
        self.dedup.map.insert(
            id,
            DedupSlot {
                done: false,
                response: Response::default(),
            },
        );
        self.dedup.order.push(id);
        Ok(DedupOutcome::Fresh)
    }

    pub(super) fn dedup_finish(&mut self, id: RequestId, response: Response) {
        if let Some(slot) = self.dedup.map.get_mut(&id) {
            slot.done = true;
            slot.response = response;
        }
    }

    pub(super) fn dedup_cancel(&mut self, id: RequestId) {
        self.dedup.map.remove(&id);
        self.dedup.order.retain(|&oid| oid != id);
    }

    /// Complete one client request: cache the outcome for retries, then
    /// answer this caller. Aborts are never cached.
    pub(super) fn complete_client(&mut self, reply_to: NodeId, id: RequestId, response: Response) {
        if self.dedup.map.contains_key(&id) {
            if response.kind == ResponseKind::Err {
                self.dedup_cancel(id);
            } else {
                self.dedup_finish(id, response.clone());
            }
        }
        self.respond(reply_to, id, response);
    }

    /// Local leader client-write entrypoint. Non-leaders refuse. Deduped by
    /// request ID.
    pub fn propose(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<Index> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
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
        let idx = match self.append_and_replicate(Some(command.to_vec())) {
            Ok(idx) => idx,
            Err(e) => {
                self.dedup_cancel(id);
                return Err(e);
            }
        };
        if let RoleState::Leader(l) = &mut self.role {
            l.pending_writes.insert(idx, PendingWrite { reply_to, id });
        }
        if let Err(e) = self.advance_commit() {
            if let RoleState::Leader(l) = &mut self.role {
                l.pending_writes.remove(&idx);
            }
            self.dedup_cancel(id);
            return Err(e);
        }
        Ok(idx)
    }

    /// Local leader client-read entrypoint (ReadIndex flow).
    pub fn client_read(&mut self, command: &[u8], reply_to: NodeId, id: RequestId) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        match self.dedup_begin(id)? {
            DedupOutcome::Fresh => {}
            DedupOutcome::InFlight => return Err(Error::RequestInFlight),
            DedupOutcome::Done(r) => {
                if r.kind != ResponseKind::Read {
                    return Err(Error::RequestIdReused);
                }
                self.respond(reply_to, id, r);
                return Ok(());
            }
        }
        let next_seq = match &self.role {
            RoleState::Leader(l) => l.read_seq.checked_add(1),
            _ => return Err(Error::NotLeader),
        };
        let seq = if let RoleState::Leader(l) = &mut self.role {
            let Some(next) = next_seq else {
                self.dedup_cancel(id);
                return Err(Error::Overflow);
            };
            l.read_seq = next;
            let seq = l.read_seq;
            l.pending_reads.push(PendingRead {
                seq,
                reply_to,
                id,
                command: command.to_vec(),
            });
            seq
        } else {
            return Err(Error::NotLeader);
        };
        let no_peers = self.peers.is_empty();
        for p in self.peers.clone() {
            self.send(p, Message::Read(ReadMessage { seq }));
        }
        if no_peers {
            self.advance_reads();
        }
        Ok(())
    }

    /// Local client status entrypoint: served immediately by the leader,
    /// deduplicated so a reused request id cannot mix response kinds.
    pub fn client_status(&mut self, reply_to: NodeId, id: RequestId) -> Result<()> {
        if !self.is_leader() {
            return Err(Error::NotLeader);
        }
        match self.dedup_begin(id)? {
            DedupOutcome::Fresh => {}
            DedupOutcome::InFlight => return Err(Error::RequestInFlight),
            DedupOutcome::Done(r) => {
                if r.kind != ResponseKind::Status {
                    return Err(Error::RequestIdReused);
                }
                self.respond(reply_to, id, r);
                return Ok(());
            }
        }
        let status = Status {
            leader: self.id,
            term: self.term,
            commit_index: self.log.commit_index,
            applied_index: self.applied_index,
        };
        self.complete_client(reply_to, id, Response::status(status));
        Ok(())
    }

    /// Route one client request by role: the leader serves it, a follower
    /// with a known leader forwards it (deduped with a forward window),
    /// everyone else aborts.
    pub(super) fn on_client_request(
        &mut self,
        reply_to: NodeId,
        id: RequestId,
        request: &Request,
    ) -> Result<()> {
        match self.role_tag() {
            RoleTag::Leader => self.serve_client_request(reply_to, id, request),
            RoleTag::Candidate => {
                self.reject_client(reply_to, id);
                Ok(())
            }
            RoleTag::Follower => {
                let leader = match &self.role {
                    RoleState::Follower(f) => f.leader,
                    _ => 0,
                };
                if leader == 0 {
                    self.reject_client(reply_to, id);
                    return Ok(());
                }
                // Relay, not a cache: a retry inside the forward window is
                // presumed in flight and dropped; after the window it is
                // forwarded again.
                let window = i64::from(self.config.client_timeout_ms);
                let within_window = match &mut self.role {
                    RoleState::Follower(f) => match f.forwarded.get(&id) {
                        Some(req) if self.now_ms.saturating_sub(req.sent_ms) < window => true,
                        Some(_) => {
                            // Expired forward: allow a fresh attempt under the
                            // same request id (leader dedup still applies).
                            f.forwarded.remove(&id);
                            false
                        }
                        None => false,
                    },
                    _ => false,
                };
                if within_window {
                    self.metrics.requests_deduped += 1;
                    return Ok(());
                }
                let duped = request.clone();
                self.send(
                    leader,
                    Message::ClientRequest(ClientRequestMessage {
                        reply_to: self.id,
                        id,
                        request: duped,
                    }),
                );
                if let RoleState::Follower(f) = &mut self.role {
                    f.forwarded.insert(
                        id,
                        ForwardedRequest {
                            sent_ms: self.now_ms,
                            reply_to,
                        },
                    );
                }
                Ok(())
            }
        }
    }

    /// Local (in-process/TCP client port) entrypoint: behaves exactly like a
    /// request received over the network from `LOCAL_CLIENT`.
    pub fn local_client_request(&mut self, id: RequestId, request: &Request) -> Result<()> {
        self.on_client_request(LOCAL_CLIENT, id, request)
    }

    /// Fail a locally-injected request client-visibly (pump-side delivery
    /// failure) without disturbing an existing dedup slot.
    pub fn abort_client(&mut self, id: RequestId) {
        self.reject_client(LOCAL_CLIENT, id);
    }

    pub(super) fn serve_client_request(
        &mut self,
        reply_to: NodeId,
        id: RequestId,
        request: &Request,
    ) -> Result<()> {
        match request.kind {
            RequestKind::Write => match self.propose(&request.command, reply_to, id) {
                Ok(_) => Ok(()),
                Err(e) if is_client_admission_error(&e) => {
                    self.reject_client(reply_to, id);
                    Ok(())
                }
                Err(e) => Err(e),
            },
            RequestKind::Read => match self.client_read(&request.command, reply_to, id) {
                Ok(()) => Ok(()),
                Err(e) if is_client_admission_error(&e) => {
                    self.reject_client(reply_to, id);
                    Ok(())
                }
                Err(e) => Err(e),
            },
            RequestKind::Status => match self.client_status(reply_to, id) {
                Ok(()) => Ok(()),
                Err(e) if is_client_admission_error(&e) => {
                    self.reject_client(reply_to, id);
                    Ok(())
                }
                Err(e) => Err(e),
            },
        }
    }
}

fn is_client_admission_error(err: &Error) -> bool {
    matches!(
        err,
        Error::RequestInFlight
            | Error::RequestIdReused
            | Error::CommandTooLarge
            | Error::ReservedCommand
            | Error::TooManyPendingRequests
    )
}
