//! Wire primitives and message/voter/entry record codecs.

use super::*;
use crate::message::{
    AppendMessage, AppendResponseMessage, CampaignMessage, CampaignResponseMessage, ClientError,
    ClientRequestMessage, ClientResponseMessage, HeartbeatMessage, HeartbeatResponseMessage,
    Message, ReadMessage, ReadResponseMessage, Request, RequestKind, Response, ResponseKind,
    SnapshotMessage, SnapshotResponseMessage, Status,
};
use crate::types::{ConfChange, Entry, Error, Result, Voter, MAX_CONF_ADDR};
use furnacedb_kv::util::{append_uvarint, decode_uvarint};

pub(super) struct WireReader<'a> {
    pub(super) buf: &'a [u8],
    pub(super) pos: usize,
}

impl<'a> WireReader<'a> {
    pub(super) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(super) fn u8(&mut self) -> Result<u8> {
        if self.pos >= self.buf.len() {
            return Err(Error::Corruption);
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    pub(super) fn u64(&mut self) -> Result<u64> {
        if self.pos + 8 > self.buf.len() {
            return Err(Error::Corruption);
        }
        let bytes: [u8; 8] = self.buf[self.pos..self.pos + 8]
            .try_into()
            .map_err(|_| Error::Corruption)?;
        let v = u64::from_le_bytes(bytes);
        self.pos += 8;
        Ok(v)
    }

    pub(super) fn uvarint(&mut self) -> Result<u64> {
        let (v, n) = decode_varint(&self.buf[self.pos..])?;
        self.pos += n;
        Ok(v)
    }

    pub(super) fn bytes(&mut self) -> Result<Vec<u8>> {
        let l = self.uvarint()?;
        let s = checked_slice_uint(self.buf, self.pos, l)?;
        self.pos += s.len();
        Ok(s.to_vec())
    }
}

/// Maps kv varint failures to the raft error vocabulary (truncated vs
/// overflow preserved, anything else corruption).
pub(super) fn decode_varint(buf: &[u8]) -> Result<(u64, usize)> {
    match decode_uvarint(buf) {
        Ok(v) => Ok(v),
        Err(furnacedb_kv::Error::Truncated) => Err(Error::Truncated),
        Err(furnacedb_kv::Error::Overflow) => Err(Error::Overflow),
        Err(_) => Err(Error::Corruption),
    }
}

pub(super) fn checked_slice_uint(data: &[u8], pos: usize, length: u64) -> Result<&[u8]> {
    if pos > data.len() || length > (data.len() - pos) as u64 {
        return Err(Error::Corruption);
    }
    let n = length as usize;
    Ok(&data[pos..pos + n])
}

pub(super) fn wire_put_u64(dst: &mut Vec<u8>, v: u64) {
    dst.extend_from_slice(&v.to_le_bytes());
}

pub(super) fn wire_put_bytes(dst: &mut Vec<u8>, b: &[u8]) {
    append_uvarint(dst, b.len() as u64);
    dst.extend_from_slice(b);
}

/// Encodes a voter list: count uvarint ++ per voter `{id u64 LE, addrlen
/// uvarint, addr}`. Strict both ways (empty addrs allowed for in-process
/// membership; id 0 and oversized addrs fail closed).
pub(super) fn encode_voters_wire(dst: &mut Vec<u8>, voters: &[Voter]) -> Result<()> {
    append_uvarint(dst, voters.len() as u64);
    for v in voters {
        if v.id == 0 || v.addr.len() > MAX_CONF_ADDR {
            return Err(Error::Corruption);
        }
        wire_put_u64(dst, v.id);
        wire_put_bytes(dst, &v.addr);
    }
    Ok(())
}

pub(super) fn decode_voters_wire(r: &mut WireReader<'_>) -> Result<Vec<Voter>> {
    let n_val = r.uvarint()?;
    if n_val > MAX_WIRE_VOTERS {
        return Err(Error::Corruption);
    }
    let n = n_val as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let id = r.u64()?;
        if id == 0 {
            return Err(Error::Corruption);
        }
        let addr = r.bytes()?;
        if addr.len() > MAX_CONF_ADDR {
            return Err(Error::Corruption);
        }
        out.push(Voter { id, addr });
    }
    Ok(out)
}

/// Encodes a conf change payload (shared by wire has=2 and persisted rows):
/// `op u8 ++ node u64 LE ++ addrlen uvarint ++ addr`.
pub fn encode_conf_change(cf: &ConfChange) -> Result<Vec<u8>> {
    cf.encode()
}

/// Decodes and validates one [`ConfChange`] payload from `buf`.
pub fn decode_conf_change_payload(buf: &[u8]) -> Result<ConfChange> {
    ConfChange::decode(buf)
}

pub(super) fn encode_entry_wire(dst: &mut Vec<u8>, e: &Entry) -> Result<()> {
    wire_put_u64(dst, e.index);
    wire_put_u64(dst, e.term);
    match (&e.conf, &e.command) {
        (Some(_conf), Some(_)) => Err(Error::Corruption),
        (Some(conf), None) => {
            dst.push(2);
            let payload = encode_conf_change(conf)?;
            wire_put_bytes(dst, &payload);
            Ok(())
        }
        (None, Some(cmd)) => {
            dst.push(1);
            wire_put_bytes(dst, cmd);
            Ok(())
        }
        (None, None) => {
            dst.push(0);
            Ok(())
        }
    }
}

pub(super) fn decode_entry_wire(r: &mut WireReader<'_>) -> Result<Entry> {
    let index = r.u64()?;
    let term = r.u64()?;
    let has = r.u8()?;
    match has {
        0 => Ok(Entry {
            index,
            term,
            command: None,
            conf: None,
        }),
        1 => {
            let cmd = r.bytes()?;
            Ok(Entry {
                index,
                term,
                command: Some(cmd),
                conf: None,
            })
        }
        2 => {
            let payload = r.bytes()?;
            let cf = ConfChange::decode(&payload)?;
            Ok(Entry {
                index,
                term,
                command: None,
                conf: Some(cf),
            })
        }
        _ => Err(Error::Corruption),
    }
}

pub(super) fn encode_request_wire(dst: &mut Vec<u8>, q: &Request) -> Result<()> {
    match q.kind {
        RequestKind::Read => {
            dst.push(0);
            wire_put_bytes(dst, &q.command);
            Ok(())
        }
        RequestKind::Write => {
            dst.push(1);
            wire_put_bytes(dst, &q.command);
            Ok(())
        }
        RequestKind::Status => {
            dst.push(2);
            Ok(())
        }
    }
}

pub(super) fn decode_request_wire(r: &mut WireReader<'_>) -> Result<Request> {
    let tag = r.u8()?;
    match tag {
        0 => {
            let command = r.bytes()?;
            Ok(Request {
                kind: RequestKind::Read,
                command,
            })
        }
        1 => {
            let command = r.bytes()?;
            Ok(Request {
                kind: RequestKind::Write,
                command,
            })
        }
        2 => Ok(Request {
            kind: RequestKind::Status,
            command: Vec::new(),
        }),
        _ => Err(Error::Corruption),
    }
}

pub(super) fn encode_response_wire(dst: &mut Vec<u8>, resp: &Response) -> Result<()> {
    match resp.kind {
        ResponseKind::Read => {
            dst.push(0);
            wire_put_bytes(dst, &resp.data);
            Ok(())
        }
        ResponseKind::Write => {
            dst.push(1);
            wire_put_bytes(dst, &resp.data);
            Ok(())
        }
        ResponseKind::Status => {
            dst.push(2);
            wire_put_u64(dst, resp.status.leader);
            wire_put_u64(dst, resp.status.term);
            wire_put_u64(dst, resp.status.commit_index);
            wire_put_u64(dst, resp.status.applied_index);
            Ok(())
        }
        ResponseKind::Err => {
            dst.push(3);
            match resp.err {
                ClientError::Abort => dst.push(0),
                ClientError::NotLeader => dst.push(1),
            }
            Ok(())
        }
    }
}

pub(super) fn decode_response_wire(r: &mut WireReader<'_>) -> Result<Response> {
    let tag = r.u8()?;
    match tag {
        0 => {
            let data = r.bytes()?;
            Ok(Response {
                kind: ResponseKind::Read,
                data,
                status: Status::default(),
                err: ClientError::Abort,
            })
        }
        1 => {
            let data = r.bytes()?;
            Ok(Response {
                kind: ResponseKind::Write,
                data,
                status: Status::default(),
                err: ClientError::Abort,
            })
        }
        2 => {
            let leader = r.u64()?;
            let term = r.u64()?;
            let commit_index = r.u64()?;
            let applied_index = r.u64()?;
            Ok(Response {
                kind: ResponseKind::Status,
                data: Vec::new(),
                status: Status {
                    leader,
                    term,
                    commit_index,
                    applied_index,
                },
                err: ClientError::Abort,
            })
        }
        3 => {
            let code = r.u8()?;
            let ce = match code {
                0 => ClientError::Abort,
                1 => ClientError::NotLeader,
                _ => return Err(Error::Corruption),
            };
            Ok(Response {
                kind: ResponseKind::Err,
                data: Vec::new(),
                status: Status::default(),
                err: ce,
            })
        }
        _ => Err(Error::Corruption),
    }
}

pub(super) fn encode_message_wire(dst: &mut Vec<u8>, m: &Message) -> Result<()> {
    match m {
        Message::Campaign(c) => {
            dst.push(1);
            wire_put_u64(dst, c.last_index);
            wire_put_u64(dst, c.last_term);
        }
        Message::CampaignResponse(c) => {
            dst.push(2);
            dst.push(u8::from(c.vote));
        }
        Message::Heartbeat(h) => {
            dst.push(3);
            wire_put_u64(dst, h.last_index);
            wire_put_u64(dst, h.commit_index);
            wire_put_u64(dst, h.read_seq);
        }
        Message::HeartbeatResponse(h) => {
            dst.push(4);
            wire_put_u64(dst, h.match_index);
            wire_put_u64(dst, h.read_seq);
        }
        Message::Append(a) => {
            dst.push(5);
            wire_put_u64(dst, a.base_index);
            wire_put_u64(dst, a.base_term);
            append_uvarint(dst, a.entries.len() as u64);
            for e in &a.entries {
                encode_entry_wire(dst, e)?;
            }
        }
        Message::AppendResponse(a) => {
            dst.push(6);
            wire_put_u64(dst, a.match_index);
            wire_put_u64(dst, a.reject_index);
        }
        Message::Read(m) => {
            dst.push(7);
            wire_put_u64(dst, m.seq);
        }
        Message::ReadResponse(m) => {
            dst.push(8);
            wire_put_u64(dst, m.seq);
        }
        Message::Snapshot(s) => {
            dst.push(9);
            wire_put_u64(dst, s.last_index);
            wire_put_u64(dst, s.last_term);
            wire_put_bytes(dst, &s.data);
            encode_voters_wire(dst, &s.voters)?;
            wire_put_u64(dst, s.voters_index);
        }
        Message::SnapshotResponse(s) => {
            dst.push(10);
            dst.push(u8::from(s.ok));
        }
        Message::ClientRequest(c) => {
            dst.push(11);
            wire_put_u64(dst, c.reply_to);
            wire_put_u64(dst, c.id);
            encode_request_wire(dst, &c.request)?;
        }
        Message::ClientResponse(c) => {
            dst.push(12);
            wire_put_u64(dst, c.reply_to);
            wire_put_u64(dst, c.id);
            encode_response_wire(dst, &c.response)?;
        }
    }
    Ok(())
}

pub(super) fn decode_message_wire(r: &mut WireReader<'_>) -> Result<Message> {
    let tag = r.u8()?;
    match tag {
        1 => {
            let last_index = r.u64()?;
            let last_term = r.u64()?;
            Ok(Message::Campaign(CampaignMessage {
                last_index,
                last_term,
            }))
        }
        2 => {
            let vote = r.u8()?;
            Ok(Message::CampaignResponse(CampaignResponseMessage {
                vote: vote != 0,
            }))
        }
        3 => {
            let last_index = r.u64()?;
            let commit_index = r.u64()?;
            let read_seq = r.u64()?;
            Ok(Message::Heartbeat(HeartbeatMessage {
                last_index,
                commit_index,
                read_seq,
            }))
        }
        4 => {
            let match_index = r.u64()?;
            let read_seq = r.u64()?;
            Ok(Message::HeartbeatResponse(HeartbeatResponseMessage {
                match_index,
                read_seq,
            }))
        }
        5 => {
            let base_index = r.u64()?;
            let base_term = r.u64()?;
            let n = r.uvarint()?;
            if n > MAX_APPEND_ENTRIES_PER_MESSAGE {
                return Err(Error::Corruption);
            }
            // Each entry is at least 17 bytes (index u64 + term u64 + has u8).
            // Reject impossible counts before allocating a huge slice.
            if n > ((r.buf.len() - r.pos) / 17) as u64 {
                return Err(Error::Corruption);
            }
            let mut entries = Vec::with_capacity(n as usize);
            for _ in 0..n {
                entries.push(decode_entry_wire(r)?);
            }
            Ok(Message::Append(AppendMessage {
                base_index,
                base_term,
                entries,
            }))
        }
        6 => {
            let match_index = r.u64()?;
            let reject_index = r.u64()?;
            Ok(Message::AppendResponse(AppendResponseMessage {
                match_index,
                reject_index,
            }))
        }
        7 => {
            let seq = r.u64()?;
            Ok(Message::Read(ReadMessage { seq }))
        }
        8 => {
            let seq = r.u64()?;
            Ok(Message::ReadResponse(ReadResponseMessage { seq }))
        }
        9 => {
            let last_index = r.u64()?;
            let last_term = r.u64()?;
            let data = r.bytes()?;
            let voters = decode_voters_wire(r)?;
            let voters_index = r.u64()?;
            Ok(Message::Snapshot(SnapshotMessage {
                last_index,
                last_term,
                data,
                voters,
                voters_index,
            }))
        }
        10 => {
            let ok = r.u8()?;
            Ok(Message::SnapshotResponse(SnapshotResponseMessage {
                ok: ok != 0,
            }))
        }
        11 => {
            let reply_to = r.u64()?;
            let id = r.u64()?;
            let request = decode_request_wire(r)?;
            Ok(Message::ClientRequest(ClientRequestMessage {
                reply_to,
                id,
                request,
            }))
        }
        12 => {
            let reply_to = r.u64()?;
            let id = r.u64()?;
            let response = decode_response_wire(r)?;
            Ok(Message::ClientResponse(ClientResponseMessage {
                reply_to,
                id,
                response,
            }))
        }
        _ => Err(Error::Corruption),
    }
}
