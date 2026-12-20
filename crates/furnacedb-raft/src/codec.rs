//! Raft wire codec (v1 envelopes + chunked transfer frames).
//!
//! 对应 Zig: `src/raft/raft_codec.zig`；对应 Go: `raft/raft_codec.go`。
//!
//! Wire format v1 (all integers little-endian; lengths are uvarints):
//!
//! ```text
//! envelope := version:u8(=2) from:u64 to:u64 term:u64 message
//! message  := tag:u8 body
//! ```
//!
//! Tags 1..=12 mirror the [`Message`] variants in declaration order; scalars
//! are fixed `u64`, blobs are uvarint length + bytes, enums are single bytes.
//! Unknown version/tag/kind fails closed with [`Error::Corruption`]; trailing
//! bytes after one envelope are also corruption because framing is the
//! transport's job.
//!
//! Oversize envelopes are split into chunk frames ([`chunk_encode`] /
//! [`Assembler`]) under a 17-byte header (`tag u8 ++ total u64 LE ++ offset
//! u64 LE`). [`CHUNK_TAG`] (`0xFF`) can never start a v1 envelope (those start
//! with [`WIRE_VERSION`] == 2), so the receiver peeks one byte to route without
//! a format bump.

use furnacedb_kv::util::{append_uvarint, decode_uvarint};

use crate::message::{
    AppendMessage, AppendResponseMessage, CampaignMessage, CampaignResponseMessage, ClientError,
    ClientRequestMessage, ClientResponseMessage, Envelope, HeartbeatMessage,
    HeartbeatResponseMessage, Message, ReadMessage, ReadResponseMessage, Request, RequestKind,
    Response, ResponseKind, SnapshotMessage, SnapshotResponseMessage, Status,
};
use crate::types::{ConfChange, Entry, Error, Result, Voter, MAX_CONF_ADDR};

/// Envelope version byte written and required by v1 frames.
pub const WIRE_VERSION: u8 = 2;
/// Transport frame cap (64 MiB). Larger envelopes travel as chunk frames.
pub const MAX_FRAME_BYTES: usize = 64 << 20;
/// Leading byte of a chunked-transfer frame.
pub const CHUNK_TAG: u8 = 0xFF;
/// Payload size of each chunk frame emitted by the sender (the final chunk
/// may be shorter).
pub const CHUNK_BYTES: usize = 1 << 20;
/// Fixed chunk header size: tag u8 + total u64 LE + offset u64 LE.
pub const CHUNK_HEADER_LEN: usize = 1 + 8 + 8;
/// Fail-closed cap on one reassembled transfer.
pub const MAX_REASSEMBLY_BYTES: u64 = 1 << 30;

/// Absurd append batch cap mirroring the Zig codec.
const MAX_APPEND_ENTRIES_PER_MESSAGE: u64 = 1 << 20;
/// Membership sanity bound for wire voter lists.
const MAX_WIRE_VOTERS: u64 = 4096;

/// Split an encoded envelope into chunk frames of at most `chunk_size`
/// payload bytes (clamped to >= 1).
///
/// Empty input is rejected with [`Error::Corruption`] (matching the Zig
/// assertion without panicking).
pub fn chunk_encode(data: &[u8], chunk_size: usize) -> Result<Vec<Vec<u8>>> {
    if data.is_empty() {
        return Err(Error::Corruption);
    }
    let step = chunk_size.max(1);
    let total = data.len() as u64;
    let mut out = Vec::with_capacity(data.len().div_ceil(step));
    let mut off = 0usize;
    while off < data.len() {
        let l = (data.len() - off).min(step);
        let mut f = Vec::with_capacity(CHUNK_HEADER_LEN + l);
        f.push(CHUNK_TAG);
        f.extend_from_slice(&total.to_le_bytes());
        f.extend_from_slice(&(off as u64).to_le_bytes());
        f.extend_from_slice(&data[off..off + l]);
        out.push(f);
        off += l;
    }
    Ok(out)
}

/// CamelCase alias for [`chunk_encode`] matching older API mentions.
pub fn chunk_encode_frames(data: &[u8], chunk_size: usize) -> Result<Vec<Vec<u8>>> {
    chunk_encode(data, chunk_size)
}

/// Incremental reassembly state for one chunked transfer.
///
/// A reader owns one `Assembler`; frames of one transfer arrive back-to-back.
#[derive(Debug, Default, Clone)]
pub struct Assembler {
    total: u64,
    buf: Vec<u8>,
    received: usize,
    active: bool,
}

impl Assembler {
    /// Creates an idle assembler.
    pub fn new() -> Self {
        Self::default()
    }

    /// Aborts any in-progress transfer (idempotent).
    pub fn reset(&mut self) {
        self.total = 0;
        self.buf.clear();
        self.buf.shrink_to_fit();
        self.received = 0;
        self.active = false;
    }

    fn abort(&mut self) {
        self.reset();
    }

    /// Consumes one chunk frame.
    ///
    /// Returns `Ok(None)` while the transfer is still in progress and
    /// `Ok(Some(envelope))` exactly once when the final chunk arrives. Any
    /// violation (bad tag, gap, overlap, size lie, over-cap) fails closed with
    /// [`Error::Corruption`]; in-progress violations abort the transfer so the
    /// sender retries the snapshot at Raft level.
    pub fn feed(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>> {
        if frame.len() < CHUNK_HEADER_LEN + 1 || frame[0] != CHUNK_TAG {
            return Err(Error::Corruption);
        }
        let total = u64::from_le_bytes([
            frame[1], frame[2], frame[3], frame[4], frame[5], frame[6], frame[7], frame[8],
        ]);
        let offset = u64::from_le_bytes([
            frame[9], frame[10], frame[11], frame[12], frame[13], frame[14], frame[15], frame[16],
        ]);
        let payload = &frame[CHUNK_HEADER_LEN..];
        if total == 0 || total > MAX_REASSEMBLY_BYTES {
            self.abort();
            return Err(Error::Corruption);
        }
        if !self.active {
            if offset != 0 {
                return Err(Error::Corruption);
            }
            // Grow lazily as chunks arrive so a hostile header claiming a
            // huge (but in-cap) total cannot force a giant allocation before
            // the payload actually shows up.
            self.buf = Vec::new();
            self.buf.reserve(total.min(64 * 1024) as usize);
            self.total = total;
            self.received = 0;
            self.active = true;
        }
        if total != self.total {
            self.abort();
            return Err(Error::Corruption);
        }
        if offset != self.received as u64 {
            self.abort();
            return Err(Error::Corruption);
        }
        if payload.len() as u64 > total - offset {
            self.abort();
            return Err(Error::Corruption);
        }
        self.buf.extend_from_slice(payload);
        self.received += payload.len();
        if self.received as u64 == self.total {
            let done = std::mem::take(&mut self.buf);
            self.total = 0;
            self.received = 0;
            self.active = false;
            return Ok(Some(done));
        }
        Ok(None)
    }
}

/// Bounds-checked cursor over one envelope buffer.
struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn u8(&mut self) -> Result<u8> {
        if self.pos >= self.buf.len() {
            return Err(Error::Corruption);
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn u64(&mut self) -> Result<u64> {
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

    fn uvarint(&mut self) -> Result<u64> {
        let (v, n) = decode_varint(&self.buf[self.pos..])?;
        self.pos += n;
        Ok(v)
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let l = self.uvarint()?;
        let s = checked_slice_uint(self.buf, self.pos, l)?;
        self.pos += s.len();
        Ok(s.to_vec())
    }
}

/// Maps kv varint failures to the raft error vocabulary (truncated vs
/// overflow preserved, anything else corruption).
fn decode_varint(buf: &[u8]) -> Result<(u64, usize)> {
    match decode_uvarint(buf) {
        Ok(v) => Ok(v),
        Err(furnacedb_kv::Error::Truncated) => Err(Error::Truncated),
        Err(furnacedb_kv::Error::Overflow) => Err(Error::Overflow),
        Err(_) => Err(Error::Corruption),
    }
}

fn checked_slice_uint(data: &[u8], pos: usize, length: u64) -> Result<&[u8]> {
    if pos > data.len() || length > (data.len() - pos) as u64 {
        return Err(Error::Corruption);
    }
    let n = length as usize;
    Ok(&data[pos..pos + n])
}

fn wire_put_u64(dst: &mut Vec<u8>, v: u64) {
    dst.extend_from_slice(&v.to_le_bytes());
}

fn wire_put_bytes(dst: &mut Vec<u8>, b: &[u8]) {
    append_uvarint(dst, b.len() as u64);
    dst.extend_from_slice(b);
}

/// Encodes a voter list: count uvarint ++ per voter `{id u64 LE, addrlen
/// uvarint, addr}`. Strict both ways (empty addrs allowed for in-process
/// membership; id 0 and oversized addrs fail closed).
fn encode_voters_wire(dst: &mut Vec<u8>, voters: &[Voter]) -> Result<()> {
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

fn decode_voters_wire(r: &mut WireReader<'_>) -> Result<Vec<Voter>> {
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

fn encode_entry_wire(dst: &mut Vec<u8>, e: &Entry) -> Result<()> {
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

fn decode_entry_wire(r: &mut WireReader<'_>) -> Result<Entry> {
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

fn encode_request_wire(dst: &mut Vec<u8>, q: &Request) -> Result<()> {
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

fn decode_request_wire(r: &mut WireReader<'_>) -> Result<Request> {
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

fn encode_response_wire(dst: &mut Vec<u8>, resp: &Response) -> Result<()> {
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

fn decode_response_wire(r: &mut WireReader<'_>) -> Result<Response> {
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

fn encode_message_wire(dst: &mut Vec<u8>, m: &Message) -> Result<()> {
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

fn decode_message_wire(r: &mut WireReader<'_>) -> Result<Message> {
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

/// Encodes one envelope into owned wire bytes.
///
/// Returns [`Error::Corruption`] for invalid entries/conf changes/voters.
pub fn encode_envelope(env: &Envelope) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    out.push(WIRE_VERSION);
    wire_put_u64(&mut out, env.from);
    wire_put_u64(&mut out, env.to);
    wire_put_u64(&mut out, env.term);
    encode_message_wire(&mut out, &env.message)?;
    Ok(out)
}

/// Decodes exactly one envelope from `buf`.
///
/// Trailing bytes after one envelope are corruption, as is any unknown
/// version/tag/kind; truncated fixed fields fail with [`Error::Corruption`]
/// and truncated varints with [`Error::Truncated`]/[`Error::Overflow`].
pub fn decode_envelope(buf: &[u8]) -> Result<Envelope> {
    let mut r = WireReader::new(buf);
    let version = r.u8().map_err(|_| Error::Corruption)?;
    if version != WIRE_VERSION {
        return Err(Error::Corruption);
    }
    let from = r.u64()?;
    let to = r.u64()?;
    let term = r.u64()?;
    let message = decode_message_wire(&mut r)?;
    if r.pos != buf.len() {
        return Err(Error::Corruption);
    }
    Ok(Envelope {
        from,
        to,
        term,
        message,
    })
}

/// Convenience alias for [`encode_envelope`].
pub fn encode(env: &Envelope) -> Result<Vec<u8>> {
    encode_envelope(env)
}

/// Convenience alias for [`decode_envelope`].
pub fn decode(buf: &[u8]) -> Result<Envelope> {
    decode_envelope(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ConfOp;

    fn codec_roundtrip(env: Envelope) -> Envelope {
        let back = decode_envelope(&encode(&env).expect("encode")).expect("decode");
        assert_eq!(back.from, env.from);
        assert_eq!(back.to, env.to);
        assert_eq!(back.term, env.term);
        assert_eq!(
            std::mem::discriminant(&back.message),
            std::mem::discriminant(&env.message)
        );
        back
    }

    fn empty_status() -> Status {
        Status {
            leader: 0,
            term: 0,
            commit_index: 0,
            applied_index: 0,
        }
    }

    fn empty_response(kind: ResponseKind, err: ClientError) -> Response {
        Response {
            kind,
            data: Vec::new(),
            status: empty_status(),
            err,
        }
    }

    #[test]
    fn chunk_frames_reassemble_byte_exact() {
        let mut snap = vec![0u8; 9000];
        for (i, b) in snap.iter_mut().enumerate() {
            *b = (i * 31 % 251) as u8;
        }
        let env = Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 5,
                last_term: 3,
                data: snap.clone(),
                voters: vec![],
                voters_index: 5,
            }),
        };
        let encoded = encode(&env).expect("encode");
        let frames = chunk_encode(&encoded, 1000).expect("chunk");
        assert!(frames.len() > 2);
        let mut reasm = Assembler::new();
        for f in &frames[..frames.len() - 1] {
            assert!(reasm.feed(f).expect("feed").is_none());
        }
        let whole = reasm
            .feed(&frames[frames.len() - 1])
            .expect("final")
            .expect("completed");
        assert_eq!(whole, encoded);
        let back = decode_envelope(&whole).expect("decode reassembled");
        match back.message {
            Message::Snapshot(s) => {
                assert_eq!(s.data, snap);
            }
            _ => panic!("want snapshot"),
        }

        // Gap / overlap / size lie all fail closed.
        let mut bad = Assembler::new();
        assert_eq!(bad.feed(&frames[1]), Err(Error::Corruption));
        let mut overlap = Assembler::new();
        assert!(overlap.feed(&frames[0]).expect("first").is_none());
        assert_eq!(overlap.feed(&frames[0]), Err(Error::Corruption));
        // After abort the assembler can start a fresh transfer cleanly.
        assert!(overlap.feed(&frames[0]).expect("restart").is_none());

        let mut lie = frames[0].clone();
        lie[1] += 1;
        let mut lie_asm = Assembler::new();
        assert!(lie_asm.feed(&frames[0]).expect("lie setup").is_none());
        assert_eq!(lie_asm.feed(&lie), Err(Error::Corruption));

        assert_eq!(reasm.feed(&[CHUNK_TAG]), Err(Error::Corruption));
        let mut over = Assembler::new();
        let mut over_frame = vec![0u8; CHUNK_HEADER_LEN + 1];
        over_frame[0] = CHUNK_TAG;
        over_frame[1] = 1;
        over_frame[8] = 0x40; // total = 1<<30 + 1
        assert_eq!(over.feed(&over_frame), Err(Error::Corruption));
        assert_eq!(chunk_encode(&[], 10), Err(Error::Corruption));
    }

    #[test]
    fn chunk_frame_golden_header() {
        let frames = chunk_encode(b"abcdefghij", 4).expect("chunk");
        assert_eq!(frames.len(), 3);
        let mut want_first = vec![CHUNK_TAG];
        want_first.extend_from_slice(&[10, 0, 0, 0, 0, 0, 0, 0]);
        want_first.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        want_first.extend_from_slice(b"abcd");
        assert_eq!(frames[0], want_first);
        let want_last = vec![CHUNK_TAG, 10, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(&frames[2][..CHUNK_HEADER_LEN], &want_last[..]);
        assert_eq!(&frames[2][CHUNK_HEADER_LEN..], b"ij");
    }

    #[test]
    fn codec_roundtrips_every_variant() {
        let entries = vec![
            Entry {
                index: 1,
                term: 1,
                command: Some(b"a".to_vec()),
                conf: None,
            },
            Entry {
                index: 2,
                term: 1,
                command: None,
                conf: None,
            },
        ];
        let envs = vec![
            Envelope {
                from: 1,
                to: 2,
                term: 3,
                message: Message::Campaign(CampaignMessage {
                    last_index: 9,
                    last_term: 2,
                }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 3,
                message: Message::CampaignResponse(CampaignResponseMessage { vote: true }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 3,
                message: Message::CampaignResponse(CampaignResponseMessage { vote: false }),
            },
            Envelope {
                from: 1,
                to: 2,
                term: 4,
                message: Message::Heartbeat(HeartbeatMessage {
                    last_index: 9,
                    commit_index: 7,
                    read_seq: 42,
                }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 4,
                message: Message::HeartbeatResponse(HeartbeatResponseMessage {
                    match_index: 9,
                    read_seq: 42,
                }),
            },
            Envelope {
                from: 1,
                to: 2,
                term: 4,
                message: Message::Append(AppendMessage {
                    base_index: 7,
                    base_term: 4,
                    entries,
                }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 4,
                message: Message::AppendResponse(AppendResponseMessage {
                    match_index: 9,
                    reject_index: 0,
                }),
            },
            Envelope {
                from: 1,
                to: 2,
                term: 4,
                message: Message::Read(ReadMessage { seq: 11 }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 4,
                message: Message::ReadResponse(ReadResponseMessage { seq: 11 }),
            },
            Envelope {
                from: 1,
                to: 2,
                term: 4,
                message: Message::Snapshot(SnapshotMessage {
                    last_index: 5,
                    last_term: 3,
                    data: b"snap-image".to_vec(),
                    voters: vec![],
                    voters_index: 5,
                }),
            },
            Envelope {
                from: 2,
                to: 1,
                term: 4,
                message: Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
            },
            Envelope {
                from: 0,
                to: 1,
                term: 4,
                message: Message::ClientRequest(ClientRequestMessage {
                    reply_to: 0,
                    id: 77,
                    request: Request {
                        kind: RequestKind::Write,
                        command: b"op-bytes".to_vec(),
                    },
                }),
            },
            Envelope {
                from: 1,
                to: 0,
                term: 4,
                message: Message::ClientResponse(ClientResponseMessage {
                    reply_to: 0,
                    id: 77,
                    response: Response {
                        kind: ResponseKind::Err,
                        data: Vec::new(),
                        status: empty_status(),
                        err: ClientError::NotLeader,
                    },
                }),
            },
        ];
        for env in envs {
            let back = codec_roundtrip(env.clone());
            assert_eq!(back, env);
        }

        let st = Envelope {
            from: 1,
            to: 0,
            term: 4,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 78,
                response: Response {
                    kind: ResponseKind::Status,
                    data: Vec::new(),
                    status: Status {
                        leader: 1,
                        term: 4,
                        commit_index: 9,
                        applied_index: 9,
                    },
                    err: ClientError::Abort,
                },
            }),
        };
        assert_eq!(codec_roundtrip(st.clone()), st);
        let rd = Envelope {
            from: 0,
            to: 1,
            term: 4,
            message: Message::ClientRequest(ClientRequestMessage {
                reply_to: 0,
                id: 79,
                request: Request {
                    kind: RequestKind::Status,
                    command: Vec::new(),
                },
            }),
        };
        assert_eq!(codec_roundtrip(rd.clone()), rd);
        let read_req = Envelope {
            from: 0,
            to: 1,
            term: 4,
            message: Message::ClientRequest(ClientRequestMessage {
                reply_to: 2,
                id: 80,
                request: Request {
                    kind: RequestKind::Read,
                    command: b"get-k".to_vec(),
                },
            }),
        };
        assert_eq!(codec_roundtrip(read_req.clone()), read_req);
        let read_resp = Envelope {
            from: 1,
            to: 0,
            term: 4,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 80,
                response: Response {
                    kind: ResponseKind::Read,
                    data: vec![1, 2, 3],
                    status: empty_status(),
                    err: ClientError::Abort,
                },
            }),
        };
        assert_eq!(codec_roundtrip(read_resp.clone()), read_resp);
        let write_resp = Envelope {
            from: 0,
            to: 1,
            term: 4,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 81,
                response: Response {
                    kind: ResponseKind::Write,
                    data: vec![9, 0, 0, 0, 0, 0, 0, 0],
                    status: empty_status(),
                    err: ClientError::Abort,
                },
            }),
        };
        assert_eq!(codec_roundtrip(write_resp.clone()), write_resp);
        let abort_resp = Envelope {
            from: 0,
            to: 1,
            term: 4,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 82,
                response: empty_response(ResponseKind::Err, ClientError::Abort),
            }),
        };
        assert_eq!(codec_roundtrip(abort_resp.clone()), abort_resp);

        // Membership-change entries and non-empty voter lists.
        let conf_env = Envelope {
            from: 1,
            to: 2,
            term: 5,
            message: Message::Append(AppendMessage {
                base_index: 3,
                base_term: 2,
                entries: vec![
                    Entry {
                        index: 4,
                        term: 2,
                        command: None,
                        conf: Some(ConfChange {
                            op: ConfOp::Add,
                            node: 4,
                            addr: b"127.0.0.1:9004".to_vec(),
                        }),
                    },
                    Entry {
                        index: 5,
                        term: 2,
                        command: Some(vec![]),
                        conf: None,
                    },
                ],
            }),
        };
        let back = codec_roundtrip(conf_env.clone());
        assert_eq!(back, conf_env);
        let back = codec_roundtrip(conf_env);
        if let Message::Append(a) = &back.message {
            assert_eq!(a.entries[1].command, Some(Vec::new()));
            assert!(a.entries[0].conf.is_some());
            assert!(a.entries[0].command.is_none());
        } else {
            panic!("want append");
        }

        let voter_env = Envelope {
            from: 2,
            to: 1,
            term: 6,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 12,
                last_term: 6,
                data: b"state".to_vec(),
                voters: vec![
                    Voter {
                        id: 1,
                        addr: vec![],
                    },
                    Voter {
                        id: 2,
                        addr: b"10.0.0.2:9002".to_vec(),
                    },
                ],
                voters_index: 9,
            }),
        };
        assert_eq!(codec_roundtrip(voter_env.clone()), voter_env);
    }

    #[test]
    fn codec_wire_bytes_golden() {
        let env = Envelope {
            from: 1,
            to: 2,
            term: 3,
            message: Message::Campaign(CampaignMessage {
                last_index: 9,
                last_term: 2,
            }),
        };
        let got = encode(&env).expect("encode");
        let want = hex_bytes(
            "020100000000000000020000000000000003000000000000000109000000000000000200000000000000",
        );
        assert_eq!(got, want);

        let append_env = Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Append(AppendMessage {
                base_index: 3,
                base_term: 2,
                entries: vec![Entry {
                    index: 4,
                    term: 2,
                    command: Some(b"a".to_vec()),
                    conf: None,
                }],
            }),
        };
        let got = encode(&append_env).expect("encode append");
        let want = hex_bytes(
            "0201000000000000000200000000000000040000000000000005030000000000000002000000000000000104000000000000000200000000000000010161",
        );
        assert_eq!(got, want);
    }

    fn hex_bytes(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
            .collect()
    }

    fn raw_header(from: u64, to: u64, term: u64) -> Vec<u8> {
        let mut raw = vec![WIRE_VERSION];
        raw.extend_from_slice(&from.to_le_bytes());
        raw.extend_from_slice(&to.to_le_bytes());
        raw.extend_from_slice(&term.to_le_bytes());
        raw
    }

    #[test]
    fn codec_rejects_hostile_inputs() {
        let env = Envelope {
            from: 1,
            to: 2,
            term: 9,
            message: Message::Append(AppendMessage {
                base_index: 3,
                base_term: 2,
                entries: vec![Entry {
                    index: 4,
                    term: 2,
                    command: Some(b"payload-123".to_vec()),
                    conf: None,
                }],
            }),
        };
        let encoded = encode(&env).expect("encode");
        for cut in 0..encoded.len() {
            assert!(
                decode_envelope(&encoded[..cut]).is_err(),
                "strict prefix {cut} decoded"
            );
        }
        let mut tainted = encoded.clone();
        tainted[0] = 99;
        assert_eq!(decode_envelope(&tainted), Err(Error::Corruption));
        let mut trailing = encoded.clone();
        trailing.push(0xAA);
        assert_eq!(decode_envelope(&trailing), Err(Error::Corruption));
        assert_eq!(decode_envelope(&[1, 2, 3]), Err(Error::Corruption));
        assert_eq!(decode_envelope(&[]), Err(Error::Corruption));

        let mut bad_tag = encoded.clone();
        bad_tag[25] = 0;
        assert_eq!(decode_envelope(&bad_tag), Err(Error::Corruption));
        bad_tag[25] = 13;
        assert_eq!(decode_envelope(&bad_tag), Err(Error::Corruption));

        let mut bad_has = encoded.clone();
        bad_has[59] = 3;
        assert_eq!(decode_envelope(&bad_has), Err(Error::Corruption));

        let mut raw = raw_header(1, 2, 1);
        raw.push(5);
        raw.extend_from_slice(&0u64.to_le_bytes());
        raw.extend_from_slice(&0u64.to_le_bytes());
        append_uvarint(&mut raw, MAX_APPEND_ENTRIES_PER_MESSAGE + 1);
        assert_eq!(decode_envelope(&raw), Err(Error::Corruption));

        let mut raw = raw_header(1, 2, 1);
        raw.push(5);
        raw.extend_from_slice(&0u64.to_le_bytes());
        raw.extend_from_slice(&0u64.to_le_bytes());
        append_uvarint(&mut raw, 1_000_000);
        assert_eq!(decode_envelope(&raw), Err(Error::Corruption));

        let req_env = Envelope {
            from: 0,
            to: 1,
            term: 1,
            message: Message::ClientRequest(ClientRequestMessage {
                reply_to: 0,
                id: 5,
                request: Request {
                    kind: RequestKind::Write,
                    command: b"x".to_vec(),
                },
            }),
        };
        let req_bytes = encode(&req_env).expect("encode request");
        let mut bad_kind = req_bytes.clone();
        bad_kind[25 + 1 + 8 + 8] = 9;
        assert_eq!(decode_envelope(&bad_kind), Err(Error::Corruption));

        let resp_env = Envelope {
            from: 1,
            to: 0,
            term: 1,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 5,
                response: empty_response(ResponseKind::Err, ClientError::Abort),
            }),
        };
        let resp_bytes = encode(&resp_env).expect("encode response");
        let mut bad_resp = resp_bytes.clone();
        bad_resp[25 + 1 + 8 + 8 + 1] = 7;
        assert_eq!(decode_envelope(&bad_resp), Err(Error::Corruption));
        let mut bad_resp_tag = resp_bytes;
        bad_resp_tag[25 + 1 + 8 + 8] = 9;
        assert_eq!(decode_envelope(&bad_resp_tag), Err(Error::Corruption));

        let mut vs = raw_header(1, 2, 1);
        vs.push(9);
        vs.extend_from_slice(&1u64.to_le_bytes());
        vs.extend_from_slice(&1u64.to_le_bytes());
        wire_put_bytes(&mut vs, &[]);
        append_uvarint(&mut vs, MAX_WIRE_VOTERS + 1);
        assert_eq!(decode_envelope(&vs), Err(Error::Corruption));

        // Invalid arms/values on encode fail loudly, never panic.
        let both = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: Some(ConfChange {
                        op: ConfOp::Add,
                        node: 2,
                        addr: b"a".to_vec(),
                    }),
                }],
            }),
        };
        assert_eq!(encode(&both), Err(Error::Corruption));
        let bad_conf = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Append(AppendMessage {
                base_index: 0,
                base_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    command: None,
                    conf: Some(ConfChange {
                        op: ConfOp::Add,
                        node: 0,
                        addr: b"a".to_vec(),
                    }),
                }],
            }),
        };
        assert_eq!(encode(&bad_conf), Err(Error::Corruption));
        let bad_voter = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 0,
                last_term: 0,
                data: Vec::new(),
                voters: vec![Voter {
                    id: 0,
                    addr: b"a".to_vec(),
                }],
                voters_index: 0,
            }),
        };
        assert_eq!(encode(&bad_voter), Err(Error::Corruption));
        let big_voter = Envelope {
            from: 1,
            to: 2,
            term: 1,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 0,
                last_term: 0,
                data: Vec::new(),
                voters: vec![Voter {
                    id: 1,
                    addr: vec![0u8; MAX_CONF_ADDR + 1],
                }],
                voters_index: 0,
            }),
        };
        assert_eq!(encode(&big_voter), Err(Error::Corruption));

        // ConfChange payload strictness.
        assert_eq!(
            decode_conf_change_payload(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            Err(Error::Corruption)
        );
        let mut cf = encode_conf_change(&ConfChange {
            op: ConfOp::Add,
            node: 2,
            addr: b"addr".to_vec(),
        })
        .expect("conf");
        cf.push(0);
        assert_eq!(decode_conf_change_payload(&cf), Err(Error::Corruption));
    }
}
