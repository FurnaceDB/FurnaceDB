//! Client-port wire framing and parsing helpers.

use super::*;

/// Pure exponential dial backoff schedule: 100ms base, doubled per
/// consecutive failure, capped at 5s.
pub fn dial_backoff_ms(fails: u32) -> u64 {
    let shift = fails.min(6);
    let v = DIAL_BASE_MS << shift;
    if v > DIAL_CAP_MS {
        DIAL_CAP_MS
    } else {
        v
    }
}

/// Applies full jitter: uniform-ish in `[0, dial_backoff_ms(fails)]` using
/// the caller-supplied random word.
pub fn dial_sleep_ms(fails: u32, rand: u64) -> u64 {
    let cap = dial_backoff_ms(fails);
    rand % (cap + 1)
}

/// Client-port request operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientKind {
    /// Linearizable read (or follower forward).
    Read,
    /// Replicated write.
    Write,
    /// Leader status snapshot.
    Status,
}

impl ClientKind {
    /// Wire byte for this request kind.
    pub fn to_u8(self) -> u8 {
        match self {
            ClientKind::Read => 0,
            ClientKind::Write => 1,
            ClientKind::Status => 2,
        }
    }

    /// Parses a wire kind byte (strict: values > 2 are rejected).
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(ClientKind::Read),
            1 => Some(ClientKind::Write),
            2 => Some(ClientKind::Status),
            _ => None,
        }
    }
}

/// One-byte error code in a client response frame body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrCode {
    /// Retry with the same id.
    Abort,
    /// No known leader.
    NotLeader,
    /// Malformed/duplicate/unsupported request.
    Invalid,
}

impl ErrCode {
    /// Wire byte for this error code.
    pub fn to_u8(self) -> u8 {
        match self {
            ErrCode::Abort => ERR_CODE_ABORT,
            ErrCode::NotLeader => ERR_CODE_NOT_LEADER,
            ErrCode::Invalid => ERR_CODE_INVALID,
        }
    }
}

pub(super) fn write_all(stream: &TcpStream, mut b: &[u8]) -> io::Result<()> {
    while !b.is_empty() {
        let mut s = stream;
        let n = s.write(b)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "raft: short write",
            ));
        }
        b = &b[n..];
    }
    Ok(())
}

pub(super) fn read_exact(stream: &TcpStream, buf: &mut [u8]) -> io::Result<()> {
    let mut s = stream;
    s.read_exact(buf)
}

/// Reads one exact u32 LE length-prefixed frame. Zero/oversize lengths fail
/// closed.
pub(super) fn read_frame(stream: &TcpStream) -> io::Result<Vec<u8>> {
    let mut lb = [0u8; 4];
    read_exact(stream, &mut lb)?;
    let length = u32::from_le_bytes(lb) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft: corruption",
        ));
    }
    // Grow the buffer only as bytes actually arrive so a peer that sends a
    // large header then stalls cannot force an immediate multi-MiB allocation.
    let mut out = Vec::with_capacity(length.min(64 * 1024));
    let mut remaining = length;
    let mut chunk = [0u8; 64 * 1024];
    while remaining > 0 {
        let n = remaining.min(chunk.len());
        read_exact(stream, &mut chunk[..n])?;
        out.extend_from_slice(&chunk[..n]);
        remaining -= n;
    }
    Ok(out)
}

/// Writes one exact u32 LE length-prefixed frame (best effort; any error
/// drops the message/connection).
pub(super) fn write_frame(stream: &TcpStream, payload: &[u8]) -> io::Result<()> {
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft: corruption",
        ));
    }
    let lb = (payload.len() as u32).to_le_bytes();
    write_all(stream, &lb)?;
    write_all(stream, payload)
}

/// Builds one client request frame:
/// `tag(0xC1) | id u64LE | kind(1) | len u32LE | body`.
pub fn client_request_frame(id: u64, kind: ClientKind, body: &[u8]) -> Result<Vec<u8>> {
    client_request_frame_with_kind(id, kind.to_u8(), body)
}

pub(super) fn client_request_frame_with_kind(id: u64, kind: u8, body: &[u8]) -> Result<Vec<u8>> {
    if ClientKind::from_u8(kind).is_none() {
        return Err(Error::Corruption);
    }
    if body.len() > MAX_FRAME_BYTES - CLIENT_HEADER_LEN {
        return Err(Error::Corruption);
    }
    let mut out = Vec::with_capacity(CLIENT_HEADER_LEN + body.len());
    out.push(CLIENT_REQ_TAG);
    out.extend_from_slice(&id.to_le_bytes());
    out.push(kind);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

/// Parsed view over a client request frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientRequestView<'a> {
    /// Request id.
    pub id: u64,
    /// Request kind.
    pub kind: ClientKind,
    /// Borrowed request body.
    pub body: &'a [u8],
}

/// Parses one client request frame (strict length/tag/kind checks).
pub fn parse_client_request(frame: &[u8]) -> Option<ClientRequestView<'_>> {
    if frame.len() < CLIENT_HEADER_LEN || frame[0] != CLIENT_REQ_TAG {
        return None;
    }
    let id = u64::from_le_bytes(frame[1..9].try_into().ok()?);
    let kind = ClientKind::from_u8(frame[9])?;
    let blen = u32::from_le_bytes(frame[10..14].try_into().ok()?) as usize;
    if blen != frame.len() - CLIENT_HEADER_LEN {
        return None;
    }
    Some(ClientRequestView {
        id,
        kind,
        body: &frame[CLIENT_HEADER_LEN..],
    })
}

/// Builds one client response frame:
/// `tag(0xC2) | id u64LE | result(1) | len u32LE | body`.
pub fn client_response_frame(id: u64, result: u8, body: &[u8]) -> Result<Vec<u8>> {
    if body.len() > MAX_FRAME_BYTES - CLIENT_HEADER_LEN {
        return Err(Error::Corruption);
    }
    let mut out = Vec::with_capacity(CLIENT_HEADER_LEN + body.len());
    out.push(CLIENT_RESP_TAG);
    out.extend_from_slice(&id.to_le_bytes());
    out.push(result);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

/// Parsed view over a client response frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientResponseView<'a> {
    /// Request id.
    pub id: u64,
    /// Result code (0 ok, 1 error).
    pub result: u8,
    /// Borrowed response body.
    pub body: &'a [u8],
}

/// Parses one client response frame (strict length/tag/result checks).
pub fn parse_client_response(frame: &[u8]) -> Option<ClientResponseView<'_>> {
    if frame.len() < CLIENT_HEADER_LEN || frame[0] != CLIENT_RESP_TAG {
        return None;
    }
    let id = u64::from_le_bytes(frame[1..9].try_into().ok()?);
    let result = frame[9];
    if result > 1 {
        return None;
    }
    let blen = u32::from_le_bytes(frame[10..14].try_into().ok()?) as usize;
    if blen != frame.len() - CLIENT_HEADER_LEN {
        return None;
    }
    Some(ClientResponseView {
        id,
        result,
        body: &frame[CLIENT_HEADER_LEN..],
    })
}

/// Parses a conf-change dial address: `host:port` with the last colon
/// separating a decimal port from an IPv4 dotted or unbracketed IPv6 host
/// literal.
///
/// Anything else is rejected with [`Error::InvalidPeerAddr`] and counted at
/// membership sync time.
pub fn parse_peer_addr(text: &str) -> Result<String> {
    let ci = match text.rfind(':') {
        Some(i) if i > 0 && i + 1 < text.len() => i,
        _ => return Err(Error::InvalidPeerAddr),
    };
    let port_str = &text[ci + 1..];
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::InvalidPeerAddr);
    }
    let port: u16 = port_str.parse().map_err(|_| Error::InvalidPeerAddr)?;
    let host = &text[..ci];
    host.parse::<std::net::IpAddr>()
        .map_err(|_| Error::InvalidPeerAddr)?;
    if host.contains(':') {
        Ok(format!("[{host}]:{port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

pub(super) fn encode_client_response(id: u64, resp: &Response) -> Result<Vec<u8>> {
    match resp.kind {
        ResponseKind::Read | ResponseKind::Write => client_response_frame(id, 0, &resp.data),
        ResponseKind::Status => {
            let mut body = [0u8; 32];
            body[0..8].copy_from_slice(&resp.status.leader.to_le_bytes());
            body[8..16].copy_from_slice(&resp.status.term.to_le_bytes());
            body[16..24].copy_from_slice(&resp.status.commit_index.to_le_bytes());
            body[24..32].copy_from_slice(&resp.status.applied_index.to_le_bytes());
            client_response_frame(id, 0, &body)
        }
        ResponseKind::Err => {
            let code = match resp.err {
                ClientError::Abort => ErrCode::Abort,
                ClientError::NotLeader => ErrCode::NotLeader,
            };
            client_response_frame(id, 1, &[code.to_u8()])
        }
    }
}

pub(super) fn decode_client_response(
    kind: ClientKind,
    f: ClientResponseView<'_>,
) -> Result<Response> {
    let zero_status = Status {
        leader: 0,
        term: 0,
        commit_index: 0,
        applied_index: 0,
    };
    if f.result == 1 {
        if f.body.len() != 1 {
            return Err(Error::Corruption);
        }
        let err = match f.body[0] {
            ERR_CODE_ABORT => ClientError::Abort,
            ERR_CODE_NOT_LEADER => ClientError::NotLeader,
            ERR_CODE_INVALID => return Err(Error::RequestIdReused),
            _ => return Err(Error::Corruption),
        };
        return Ok(Response {
            kind: ResponseKind::Err,
            data: Vec::new(),
            status: zero_status,
            err,
        });
    }
    if f.result != 0 {
        return Err(Error::Corruption);
    }
    match kind {
        ClientKind::Read => Ok(Response {
            kind: ResponseKind::Read,
            data: f.body.to_vec(),
            status: zero_status,
            err: ClientError::Abort,
        }),
        ClientKind::Write => Ok(Response {
            kind: ResponseKind::Write,
            data: f.body.to_vec(),
            status: zero_status,
            err: ClientError::Abort,
        }),
        ClientKind::Status => {
            if f.body.len() != 32 {
                return Err(Error::Corruption);
            }
            let leader = furnacedb_kv::util::get_u64_le(f.body, 0).ok_or(Error::Corruption)?;
            let term = furnacedb_kv::util::get_u64_le(f.body, 8).ok_or(Error::Corruption)?;
            let commit_index =
                furnacedb_kv::util::get_u64_le(f.body, 16).ok_or(Error::Corruption)?;
            let applied_index =
                furnacedb_kv::util::get_u64_le(f.body, 24).ok_or(Error::Corruption)?;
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
    }
}

/// Extracts the applied entry index embedded in a write response body (the
/// leading u64 LE, requiring at least 8 bytes).
pub fn write_response_index(response: &Response) -> Option<Index> {
    if response.kind != ResponseKind::Write || response.data.len() < 8 {
        return None;
    }
    furnacedb_kv::util::get_u64_le(&response.data, 0)
}
