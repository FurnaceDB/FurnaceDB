//! Raft core primitive types, shared errors, and membership-change codec.
//!
//! 对应 Zig: src/raft/raft_types.zig
//! 对应 Go: raft/raft_types.go

use std::fmt;

use furnacedb_kv as kv;

/// Address of a cluster member (1..=cluster_size).
pub type NodeId = u64;

/// Alias kept for symmetry with the Go/contract spelling `NodeID`.
pub type NodeID = NodeId;

/// Reserved pseudo-ID meaning "the local, in-process test client".
pub const LOCAL_CLIENT: NodeId = 0;

/// Monotonic term number (0 = pre-vote / no term yet).
pub type Term = u64;

/// 1-based log position (0 = "no entry / null index").
pub type Index = u64;

/// Read-index sequence number for linearizable reads.
pub type ReadSequence = u64;

/// Client request identifier assigned by the harness.
pub type RequestId = u64;

/// Alias kept for symmetry with the Go spelling `RequestID`.
pub type RequestID = RequestId;

/// Maximum address bytes permitted in a membership change.
pub const MAX_CONF_ADDR: usize = 256;

/// Reserved first byte for client-submitted commands.
///
/// The persisted Raft log uses this prefix for internal records (membership
/// changes); a client command starting with it would be misread after a
/// restart, so admission rejects such commands loudly.
pub const RESERVED_CMD_BYTE: u8 = 0xFF;

/// Crate-wide error type. Every wire/disk helper returns `Err` instead of
/// panicking on malformed input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Incoherent timing or size configuration.
    InvalidConfig,
    /// Leader-only operation attempted on a non-leader.
    NotLeader,
    /// Retry of an id whose original request is still in flight.
    RequestInFlight,
    /// Request id previously used for a read/status reused for a write.
    RequestIdReused,
    /// Client-visible abort replayed from the dedup cache.
    Aborted,
    /// Command exceeds `Config::max_command_bytes`.
    CommandTooLarge,
    /// Command starts with `RESERVED_CMD_BYTE`.
    ReservedCommand,
    /// Dedup cache is full and all entries are in flight.
    TooManyPendingRequests,
    /// Malformed membership node/address.
    InvalidNode,
    /// Adding a node that is already a voter.
    AlreadyVoter,
    /// Removing a node that is not a voter.
    NotVoter,
    /// Removing the only remaining voter.
    LastVoter,
    /// A second conf change was proposed while one is unapplied.
    ConfChangeInFlight,
    /// No live leader exists.
    NoLeader,
    /// A bounded wait ran out of rounds/deadline.
    Timeout,
    /// Opening/restarting a node that is already live.
    AlreadyUp,
    /// Operating on an unknown cluster node.
    UnknownNode,
    /// Client response of an unexpected kind.
    UnexpectedResponse,
    /// Cluster size below 1.
    InvalidClusterSize,
    /// Unparseable membership dial address.
    InvalidPeerAddr,
    /// All client retry attempts failed.
    ClientExhausted,
    /// Client id base must be nonzero.
    InvalidClientId,
    /// Client attempt count must be positive.
    InvalidAttempts,
    /// Starting a transport node that has already been stopped.
    NodeStopped,
    /// Malformed persisted or wire data.
    Corruption,
    /// A varint or record was cut off at the buffer end.
    Truncated,
    /// A varint carried more bits than its target size.
    Overflow,
    /// Underlying I/O failure.
    Io {
        kind: std::io::ErrorKind,
        message: String,
    },
    /// Underlying key-value store failure.
    Kv(kv::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidConfig => write!(f, "raft: invalid config"),
            Error::NotLeader => write!(f, "raft: not leader"),
            Error::RequestInFlight => write!(f, "raft: request in flight"),
            Error::RequestIdReused => write!(f, "raft: request id reused"),
            Error::Aborted => write!(f, "raft: aborted"),
            Error::CommandTooLarge => write!(f, "raft: command too large"),
            Error::ReservedCommand => write!(f, "raft: reserved command"),
            Error::TooManyPendingRequests => write!(f, "raft: too many pending requests"),
            Error::InvalidNode => write!(f, "raft: invalid node"),
            Error::AlreadyVoter => write!(f, "raft: already voter"),
            Error::NotVoter => write!(f, "raft: not voter"),
            Error::LastVoter => write!(f, "raft: last voter"),
            Error::ConfChangeInFlight => write!(f, "raft: conf change in flight"),
            Error::NoLeader => write!(f, "raft: no leader"),
            Error::Timeout => write!(f, "raft: timeout"),
            Error::AlreadyUp => write!(f, "raft: node already up"),
            Error::UnknownNode => write!(f, "raft: unknown node"),
            Error::UnexpectedResponse => write!(f, "raft: unexpected response"),
            Error::InvalidClusterSize => write!(f, "raft: invalid cluster size"),
            Error::InvalidPeerAddr => write!(f, "raft: invalid peer address"),
            Error::ClientExhausted => write!(f, "raft: client attempts exhausted"),
            Error::InvalidClientId => write!(f, "raft: client id base must be nonzero"),
            Error::InvalidAttempts => write!(f, "raft: client attempts must be positive"),
            Error::NodeStopped => write!(f, "raft: node stopped"),
            Error::Corruption => write!(f, "raft: corruption"),
            Error::Truncated => write!(f, "raft: truncated"),
            Error::Overflow => write!(f, "raft: varint overflow"),
            Error::Io { kind, message } => {
                write!(f, "raft: io error ({kind:?}): {message}")
            }
            Error::Kv(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// Build an `Io` error from a `std::io::Error`.
    pub fn from_io(err: &std::io::Error) -> Self {
        Error::Io {
            kind: err.kind(),
            message: err.to_string(),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::from_io(&err)
    }
}

impl From<kv::Error> for Error {
    fn from(err: kv::Error) -> Self {
        Error::Kv(err)
    }
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Membership-change operation: exactly one voter per entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ConfOp {
    /// Add one voter with a non-empty address.
    Add = 1,
    /// Remove one voter (address must be empty).
    Remove = 2,
}

impl ConfOp {
    /// Return the persisted/wire discriminant.
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Parse a discriminant, rejecting unknown values with `Error::Corruption`.
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(ConfOp::Add),
            2 => Ok(ConfOp::Remove),
            _ => Err(Error::Corruption),
        }
    }
}

/// One membership change.
///
/// Serialized form (wire has=2 and persist magic row) share this layout:
/// `op u8 ++ node u64 LE ++ addrlen uvarint ++ addr`. Both ends validate
/// strictly: add requires non-empty addr, remove requires empty addr, and
/// node 0 is never valid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfChange {
    /// Membership operation.
    pub op: ConfOp,
    /// Member being added or removed (never 0).
    pub node: NodeId,
    /// Dial address; non-empty only for add.
    pub addr: Vec<u8>,
}

impl ConfChange {
    /// Encode and validate the conf change into owned bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut out = Vec::with_capacity(1 + 8 + 2 + self.addr.len());
        out.push(self.op.to_u8());
        out.extend_from_slice(&self.node.to_le_bytes());
        append_uvarint32(&mut out, self.addr.len() as u64);
        out.extend_from_slice(&self.addr);
        Ok(out)
    }

    /// Decode and strictly validate one conf change from `buf`.
    pub fn decode(buf: &[u8]) -> Result<Self> {
        decode_conf_change(buf)
    }

    /// Validate the op/node/addr shape.
    pub fn validate(&self) -> Result<()> {
        if self.node == 0 {
            return Err(Error::Corruption);
        }
        if self.addr.len() > MAX_CONF_ADDR {
            return Err(Error::Corruption);
        }
        match self.op {
            ConfOp::Add => {
                if self.addr.is_empty() {
                    return Err(Error::Corruption);
                }
            }
            ConfOp::Remove => {
                if !self.addr.is_empty() {
                    return Err(Error::Corruption);
                }
            }
        }
        Ok(())
    }
}

/// Decode and validate one [`ConfChange`] from `buf`.
pub fn decode_conf_change(buf: &[u8]) -> Result<ConfChange> {
    if buf.len() < 10 {
        return Err(Error::Corruption);
    }
    let op = ConfOp::from_u8(buf[0])?;
    let mut nb = [0u8; 8];
    nb.copy_from_slice(&buf[1..9]);
    let node = NodeId::from_le_bytes(nb);
    if node == 0 {
        return Err(Error::Corruption);
    }
    let mut pos = 9usize;
    let mut alen: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if pos >= buf.len() {
            return Err(Error::Corruption);
        }
        let b = buf[pos];
        pos += 1;
        alen |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            break;
        }
        if shift == 28 {
            return Err(Error::Corruption);
        }
        shift += 7;
    }
    if alen > MAX_CONF_ADDR as u64 {
        return Err(Error::Corruption);
    }
    let alen = usize::try_from(alen).map_err(|_| Error::Corruption)?;
    let end = pos.checked_add(alen).ok_or(Error::Corruption)?;
    if end != buf.len() {
        return Err(Error::Corruption);
    }
    match op {
        ConfOp::Add if alen == 0 => return Err(Error::Corruption),
        ConfOp::Remove if alen != 0 => return Err(Error::Corruption),
        _ => {}
    }
    Ok(ConfChange {
        op,
        node,
        addr: buf[pos..end].to_vec(),
    })
}

/// One voting member plus its dial address (opaque to consensus).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Voter {
    /// Member's node ID (never 0).
    pub id: NodeId,
    /// Member's dial address; empty in the in-process simulator.
    pub addr: Vec<u8>,
}

impl Voter {
    /// Convenience constructor.
    pub fn new(id: NodeId, addr: impl Into<Vec<u8>>) -> Self {
        Voter {
            id,
            addr: addr.into(),
        }
    }
}

/// One replicated log entry. Payload arms are exclusive: noop (`command` is
/// `None` and `conf` is `None`), op (`command` is `Some`), or membership
/// change (`conf` is `Some`). `Some(Vec::new())` is a present-but-empty
/// command, distinct from a noop.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Entry {
    /// Entry's 1-based log position.
    pub index: Index,
    /// Term in which the entry was appended.
    pub term: Term,
    /// Client command payload; `None` means noop when `conf` is also `None`.
    pub command: Option<Vec<u8>>,
    /// Membership change payload, if any.
    pub conf: Option<ConfChange>,
}

impl Entry {
    /// Check that the entry's payload arms are exclusive.
    pub fn validate(&self) -> Result<()> {
        if self.command.is_some() && self.conf.is_some() {
            return Err(Error::Corruption);
        }
        Ok(())
    }

    /// Report whether this is a membership-change entry.
    pub fn is_conf(&self) -> bool {
        self.conf.is_some()
    }

    /// Report whether this is the leader-election noop marker.
    pub fn is_noop(&self) -> bool {
        self.command.is_none() && self.conf.is_none()
    }
}

/// Append a bounded (max 5 byte, 35-bit) LEB128 uvarint matching the
/// persistence/conf-change local encoder.
fn append_uvarint32(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

#[cfg(test)]
mod tests;
