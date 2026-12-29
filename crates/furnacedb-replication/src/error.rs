//! Shared replication error type.
//!
//! Every sentinel from the Go port's replication package is represented as a
//! variant so callers can match without string parsing. Wrapped storage and
//! raft failures preserve the original error and keep the `replication: ...`
//! Display prefix.
//!
//! 对应 Zig: src/replication/repl_core.zig (error declarations), src/replication/*.zig
//! 对应 Go: replication/*.go (package-level sentinel vars)

use std::fmt;
use std::io::ErrorKind;

/// Convenience alias used throughout the replication crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Error type for replication protocols, ring placement and hinted handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Operation needs at least one live chain member.
    EmptyChain,
    /// A chain write was blocked by a down member.
    NodeDown,
    /// Zero node id passed to hinted handoff.
    BadNode,
    /// Zero epoch passed to hinted handoff.
    BadEpoch,
    /// A control-space key was passed where user data is required.
    ReservedKey,
    /// A destination hint stash reached its configured bound.
    HintsFull,
    /// No live primary exists (until failover).
    NoPrimary,
    /// Fewer applied acks than the ack policy requires.
    NoQuorum,
    /// Failover found no live backup candidate.
    NoCandidate,
    /// Attempt to move a generation backwards or repeat it on failover.
    EpochRegression,
    /// Zero fencing generation.
    InvalidEpoch,
    /// Malformed persisted replication metadata, hint payload or wire read.
    Corruption,
    /// An op is not exactly the next expected sequence number.
    OutOfOrder,
    /// An op belongs to a superseded generation.
    StaleEpoch,
    /// Unknown or down node id.
    UnknownNode,
    /// Rejoin/restart of a node that is already open.
    AlreadyUp,
    /// No single primary/leader exists right now.
    NoLeader,
    /// A bounded wait exhausted its rounds.
    Timeout,
    /// The concrete raft cluster lacks the status surface needed for
    /// lag/sync/failover convergence queries.
    StatusUnavailable,
    /// Voter set has no members.
    EmptyMembership,
    /// Node id 0 is never valid.
    BadNodeId,
    /// Duplicated voter id.
    DuplicateNode,
    /// Zero or oversized partition count.
    BadPartitionCount,
    /// Out-of-range partition index.
    BadPartition,
    /// Zero-length preference-list output buffer.
    EmptyPreference,
    /// Malformed quorum parameters or zero replica count.
    BadQuorum,
    /// Read and write quorums do not overlap (`r + w <= n`).
    WeakQuorum,
    /// Preference-list output buffer is smaller than requested.
    SmallBuffer,
    /// Fewer distinct owners than requested.
    NotEnoughOwners,
    /// Fewer alive distinct owners than requested.
    NotEnoughReplicas,
    /// Id owns no partition on the ring.
    UnknownOwner,
    /// Ring shapes do not match (partition count or owner table length).
    RingMismatch,
    /// Handoff migration source and destination are the same store.
    SameStore,
    /// Existing replica state cannot be reopened because the journal is not
    /// persisted across process lifetimes.
    UnsupportedReopen,
    /// Empty quorum-policy override prefix.
    BadPrefix,
    /// Handoff key is absent at the destination.
    NotReplicated,
    /// Handoff key's destination value differs.
    Mismatch,
    /// Zero paged-migration key limit or invalid bounds.
    BadLimit,
    /// Underlying filesystem error.
    Io { kind: ErrorKind, message: String },
    /// Underlying KV store error.
    Kv(furnacedb_kv::Error),
    /// Underlying raft error.
    Raft(furnacedb_raft::Error),
}

impl Error {
    /// Wrap a `std::io::Error` while keeping the error kind.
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

impl From<furnacedb_kv::Error> for Error {
    fn from(err: furnacedb_kv::Error) -> Self {
        Error::Kv(err)
    }
}

impl From<furnacedb_raft::Error> for Error {
    fn from(err: furnacedb_raft::Error) -> Self {
        Error::Raft(err)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::EmptyChain => write!(f, "replication: empty chain"),
            Error::NodeDown => write!(f, "replication: node down"),
            Error::BadNode => write!(f, "replication: bad node"),
            Error::BadEpoch => write!(f, "replication: bad epoch"),
            Error::ReservedKey => write!(f, "replication: reserved key"),
            Error::HintsFull => write!(f, "replication: hints full"),
            Error::NoPrimary => write!(f, "replication: no primary"),
            Error::NoQuorum => write!(f, "replication: no quorum"),
            Error::NoCandidate => write!(f, "replication: no failover candidate"),
            Error::EpochRegression => write!(f, "replication: epoch regression"),
            Error::InvalidEpoch => write!(f, "replication: invalid epoch"),
            Error::Corruption => write!(f, "replication: corruption"),
            Error::OutOfOrder => write!(f, "replication: out of order apply"),
            Error::StaleEpoch => write!(f, "replication: stale epoch"),
            Error::UnknownNode => write!(f, "replication: unknown node"),
            Error::AlreadyUp => write!(f, "replication: already up"),
            Error::NoLeader => write!(f, "replication: no leader"),
            Error::Timeout => write!(f, "replication: timeout"),
            Error::StatusUnavailable => write!(f, "replication: raft cluster status unavailable"),
            Error::EmptyMembership => write!(f, "replication: empty membership"),
            Error::BadNodeId => write!(f, "replication: bad node id"),
            Error::DuplicateNode => write!(f, "replication: duplicate node"),
            Error::BadPartitionCount => write!(f, "replication: bad partition count"),
            Error::BadPartition => write!(f, "replication: bad partition"),
            Error::EmptyPreference => write!(f, "replication: empty preference list"),
            Error::BadQuorum => write!(f, "replication: bad quorum"),
            Error::WeakQuorum => write!(f, "replication: weak quorum"),
            Error::SmallBuffer => write!(f, "replication: small buffer"),
            Error::NotEnoughOwners => write!(f, "replication: not enough owners"),
            Error::NotEnoughReplicas => write!(f, "replication: not enough replicas"),
            Error::UnknownOwner => write!(f, "replication: unknown owner"),
            Error::RingMismatch => write!(f, "replication: ring mismatch"),
            Error::SameStore => write!(f, "replication: source and destination are the same store"),
            Error::UnsupportedReopen => write!(
                f,
                "replication: cannot reopen existing replica state without a persisted journal"
            ),
            Error::BadPrefix => write!(f, "replication: bad prefix"),
            Error::NotReplicated => write!(f, "replication: not replicated"),
            Error::Mismatch => write!(f, "replication: handoff value mismatch"),
            Error::BadLimit => write!(f, "replication: bad limit"),
            Error::Io { kind, message } => write!(f, "replication: io ({kind:?}): {message}"),
            Error::Kv(err) => write!(f, "replication: {err}"),
            Error::Raft(err) => write!(f, "replication: raft: {err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Kv(err) => Some(err),
            Error::Raft(err) => Some(err),
            _ => None,
        }
    }
}
