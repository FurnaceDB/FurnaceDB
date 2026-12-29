//! TCP transport for Raft: length-prefixed envelope frames over a static peer
//! mesh plus the small client-port protocol.
//!
//! 对应 Zig: `src/raft/raft_net.zig`；对应 Go: `raft/raft_net.go`。
//!
//! Concurrency model: a [`Node`] is touched only on the pump side
//! ([`NetNode::pump`] / [`NetCluster::pump_all`]). Socket reader threads push
//! decoded envelopes into a mutex-protected inbox; the pump encodes and
//! enqueues outbound frames into bounded per-peer send queues drained by one
//! sender thread per peer, so a slow peer stalls only itself. All threads and
//! sockets are tracked and torn down by [`NetNode::stop`] / [`NetNode::close`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use furnacedb_kv::{DbStore, KvStore, Options, DB};

use crate::cluster::{ConfResult, Proposal};
use crate::codec::{
    chunk_encode, decode_envelope, encode_envelope, Assembler, CHUNK_BYTES, CHUNK_TAG,
    MAX_FRAME_BYTES,
};
use crate::message::{ClientError, Envelope, Request, RequestKind, Response, ResponseKind, Status};
use crate::node::{Config, Node};
use crate::persist::save_voters;
use crate::store::{FurnaceStateMachine, StateMachine};
use crate::types::{ConfOp, Error, Index, NodeId, RequestId, Result, Voter};

/// Local in-process client pseudo-ID used as `reply_to`.
const LOCAL_CLIENT: NodeId = 0;

/// Fixed loopback port base used by Go tests (kept for parity; Rust tests
/// allocate unique ranges so tests can run in parallel).
pub const TEST_PORT_BASE: u16 = 24800;
/// Added to the peer port base for client ports.
pub const CLIENT_PORT_OFFSET: u16 = 500;
/// Initial dial backoff delay.
pub const DIAL_BASE_MS: u64 = 100;
/// Maximum dial backoff delay.
pub const DIAL_CAP_MS: u64 = 5000;
/// Leading byte of a client request frame.
pub const CLIENT_REQ_TAG: u8 = 0xC1;
/// Leading byte of a client response frame.
pub const CLIENT_RESP_TAG: u8 = 0xC2;
/// Fixed client header length: tag(1) + id u64LE + kind/result(1) + len u32LE.
pub const CLIENT_HEADER_LEN: usize = 1 + 8 + 1 + 4;

/// Error code aborts: client retries with the same id.
pub const ERR_CODE_ABORT: u8 = 1;
/// Error code not-leader: no known leader to serve/forward the request.
pub const ERR_CODE_NOT_LEADER: u8 = 2;
/// Error code invalid: malformed/duplicate/unsupported request.
pub const ERR_CODE_INVALID: u8 = 3;

/// Default per-attempt client timeout (2 seconds).
pub const CLIENT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn read_lock<T>(m: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    m.read().unwrap_or_else(|e| e.into_inner())
}

fn write_lock<T>(m: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    m.write().unwrap_or_else(|e| e.into_inner())
}

fn io_err(e: io::Error) -> Error {
    Error::Io {
        kind: e.kind(),
        message: e.to_string(),
    }
}

fn wall_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn loopback_addr(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

mod client;
mod cluster;
mod node;
mod queue;
mod transport;
mod wire;

#[cfg(test)]
mod tests;

pub use client::{open_client, Client};
pub use cluster::{open_net_cluster, NetCluster};
pub use node::{open_net_node, NetNode};
pub use queue::{SendQueue, StopToken};
pub use wire::{
    client_request_frame, client_response_frame, dial_backoff_ms, dial_sleep_ms,
    parse_client_request, parse_client_response, parse_peer_addr, write_response_index, ClientKind,
    ClientRequestView, ClientResponseView, ErrCode,
};
