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

/// Cooperative stop signal shared with injected dialers and client waits.
#[derive(Clone)]
pub struct StopToken {
    inner: Arc<(Mutex<bool>, Condvar)>,
}

impl Default for StopToken {
    fn default() -> Self {
        Self::new()
    }
}

impl StopToken {
    /// Creates a fresh, non-stopped token.
    pub fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    /// Reports whether stop was signalled.
    pub fn is_stopped(&self) -> bool {
        *lock(&self.inner.0)
    }

    /// Blocks until stop is signalled (returns immediately if already
    /// stopped).
    pub fn wait_stopped(&self) {
        let mut guard = lock(&self.inner.0);
        while !*guard {
            guard = self.inner.1.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Waits up to `dur` for stop; returns true when stopped.
    pub fn wait_timeout(&self, dur: Duration) -> bool {
        let guard = lock(&self.inner.0);
        if *guard {
            return true;
        }
        let (guard, _) = self
            .inner
            .1
            .wait_timeout(guard, dur)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }

    fn stop(&self) {
        let mut guard = lock(&self.inner.0);
        *guard = true;
        self.inner.1.notify_all();
    }
}

/// Bounded per-peer send queue drained by a sender thread.
///
/// FIFO so chunk runs stay contiguous. Full (by count OR bytes, always
/// keeping at least one item) drops OLDEST first and reports how many. Closed
/// queues free pushed inputs and report them dropped.
pub struct SendQueue {
    state: Mutex<QueueState>,
    cv: Condvar,
    max_items: usize,
    max_bytes: usize,
}

struct QueueState {
    items: VecDeque<Vec<u8>>,
    bytes: usize,
    closed: bool,
}

impl SendQueue {
    /// Creates a queue bounded by item count and byte size.
    pub fn new(max_items: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                bytes: 0,
                closed: false,
            }),
            cv: Condvar::new(),
            max_items,
            max_bytes,
        }
    }

    /// Enqueues owned bytes and returns the number of older items dropped.
    pub fn push(&self, b: Vec<u8>) -> usize {
        let mut st = lock(&self.state);
        if st.closed {
            return 1;
        }
        st.bytes += b.len();
        st.items.push_back(b);
        let mut dropped = 0usize;
        while (st.items.len() > self.max_items || st.bytes > self.max_bytes) && st.items.len() > 1 {
            if let Some(old) = st.items.pop_front() {
                st.bytes -= old.len();
                dropped += 1;
            }
        }
        self.cv.notify_one();
        dropped
    }

    /// Blocks until an item is available or the queue is closed and drained;
    /// returns `None` only in the latter case.
    pub fn pop(&self) -> Option<Vec<u8>> {
        let mut st = lock(&self.state);
        while st.items.is_empty() && !st.closed {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        if st.items.is_empty() {
            return None;
        }
        let out = st.items.pop_front();
        if let Some(ref v) = out {
            st.bytes -= v.len();
        }
        out
    }

    /// Idempotent close: wakes all waiters, which drain then exit.
    pub fn close(&self) {
        let mut st = lock(&self.state);
        st.closed = true;
        self.cv.notify_all();
    }

    /// Frees all queued items (teardown paths; idempotent).
    pub fn drain(&self) {
        let mut st = lock(&self.state);
        st.items.clear();
        st.bytes = 0;
    }

    /// Current number of queued items (diagnostics/tests).
    pub fn len(&self) -> usize {
        lock(&self.state).items.len()
    }

    /// Whether the queue currently holds no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn write_all(stream: &TcpStream, mut b: &[u8]) -> io::Result<()> {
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

fn read_exact(stream: &TcpStream, buf: &mut [u8]) -> io::Result<()> {
    let mut s = stream;
    s.read_exact(buf)
}

/// Reads one exact u32 LE length-prefixed frame. Zero/oversize lengths fail
/// closed.
fn read_frame(stream: &TcpStream) -> io::Result<Vec<u8>> {
    let mut lb = [0u8; 4];
    read_exact(stream, &mut lb)?;
    let length = u32::from_le_bytes(lb) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft: corruption",
        ));
    }
    let mut out = vec![0u8; length];
    read_exact(stream, &mut out)?;
    Ok(out)
}

/// Writes one exact u32 LE length-prefixed frame (best effort; any error
/// drops the message/connection).
fn write_frame(stream: &TcpStream, payload: &[u8]) -> io::Result<()> {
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

fn client_request_frame_with_kind(id: u64, kind: u8, body: &[u8]) -> Result<Vec<u8>> {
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

// ---------------------------------------------------------------------------
// Peer transport state
// ---------------------------------------------------------------------------

type DialerFn = Arc<dyn Fn(&str, &StopToken) -> io::Result<TcpStream> + Send + Sync + 'static>;

struct Peer {
    id: NodeId,
    addr: String,
    queue: SendQueue,
    inner: Mutex<PeerInner>,
    sender_handle: Mutex<Option<JoinHandle<()>>>,
}

struct PeerInner {
    stream: Option<Arc<TcpStream>>,
    closed: bool,
    dial_fails: u32,
    next_dial_ms: i64,
    sent: u64,
    dropped: u64,
}

impl Peer {
    fn new(id: NodeId, addr: String, max_items: usize, max_bytes: usize) -> Self {
        Self {
            id,
            addr,
            queue: SendQueue::new(max_items, max_bytes),
            inner: Mutex::new(PeerInner {
                stream: None,
                closed: false,
                dial_fails: 0,
                next_dial_ms: 0,
                sent: 0,
                dropped: 0,
            }),
            sender_handle: Mutex::new(None),
        }
    }

    fn add_dropped(&self, k: u64) {
        let mut pi = lock(&self.inner);
        pi.dropped += k;
    }
}

struct Tracker {
    accepting: bool,
    conns: HashMap<u64, Arc<TcpStream>>,
    handles: Vec<JoinHandle<()>>,
    next_conn_id: u64,
}

struct PendingClient {
    id: RequestId,
    kind: ClientKind,
    body: Vec<u8>,
}

struct ClientSlot {
    frame: Option<Vec<u8>>,
}

struct ClientState {
    inbox: VecDeque<PendingClient>,
    waiters: HashMap<RequestId, u64>,
    slots: HashMap<u64, ClientSlot>,
    next_slot: u64,
}

struct NetShared {
    id: NodeId,
    config: Config,
    running: AtomicBool,
    stopped: AtomicBool,
    stop: StopToken,
    peers: RwLock<HashMap<NodeId, Arc<Peer>>>,
    synced_voters: Mutex<Option<Index>>,
    addr_rejects: AtomicU64,
    rx_chunk_drops: AtomicU64,
    inbox: Mutex<Vec<Envelope>>,
    tracker: Mutex<Tracker>,
    client: Mutex<ClientState>,
    client_cv: Condvar,
}

impl NetShared {
    fn spawn_tracked<F>(self: &Arc<Self>, f: F) -> bool
    where
        F: FnOnce(Arc<Self>) + Send + 'static,
    {
        let mut tr = lock(&self.tracker);
        if !tr.accepting {
            return false;
        }
        let shared = self.clone();
        let handle = thread::spawn(move || f(shared));
        tr.handles.push(handle);
        true
    }

    fn spawn_connection(self: &Arc<Self>, stream: TcpStream, is_client: bool) -> bool {
        let mut tr = lock(&self.tracker);
        if !tr.accepting {
            let _ = stream.shutdown(Shutdown::Both);
            return false;
        }
        let conn_id = tr.next_conn_id;
        tr.next_conn_id += 1;
        let arc = Arc::new(stream);
        tr.conns.insert(conn_id, arc.clone());
        let shared = self.clone();
        let handle = thread::spawn(move || {
            if is_client {
                client_connection(shared.clone(), conn_id, arc.clone());
            } else {
                read_loop(shared.clone(), conn_id, arc.clone());
            }
            let _ = arc.shutdown(Shutdown::Both);
            shared.untrack_conn(conn_id);
        });
        tr.handles.push(handle);
        true
    }

    fn untrack_conn(&self, id: u64) {
        let mut tr = lock(&self.tracker);
        tr.conns.remove(&id);
    }

    fn push_inbox(&self, env: Envelope) {
        let mut inbox = lock(&self.inbox);
        inbox.push(env);
    }

    fn drain_inbox(&self) -> Vec<Envelope> {
        let mut inbox = lock(&self.inbox);
        std::mem::take(&mut *inbox)
    }

    fn send(&self, env: &Envelope) {
        let peer = {
            let peers = read_lock(&self.peers);
            peers.get(&env.to).cloned()
        };
        let Some(p) = peer else {
            return;
        };
        let bytes = match encode_envelope(env) {
            Ok(b) => b,
            Err(_) => {
                p.add_dropped(1);
                return;
            }
        };
        let shed = p.queue.push(bytes);
        if shed > 0 {
            p.add_dropped(shed as u64);
        }
    }
}

fn start_sender(shared: &Arc<NetShared>, peer: &Arc<Peer>) {
    let mut sh = lock(&peer.sender_handle);
    if sh.is_some() {
        return;
    }
    let shared = shared.clone();
    let peer = peer.clone();
    let handle = thread::spawn(move || sender_loop(shared, peer));
    *sh = Some(handle);
}

/// Shuts one peer's sender, closes its outbound stream and drains its queue.
/// Returns the sender handle for the caller to join outside locks.
fn shutdown_peer(peer: &Peer) -> Option<JoinHandle<()>> {
    peer.queue.close();
    {
        let mut pi = lock(&peer.inner);
        pi.closed = true;
        if let Some(stream) = pi.stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
    peer.queue.drain();
    lock(&peer.sender_handle).take()
}

fn replace_stream(peer: &Peer, failed: &Arc<TcpStream>) {
    let mut pi = lock(&peer.inner);
    if let Some(cur) = pi.stream.as_ref() {
        if Arc::ptr_eq(cur, failed) {
            let _ = cur.shutdown(Shutdown::Both);
            pi.stream = None;
        }
    }
}

/// `sender_loop` is the only writer of a peer's outbound stream. It drains the
/// queue FIFO (chunk runs stay contiguous) and writes frames. Socket failures
/// close only the stream that failed so a concurrent redial is never nulled.
fn sender_loop(_shared: Arc<NetShared>, peer: Arc<Peer>) {
    loop {
        let Some(bytes) = peer.queue.pop() else {
            return;
        };
        let stream = {
            let pi = lock(&peer.inner);
            pi.stream.clone()
        };
        let Some(stream) = stream else {
            let mut pi = lock(&peer.inner);
            pi.dropped += 1;
            continue;
        };
        if bytes.len() > MAX_FRAME_BYTES {
            let chunks = match chunk_encode(&bytes, CHUNK_BYTES) {
                Ok(c) => c,
                Err(_) => {
                    peer.add_dropped(1);
                    continue;
                }
            };
            let mut ok = true;
            for ch in &chunks {
                if write_frame(&stream, ch).is_err() {
                    ok = false;
                    break;
                }
            }
            if !ok {
                replace_stream(&peer, &stream);
                peer.add_dropped(1);
                continue;
            }
        } else if write_frame(&stream, &bytes).is_err() {
            replace_stream(&peer, &stream);
            peer.add_dropped(1);
            continue;
        }
        let mut pi = lock(&peer.inner);
        pi.sent += 1;
    }
}

fn accept_loop(shared: Arc<NetShared>, listener: TcpListener, is_client: bool) {
    while shared.running.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _addr)) => {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_nodelay(true);
                shared.spawn_connection(stream, is_client);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if shared.stop.wait_timeout(Duration::from_millis(2)) {
                    break;
                }
            }
            Err(_) => {
                if shared.stop.wait_timeout(Duration::from_millis(5)) {
                    break;
                }
            }
        }
    }
}

fn read_loop(shared: Arc<NetShared>, _conn_id: u64, stream: Arc<TcpStream>) {
    let mut reasm = Assembler::new();
    while shared.running.load(Ordering::SeqCst) {
        let frame = match read_frame(&stream) {
            Ok(f) => f,
            Err(_) => return,
        };
        if !frame.is_empty() && frame[0] == CHUNK_TAG {
            match reasm.feed(&frame) {
                Err(_) => {
                    shared.rx_chunk_drops.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                Ok(None) => continue,
                Ok(Some(whole)) => {
                    let env = match decode_envelope(&whole) {
                        Ok(e) => e,
                        Err(_) => continue,
                    };
                    if env.to != shared.id {
                        continue;
                    }
                    shared.push_inbox(env);
                    continue;
                }
            }
        }
        let env = match decode_envelope(&frame) {
            Ok(e) => e,
            Err(_) => continue,
        };
        if env.to != shared.id {
            continue;
        }
        shared.push_inbox(env);
    }
}

fn client_connection(shared: Arc<NetShared>, _conn_id: u64, stream: Arc<TcpStream>) {
    let timeout_ms = shared.config.client_timeout_ms.max(1) as u64;
    while shared.running.load(Ordering::SeqCst) {
        let frame = match read_frame(&stream) {
            Ok(f) => f,
            Err(_) => return,
        };
        let req = match parse_client_request(&frame) {
            Some(r) => r,
            None => return,
        };
        let req_id = req.id;
        let req_kind = req.kind;
        let body = req.body.to_vec();

        let slot_id = {
            let mut cs = lock(&shared.client);
            if cs.waiters.contains_key(&req_id) {
                drop(cs);
                let bad = match client_response_frame(req_id, 1, &[ERR_CODE_INVALID]) {
                    Ok(f) => f,
                    Err(_) => return,
                };
                if write_frame(&stream, &bad).is_err() {
                    return;
                }
                continue;
            }
            let slot_id = cs.next_slot;
            cs.next_slot = cs.next_slot.wrapping_add(1);
            cs.slots.insert(slot_id, ClientSlot { frame: None });
            cs.waiters.insert(req_id, slot_id);
            cs.inbox.push_back(PendingClient {
                id: req_id,
                kind: req_kind,
                body,
            });
            slot_id
        };

        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let mut answer: Option<Vec<u8>> = None;
        {
            let mut cs = lock(&shared.client);
            loop {
                let got = cs.slots.get_mut(&slot_id).and_then(|s| s.frame.take());
                if let Some(f) = got {
                    answer = Some(f);
                    break;
                }
                if !shared.running.load(Ordering::SeqCst) {
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let rem = (deadline - now).min(Duration::from_millis(20));
                let (guard, _) = shared
                    .client_cv
                    .wait_timeout(cs, rem)
                    .unwrap_or_else(|e| e.into_inner());
                cs = guard;
            }
            if answer.is_none() {
                if let Some(f) = cs.slots.get_mut(&slot_id).and_then(|s| s.frame.take()) {
                    answer = Some(f);
                } else if cs.waiters.get(&req_id) == Some(&slot_id) {
                    cs.waiters.remove(&req_id);
                }
            }
            cs.slots.remove(&slot_id);
        }
        if let Some(ans) = answer {
            if write_frame(&stream, &ans).is_err() {
                return;
            }
        } else {
            let late = match client_response_frame(req_id, 1, &[ERR_CODE_ABORT]) {
                Ok(f) => f,
                Err(_) => return,
            };
            if write_frame(&stream, &late).is_err() {
                return;
            }
        }
    }
}

fn default_dial(addr: &str, stop: &StopToken) -> io::Result<TcpStream> {
    if stop.is_stopped() {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "raft: stopped"));
    }
    let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
    let mut last_err = io::Error::new(io::ErrorKind::InvalidInput, "raft: no address");
    for sa in addrs {
        if stop.is_stopped() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "raft: stopped"));
        }
        match TcpStream::connect_timeout(&sa, Duration::from_millis(500)) {
            Ok(s) => return Ok(s),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

fn dial_loop(shared: Arc<NetShared>, dialer: Option<DialerFn>) {
    let mut rng = (shared.id).wrapping_mul(0x9E3779B97F4A7C15) ^ (wall_now_ms() as u64);
    if rng == 0 {
        rng = 0x853C49E6748FEA9B;
    }
    let dial_fn: DialerFn = match dialer {
        Some(d) => d,
        None => Arc::new(|addr: &str, stop: &StopToken| default_dial(addr, stop)),
    };
    while !shared.stop.is_stopped() {
        // Snapshot due candidates under a short read lock, then dial with the
        // lock released: a stuck SYN must never stall send/Pump or
        // membership sync try-lock.
        let candidates = {
            let peers = read_lock(&shared.peers);
            let mut ids: Vec<NodeId> = peers.keys().copied().collect();
            ids.sort_unstable();
            let mut out = Vec::new();
            for pid in ids {
                let Some(p) = peers.get(&pid).cloned() else {
                    continue;
                };
                let pi = lock(&p.inner);
                let need = !pi.closed && pi.stream.is_none() && wall_now_ms() >= pi.next_dial_ms;
                let addr = p.addr.clone();
                drop(pi);
                if need {
                    out.push((pid, p, addr));
                }
            }
            out
        };
        for (pid, p, addr) in candidates {
            if shared.stop.is_stopped() {
                break;
            }
            {
                let pi = lock(&p.inner);
                let still_needed =
                    !pi.closed && pi.stream.is_none() && wall_now_ms() >= pi.next_dial_ms;
                drop(pi);
                if !still_needed {
                    continue;
                }
            }
            match dial_fn(&addr, &shared.stop) {
                Err(_) => {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let mut pi = lock(&p.inner);
                    if pi.closed {
                        continue;
                    }
                    if pi.dial_fails < u32::MAX - 1 {
                        pi.dial_fails += 1;
                    }
                    let sleep = dial_sleep_ms(pi.dial_fails, rng) as i64;
                    pi.next_dial_ms = wall_now_ms() + sleep;
                    continue;
                }
                Ok(conn) => {
                    let current = {
                        let peers = read_lock(&shared.peers);
                        peers
                            .get(&pid)
                            .map(|cur| Arc::ptr_eq(cur, &p))
                            .unwrap_or(false)
                    };
                    let mut pi = lock(&p.inner);
                    if !current || pi.closed || pi.stream.is_some() {
                        drop(pi);
                        let _ = conn.shutdown(Shutdown::Both);
                        continue;
                    }
                    let _ = conn.set_nodelay(true);
                    pi.stream = Some(Arc::new(conn));
                    pi.dial_fails = 0;
                    pi.next_dial_ms = wall_now_ms();
                }
            }
        }
        if shared.stop.wait_timeout(Duration::from_millis(50)) {
            break;
        }
    }
}

fn encode_client_response(id: u64, resp: &Response) -> Result<Vec<u8>> {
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

fn decode_client_response(kind: ClientKind, f: ClientResponseView<'_>) -> Result<Response> {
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

// ---------------------------------------------------------------------------
// NetNode
// ---------------------------------------------------------------------------

/// One TCP transport node: a Raft [`Node`] plus peer/client listeners, a
/// dialer, per-peer senders and a pump API. Node state is only ever touched by
/// the caller of [`NetNode::pump`] (or [`NetCluster`]'s serialized pump path).
pub struct NetNode {
    id: NodeId,
    port: u16,
    client_port: u16,
    dirname: PathBuf,
    node: Node,
    fsm: Arc<FurnaceStateMachine>,
    db: Option<DB>,
    config: Config,
    shared: Arc<NetShared>,
    dialer: Option<DialerFn>,
    stop_done: bool,
    close_done: bool,
}

/// Opens a TCP transport node backed by an on-disk KV database at `dirname`
/// (reopening persisted raft state when present).
///
/// `peer_addrs` maps every initial peer id to its dial address; self is
/// ignored. The node is not listening until [`NetNode::start`].
pub fn open_net_node(
    id: NodeId,
    dirname: impl AsRef<Path>,
    port: u16,
    client_port: u16,
    peer_addrs: &HashMap<NodeId, String>,
    config: Config,
    seed: u64,
) -> Result<NetNode> {
    let dirname = dirname.as_ref().to_path_buf();
    fs::create_dir_all(&dirname).map_err(io_err)?;
    let db = DB::open(&dirname, Options::for_tests()).map_err(Error::Kv)?;
    let store: Arc<dyn KvStore> = Arc::new(DbStore::from_db(&db));
    let fsm = match FurnaceStateMachine::new(store.clone()) {
        Ok(f) => Arc::new(f),
        Err(e) => {
            let _ = db.close();
            return Err(e);
        }
    };
    let mut ids: Vec<NodeId> = peer_addrs.keys().copied().filter(|p| *p != id).collect();
    ids.sort_unstable();
    let max_items = config.send_queue_items;
    let max_bytes = config.send_queue_bytes;
    let mut peers = HashMap::with_capacity(ids.len());
    for pid in &ids {
        let addr = peer_addrs.get(pid).cloned().unwrap_or_default();
        peers.insert(*pid, Arc::new(Peer::new(*pid, addr, max_items, max_bytes)));
    }
    let sm: Arc<dyn StateMachine> = fsm.clone();
    let node = match Node::open(id, &ids, config.clone(), sm, store, seed, wall_now_ms()) {
        Ok(n) => n,
        Err(e) => {
            let _ = db.close();
            return Err(e);
        }
    };
    let shared = Arc::new(NetShared {
        id,
        config: config.clone(),
        running: AtomicBool::new(false),
        stopped: AtomicBool::new(false),
        stop: StopToken::new(),
        peers: RwLock::new(peers),
        synced_voters: Mutex::new(None),
        addr_rejects: AtomicU64::new(0),
        rx_chunk_drops: AtomicU64::new(0),
        inbox: Mutex::new(Vec::new()),
        tracker: Mutex::new(Tracker {
            accepting: false,
            conns: HashMap::new(),
            handles: Vec::new(),
            next_conn_id: 1,
        }),
        client: Mutex::new(ClientState {
            inbox: VecDeque::new(),
            waiters: HashMap::new(),
            slots: HashMap::new(),
            next_slot: 1,
        }),
        client_cv: Condvar::new(),
    });
    Ok(NetNode {
        id,
        port,
        client_port,
        dirname,
        node,
        fsm,
        db: Some(db),
        config,
        shared,
        dialer: None,
        stop_done: false,
        close_done: false,
    })
}

impl NetNode {
    /// Node id.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Configured peer listen port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Configured client listen port (0 = disabled).
    pub fn client_port(&self) -> u16 {
        self.client_port
    }

    /// Borrows the underlying Raft node.
    pub fn node(&self) -> &Node {
        &self.node
    }

    /// Mutably borrows the underlying Raft node.
    pub fn node_mut(&mut self) -> &mut Node {
        &mut self.node
    }

    /// Installs a custom dialer used by the dial loop (must be called before
    /// [`NetNode::start`]). The dialer should respect `stop` for prompt
    /// shutdown.
    pub fn set_dialer<F>(&mut self, dialer: F)
    where
        F: Fn(&str, &StopToken) -> io::Result<TcpStream> + Send + Sync + 'static,
    {
        self.dialer = Some(Arc::new(dialer));
    }

    /// Reports whether the transport currently tracks a peer for `id`.
    pub fn has_peer(&self, id: NodeId) -> bool {
        read_lock(&self.shared.peers).contains_key(&id)
    }

    /// Count of chunked-transfer reassembly failures.
    pub fn rx_chunk_drops(&self) -> u64 {
        self.shared.rx_chunk_drops.load(Ordering::SeqCst)
    }

    /// Count of unparseable membership addresses seen by membership sync.
    pub fn addr_rejects(&self) -> u64 {
        self.shared.addr_rejects.load(Ordering::SeqCst)
    }

    /// Binds the peer listener and optional client listener and starts the
    /// accept/dialer/sender threads.
    ///
    /// Calling `start` again while running is a no-op; starting after `stop`
    /// fails with [`Error::NodeStopped`].
    pub fn start(&mut self) -> Result<()> {
        if self.stop_done {
            return Err(Error::NodeStopped);
        }
        if self.shared.running.load(Ordering::SeqCst) {
            return Ok(());
        }
        let ln =
            TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], self.port))).map_err(io_err)?;
        ln.set_nonblocking(true).map_err(io_err)?;
        let cln = if self.client_port != 0 {
            let l = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], self.client_port)))
                .map_err(io_err)?;
            l.set_nonblocking(true).map_err(io_err)?;
            Some(l)
        } else {
            None
        };

        {
            let mut tr = lock(&self.shared.tracker);
            tr.accepting = true;
        }
        self.shared.running.store(true, Ordering::SeqCst);
        if !self
            .shared
            .spawn_tracked(move |sh| accept_loop(sh, ln, false))
        {
            self.shared.running.store(false, Ordering::SeqCst);
            return Err(Error::NodeStopped);
        }
        if let Some(cln) = cln {
            if !self
                .shared
                .spawn_tracked(move |sh| accept_loop(sh, cln, true))
            {
                self.shared.running.store(false, Ordering::SeqCst);
                return Err(Error::NodeStopped);
            }
        }
        let dialer = self.dialer.take();
        if !self.shared.spawn_tracked(move |sh| dial_loop(sh, dialer)) {
            self.shared.running.store(false, Ordering::SeqCst);
            return Err(Error::NodeStopped);
        }

        let peers = {
            let guard = write_lock(&self.shared.peers);
            let mut list: Vec<Arc<Peer>> = guard.values().cloned().collect();
            list.sort_by_key(|p| p.id);
            list
        };
        for p in peers {
            start_sender(&self.shared, &p);
        }
        Ok(())
    }

    /// Stops all threads/listeners/sockets and drains queues. Idempotent and
    /// safe to call whether or not `start` ran.
    pub fn stop(&mut self) {
        if self.stop_done {
            return;
        }
        self.stop_done = true;
        let shared = self.shared.clone();
        shared.stopped.store(true, Ordering::SeqCst);
        shared.running.store(false, Ordering::SeqCst);
        shared.stop.stop();

        let (handles, conns) = {
            let mut tr = lock(&shared.tracker);
            tr.accepting = false;
            let handles = std::mem::take(&mut tr.handles);
            let conns: Vec<Arc<TcpStream>> = tr.conns.values().cloned().collect();
            (handles, conns)
        };
        for c in &conns {
            let _ = c.shutdown(Shutdown::Both);
        }
        {
            let _guard = lock(&shared.client);
            shared.client_cv.notify_all();
        }

        let sender_handles = {
            let guard = write_lock(&shared.peers);
            let mut list = Vec::new();
            for p in guard.values() {
                if let Some(h) = shutdown_peer(p) {
                    list.push(h);
                }
            }
            list
        };
        for h in handles {
            let _ = h.join();
        }
        for h in sender_handles {
            let _ = h.join();
        }

        {
            let mut inbox = lock(&shared.inbox);
            inbox.clear();
        }
        {
            let mut cs = lock(&shared.client);
            cs.inbox.clear();
            cs.waiters.clear();
            cs.slots.clear();
            shared.client_cv.notify_all();
        }
    }

    /// Stops the node, closes its Raft node/state-machine handles and its
    /// owned on-disk database. Idempotent.
    pub fn close(&mut self) {
        if self.close_done {
            return;
        }
        self.close_done = true;
        self.stop();
        self.node.close();
        if let Some(db) = self.db.take() {
            let _ = db.close();
        }
        let _ = &self.fsm;
        let _ = &self.dirname;
        let _ = &self.config;
    }

    fn sync_membership(&mut self) -> Result<()> {
        let voters_index = self.node.voters_index;
        {
            let synced = lock(&self.shared.synced_voters);
            if *synced == Some(voters_index) {
                return Ok(());
            }
        }
        let mut peers_guard = match self.shared.peers.try_write() {
            Ok(g) => g,
            Err(TryLockError::WouldBlock) => return Ok(()),
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let mut ids: Vec<NodeId> = self.node.voter_addrs.keys().copied().collect();
        ids.sort_unstable();
        for pid in ids {
            if pid == self.id || peers_guard.contains_key(&pid) {
                continue;
            }
            let addr_bytes = match self.node.voter_addrs.get(&pid) {
                Some(a) => a,
                None => continue,
            };
            let addr = match std::str::from_utf8(addr_bytes)
                .ok()
                .and_then(|s| parse_peer_addr(s).ok())
            {
                Some(a) => a,
                None => {
                    self.shared.addr_rejects.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
            };
            let max_items = self.config.send_queue_items;
            let max_bytes = self.config.send_queue_bytes;
            let p = Arc::new(Peer::new(pid, addr, max_items, max_bytes));
            start_sender(&self.shared, &p);
            peers_guard.insert(pid, p);
        }
        let mut drop_ids: Vec<NodeId> = peers_guard
            .keys()
            .copied()
            .filter(|pid| !self.node.voter_addrs.contains_key(pid))
            .collect();
        drop_ids.sort_unstable();
        let mut dropped = Vec::new();
        for pid in drop_ids {
            if let Some(p) = peers_guard.remove(&pid) {
                dropped.push(p);
            }
        }
        {
            let mut synced = lock(&self.shared.synced_voters);
            *synced = Some(voters_index);
        }
        drop(peers_guard);
        for p in dropped {
            if let Some(h) = shutdown_peer(&p) {
                let _ = h.join();
            }
        }
        Ok(())
    }

    fn pump_client_requests(&mut self) {
        let pending: Vec<PendingClient> = {
            let mut cs = lock(&self.shared.client);
            cs.inbox.drain(..).collect()
        };
        for p in pending {
            let req = match p.kind {
                ClientKind::Read => Request {
                    kind: RequestKind::Read,
                    command: p.body,
                },
                ClientKind::Write => Request {
                    kind: RequestKind::Write,
                    command: p.body,
                },
                ClientKind::Status => Request {
                    kind: RequestKind::Status,
                    command: Vec::new(),
                },
            };
            if self.node.local_client_request(p.id, &req).is_err() {
                self.node.abort_client(p.id);
            }
        }
    }

    fn deliver_client_responses(&mut self) {
        let resps = self.node.take_responses();
        for r in resps {
            let frame_res = encode_client_response(r.id, &r.response);
            let mut cs = lock(&self.shared.client);
            if let Some(slot_id) = cs.waiters.remove(&r.id) {
                if let Ok(frame) = frame_res {
                    if let Some(slot) = cs.slots.get_mut(&slot_id) {
                        slot.frame = Some(frame);
                    }
                }
                self.shared.client_cv.notify_all();
                drop(cs);
                continue;
            }
            drop(cs);
            self.node.responses.push(r);
        }
    }

    /// Drains the network inbox into the node, injects client-port requests,
    /// ticks the node, syncs transport membership, enqueues outbox envelopes,
    /// and hands completed client responses to waiting connections.
    ///
    /// Callers must pump at least every `Config::tick_ms` or timeouts stretch
    /// by the pump gap.
    pub fn pump(&mut self) -> Result<()> {
        let arrived = self.shared.drain_inbox();
        for env in arrived {
            self.node.receive(env);
        }
        self.pump_client_requests();
        self.node.tick(wall_now_ms())?;
        self.sync_membership()?;
        let out = self.node.take_outbox();
        for env in out {
            self.shared.send(&env);
        }
        self.deliver_client_responses();
        Ok(())
    }
}

impl Drop for NetNode {
    fn drop(&mut self) {
        self.close();
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// TCP client for the client-port protocol. Connect to any node; followers
/// forward through Raft. On transport failure or an abort answer the caller
/// retries with the SAME request id so the leader dedup cache makes retries
/// at-most-once.
pub struct Client {
    addr: String,
    conn: Option<TcpStream>,
    next_id: u64,
    attempt_timeout: Duration,
}

impl Client {
    /// Creates a client session whose request ids derive from `id_base`
    /// (alias for [`Client::open`]).
    pub fn new(addr: impl Into<String>, id_base: u64) -> Result<Self> {
        Self::open(addr, id_base)
    }

    /// Creates a client session whose request ids derive from `id_base`.
    /// `id_base` must be nonzero and unique per session.
    pub fn open(addr: impl Into<String>, id_base: u64) -> Result<Self> {
        if id_base == 0 {
            return Err(Error::InvalidClientId);
        }
        Ok(Self {
            addr: addr.into(),
            conn: None,
            next_id: id_base.wrapping_mul(0x9E3779B97F4A7C15) | 1,
            attempt_timeout: CLIENT_ATTEMPT_TIMEOUT,
        })
    }

    /// Sets the per-attempt I/O deadline (zero uses the 2s default).
    pub fn set_attempt_timeout(&mut self, timeout: Duration) {
        self.attempt_timeout = timeout;
    }

    fn drop_conn(&mut self) {
        if let Some(c) = self.conn.take() {
            let _ = c.shutdown(Shutdown::Both);
        }
    }

    /// Drops the underlying connection (idempotent).
    pub fn close(&mut self) {
        self.drop_conn();
    }

    /// Sends one request over a fresh-or-reused connection, retrying with the
    /// same id up to `attempts` rounds (reconnect included). Abort answers
    /// count as retryable. Returns [`Error::ClientExhausted`] if all attempts
    /// fail.
    pub fn request(&mut self, kind: ClientKind, body: &[u8], attempts: i32) -> Result<Response> {
        if attempts <= 0 {
            return Err(Error::InvalidAttempts);
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(2);
        let timeout = if self.attempt_timeout.is_zero() {
            CLIENT_ATTEMPT_TIMEOUT
        } else {
            self.attempt_timeout
        };
        let frame = client_request_frame(id, kind, body)?;
        for attempt in 0..attempts {
            if self.conn.is_none() {
                match connect_client(&self.addr, Duration::from_secs(1)) {
                    Ok(conn) => self.conn = Some(conn),
                    Err(_) => continue,
                }
            }
            let stream = match self.conn.as_ref() {
                Some(s) => s,
                None => continue,
            };
            if stream.set_read_timeout(Some(timeout)).is_err() {
                self.drop_conn();
                continue;
            }
            if stream.set_write_timeout(Some(timeout)).is_err() {
                self.drop_conn();
                continue;
            }
            let stream = match self.conn.as_ref() {
                Some(s) => s,
                None => continue,
            };
            if write_frame(stream, &frame).is_err() {
                self.drop_conn();
                continue;
            }
            let rframe = match self.conn.as_ref().map(read_frame) {
                Some(Ok(f)) => f,
                _ => {
                    self.drop_conn();
                    continue;
                }
            };
            let parsed = match parse_client_response(&rframe) {
                Some(p) => p,
                None => {
                    self.drop_conn();
                    continue;
                }
            };
            if parsed.id != id {
                self.drop_conn();
                continue;
            }
            let resp = match decode_client_response(kind, parsed) {
                Ok(r) => r,
                Err(_) => {
                    self.drop_conn();
                    continue;
                }
            };
            if resp.kind == ResponseKind::Err
                && resp.err == ClientError::Abort
                && attempt + 1 < attempts
            {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            if let Some(s) = self.conn.as_ref() {
                let _ = s.set_read_timeout(None);
                let _ = s.set_write_timeout(None);
            }
            return Ok(resp);
        }
        Err(Error::ClientExhausted)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.drop_conn();
    }
}

/// Creates a client session (Go-style free function name).
pub fn open_client(addr: impl Into<String>, id_base: u64) -> Result<Client> {
    Client::open(addr, id_base)
}

fn connect_client(addr: &str, timeout: Duration) -> io::Result<TcpStream> {
    let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
    let mut last_err = io::Error::new(io::ErrorKind::InvalidInput, "raft: no address");
    for sa in addrs {
        match TcpStream::connect_timeout(&sa, timeout) {
            Ok(s) => return Ok(s),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Extracts the applied entry index embedded in a write response body (the
/// leading u64 LE, requiring at least 8 bytes).
pub fn write_response_index(response: &Response) -> Option<Index> {
    if response.kind != ResponseKind::Write || response.data.len() < 8 {
        return None;
    }
    furnacedb_kv::util::get_u64_le(&response.data, 0)
}

// ---------------------------------------------------------------------------
// NetCluster
// ---------------------------------------------------------------------------

struct ClusterState {
    nodes: HashMap<NodeId, NetNode>,
    dirs: HashMap<NodeId, PathBuf>,
    down: HashSet<NodeId>,
    next_req_id: u64,
}

struct PumpControl {
    stop: Option<Arc<AtomicBool>>,
    done: Option<JoinHandle<()>>,
}

struct NetClusterInner {
    base_dir: PathBuf,
    seed: u64,
    config: Config,
    size: usize,
    port_base: u16,
    state: Mutex<ClusterState>,
    pump: Mutex<PumpControl>,
}

impl NetClusterInner {
    fn sorted_ids_locked(st: &ClusterState) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = st.nodes.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    fn leader_locked(st: &ClusterState) -> Option<NodeId> {
        let mut found = None;
        for id in Self::sorted_ids_locked(st) {
            if let Some(n) = st.nodes.get(&id) {
                if n.node.is_leader() {
                    if found.is_some() {
                        return None;
                    }
                    found = Some(id);
                }
            }
        }
        found
    }

    fn pump_all_locked(st: &mut ClusterState) -> Result<()> {
        for id in Self::sorted_ids_locked(st) {
            if let Some(n) = st.nodes.get_mut(&id) {
                n.pump()?;
            }
        }
        Ok(())
    }

    fn pump_all(&self) -> Result<()> {
        let mut st = lock(&self.state);
        Self::pump_all_locked(&mut st)
    }

    fn client_port(&self, id: NodeId) -> u16 {
        self.port_base
            .wrapping_add(CLIENT_PORT_OFFSET)
            .wrapping_add(id as u16)
    }
}

/// Wall-clock-driven cluster over loopback TCP: same scenarios as the
/// deterministic simulator, with real sockets, threads and timeouts.
pub struct NetCluster {
    inner: Arc<NetClusterInner>,
}

/// Opens `n` nodes (ids `1..=n`) on peer ports `port_base+1..+n` and client
/// ports `port_base+ClientPortOffset+1..+n`.
pub fn open_net_cluster(
    base_dir: impl AsRef<Path>,
    n: usize,
    port_base: u16,
    config: Config,
    seed: u64,
) -> Result<NetCluster> {
    if n < 1 {
        return Err(Error::InvalidClusterSize);
    }
    let base_dir = base_dir.as_ref().to_path_buf();
    fs::create_dir_all(&base_dir).map_err(io_err)?;
    let inner = Arc::new(NetClusterInner {
        base_dir: base_dir.clone(),
        seed,
        config,
        size: n,
        port_base,
        state: Mutex::new(ClusterState {
            nodes: HashMap::new(),
            dirs: HashMap::new(),
            down: HashSet::new(),
            next_req_id: 1,
        }),
        pump: Mutex::new(PumpControl {
            stop: None,
            done: None,
        }),
    });
    let mut addrs = HashMap::with_capacity(n);
    for id in 1..=n as NodeId {
        addrs.insert(id, loopback_addr(port_base.wrapping_add(id as u16)));
    }
    for id in 1..=n as NodeId {
        if let Err(e) = add_net_cluster_node(&inner, id, &addrs) {
            {
                let mut st = lock(&inner.state);
                let nodes: Vec<NetNode> = st.nodes.drain().map(|(_, v)| v).collect();
                st.dirs.clear();
                st.down.clear();
                drop(st);
                for mut node in nodes {
                    node.close();
                }
            }
            return Err(e);
        }
    }
    Ok(NetCluster { inner })
}

fn add_net_cluster_node(
    inner: &Arc<NetClusterInner>,
    id: NodeId,
    addrs: &HashMap<NodeId, String>,
) -> Result<()> {
    let dirname = inner.base_dir.join(format!("n{id}"));
    fs::create_dir_all(&dirname).map_err(io_err)?;
    let mut node = open_net_node(
        id,
        &dirname,
        inner.port_base.wrapping_add(id as u16),
        inner.client_port(id),
        addrs,
        inner.config.clone(),
        inner.seed.wrapping_add(id),
    )?;
    if let Err(e) = node.start() {
        node.close();
        return Err(e);
    }
    let mut st = lock(&inner.state);
    st.dirs.insert(id, dirname);
    st.nodes.insert(id, node);
    Ok(())
}

impl NetCluster {
    /// Associated constructor mirroring [`open_net_cluster`].
    pub fn open(
        base_dir: impl AsRef<Path>,
        n: usize,
        port_base: u16,
        config: Config,
        seed: u64,
    ) -> Result<Self> {
        open_net_cluster(base_dir, n, port_base, config, seed)
    }

    /// Client-port number for node `id`.
    pub fn client_port(&self, id: NodeId) -> u16 {
        self.inner.client_port(id)
    }

    /// Loopback dial address of node `id`'s client port.
    pub fn client_addr(&self, id: NodeId) -> String {
        loopback_addr(self.client_port(id))
    }

    /// Starts a dedicated pump thread for pure client-port tests. Exclusive
    /// with harness mutators and readers; call [`NetCluster::stop_pumps`]
    /// before calling any of those or [`NetCluster::close`].
    pub fn start_pumps(&self) {
        let mut pc = lock(&self.inner.pump);
        if pc.stop.is_some() {
            return;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let inner = self.inner.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                if inner.pump_all().is_err() {
                    break;
                }
                for _ in 0..2 {
                    if stop_thread.load(Ordering::SeqCst) {
                        break;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            }
        });
        pc.stop = Some(stop);
        pc.done = Some(handle);
    }

    /// Stops the dedicated pump thread if running (idempotent).
    pub fn stop_pumps(&self) {
        let (stop, done) = {
            let mut pc = lock(&self.inner.pump);
            (pc.stop.take(), pc.done.take())
        };
        if let Some(stop) = stop {
            stop.store(true, Ordering::SeqCst);
        }
        if let Some(done) = done {
            let _ = done.join();
        }
    }

    /// Stops pumps and closes all live transport nodes.
    pub fn close(&self) {
        self.stop_pumps();
        let nodes: Vec<NetNode> = {
            let mut st = lock(&self.inner.state);
            let nodes: Vec<NetNode> = st.nodes.drain().map(|(_, v)| v).collect();
            st.dirs.clear();
            st.down.clear();
            nodes
        };
        for mut n in nodes {
            n.close();
        }
    }

    /// Pumps every live node once (network in, tick, network out).
    pub fn pump_all(&self) -> Result<()> {
        self.inner.pump_all()
    }

    /// Returns the live leader id when exactly one node considers itself
    /// leader.
    pub fn leader(&self) -> Option<NodeId> {
        let st = lock(&self.inner.state);
        NetClusterInner::leader_locked(&st)
    }

    /// Polls (pumping) until a single leader emerges or `deadline_ms`
    /// elapses.
    pub fn run_until_leader(&self, deadline_ms: u64) -> Result<NodeId> {
        let end = wall_now_ms() + deadline_ms as i64;
        while wall_now_ms() < end {
            if let Some(id) = self.leader() {
                return Ok(id);
            }
            self.pump_all()?;
            thread::sleep(Duration::from_millis(2));
        }
        Err(Error::NoLeader)
    }

    /// Proposes a write command on the current leader.
    pub fn propose(&self, command: &[u8]) -> Result<Proposal> {
        let mut st = lock(&self.inner.state);
        let lid = NetClusterInner::leader_locked(&st).ok_or(Error::NoLeader)?;
        let id = st.next_req_id;
        st.next_req_id += 1;
        let nd = st.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
        let idx = match nd.node.propose(command, LOCAL_CLIENT, id) {
            Ok(idx) => idx,
            Err(Error::NotLeader) => return Err(Error::NoLeader),
            Err(e) => return Err(e),
        };
        Ok(Proposal {
            leader: lid,
            index: idx,
            id,
        })
    }

    /// Polls (pumping) until some live node has committed `index`.
    pub fn wait_committed(&self, index: Index, deadline_ms: u64) -> Result<()> {
        let end = wall_now_ms() + deadline_ms as i64;
        while wall_now_ms() < end {
            let found = {
                let st = lock(&self.inner.state);
                NetClusterInner::sorted_ids_locked(&st)
                    .into_iter()
                    .any(|id| {
                        st.nodes
                            .get(&id)
                            .map(|n| n.node.log.commit_index >= index)
                            .unwrap_or(false)
                    })
            };
            if found {
                return Ok(());
            }
            self.pump_all()?;
            thread::sleep(Duration::from_millis(2));
        }
        Err(Error::Timeout)
    }

    /// Polls until a quorum of the leader's current config (among live nodes)
    /// has applied `index`.
    pub fn wait_applied(&self, index: Index, deadline_ms: u64) -> Result<()> {
        let end = wall_now_ms() + deadline_ms as i64;
        while wall_now_ms() < end {
            let done = {
                let st = lock(&self.inner.state);
                let mut done = false;
                if let Some(lid) = NetClusterInner::leader_locked(&st) {
                    if let Some(ldr) = st.nodes.get(&lid) {
                        let quorum = ldr.node.cluster_size() / 2 + 1;
                        let mut checked = 0usize;
                        let mut all = true;
                        for id in NetClusterInner::sorted_ids_locked(&st) {
                            if !ldr.node.voter_addrs.contains_key(&id) {
                                continue;
                            }
                            checked += 1;
                            if let Some(n) = st.nodes.get(&id) {
                                if n.node.applied_index < index {
                                    all = false;
                                }
                            } else {
                                all = false;
                            }
                        }
                        if checked >= quorum && all {
                            done = true;
                        }
                    }
                }
                done
            };
            if done {
                return Ok(());
            }
            self.pump_all()?;
            thread::sleep(Duration::from_millis(2));
        }
        Err(Error::Timeout)
    }

    /// Proposes a single-step voter add on the current leader.
    pub fn propose_conf_add(&self, node: NodeId, addr: &[u8]) -> Result<ConfResult> {
        self.propose_conf(ConfOp::Add, node, addr)
    }

    /// Proposes a single-step voter remove on the current leader.
    pub fn propose_conf_remove(&self, node: NodeId) -> Result<ConfResult> {
        self.propose_conf(ConfOp::Remove, node, &[])
    }

    fn propose_conf(&self, op: ConfOp, node: NodeId, addr: &[u8]) -> Result<ConfResult> {
        let mut st = lock(&self.inner.state);
        let lid = NetClusterInner::leader_locked(&st).ok_or(Error::NoLeader)?;
        let id = st.next_req_id;
        st.next_req_id += 1;
        let nd = st.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
        let idx = match nd
            .node
            .propose_conf_change(op, node, addr, LOCAL_CLIENT, id)
        {
            Ok(idx) => idx,
            Err(Error::NotLeader) => return Err(Error::NoLeader),
            Err(e) => return Err(e),
        };
        Ok(ConfResult {
            leader: lid,
            index: idx,
        })
    }

    /// Returns a sorted copy of the current leader's voter list.
    pub fn current_voters(&self) -> Result<Vec<Voter>> {
        let st = lock(&self.inner.state);
        let lid = NetClusterInner::leader_locked(&st).ok_or(Error::NoLeader)?;
        Ok(st
            .nodes
            .get(&lid)
            .map(|n| n.node.voters())
            .unwrap_or_default())
    }

    /// Opens a transport node as a NON-voter seeded with `initial_voters` on
    /// port `port_base+id`. It follows passively until a committed conf
    /// change admits it.
    pub fn join_node(&self, id: NodeId, initial_voters: &[Voter]) -> Result<()> {
        let mut st = lock(&self.inner.state);
        if st.nodes.contains_key(&id) {
            return Err(Error::AlreadyUp);
        }
        st.down.remove(&id);
        let dirname = self.inner.base_dir.join(format!("n{id}"));
        fs::create_dir_all(&dirname).map_err(io_err)?;
        let existed = st.dirs.contains_key(&id);
        st.dirs.insert(id, dirname.clone());
        let cleanup = |st: &mut ClusterState| {
            if !existed {
                st.dirs.remove(&id);
            }
        };
        // Seed the voter table on disk first: Node::open prefers persisted
        // voters over static args, so the joining node opens without a
        // self-vote.
        let seed_res: Result<()> = (|| {
            let seed_db = DB::open(&dirname, Options::for_tests()).map_err(Error::Kv)?;
            let store = DbStore::from_db(&seed_db);
            let r = save_voters(&store, 0, initial_voters);
            drop(store);
            let close_r = seed_db.close();
            r?;
            close_r.map_err(Error::Kv)
        })();
        if let Err(e) = seed_res {
            cleanup(&mut st);
            return Err(e);
        }
        let mut addrs = HashMap::new();
        for nid in NetClusterInner::sorted_ids_locked(&st) {
            addrs.insert(
                nid,
                loopback_addr(self.inner.port_base.wrapping_add(nid as u16)),
            );
        }
        let node_res = open_net_node(
            id,
            &dirname,
            self.inner.port_base.wrapping_add(id as u16),
            self.inner.client_port(id),
            &addrs,
            self.inner.config.clone(),
            self.inner.seed.wrapping_add(id),
        );
        let mut node = match node_res {
            Ok(n) => n,
            Err(e) => {
                cleanup(&mut st);
                return Err(e);
            }
        };
        if let Err(e) = node.start() {
            node.close();
            cleanup(&mut st);
            return Err(e);
        }
        st.nodes.insert(id, node);
        Ok(())
    }

    /// Performs a direct (possibly stale) read from one node's state machine.
    pub fn read_local(&self, id: NodeId, command: &[u8]) -> Result<Vec<u8>> {
        let st = lock(&self.inner.state);
        let n = st.nodes.get(&id).ok_or(Error::UnknownNode)?;
        n.fsm.read(command)
    }

    /// Performs a full linearizable read from the current leader.
    pub fn read_on_leader(&self, command: &[u8], deadline_ms: u64) -> Result<Vec<u8>> {
        let id = {
            let mut st = lock(&self.inner.state);
            let lid = NetClusterInner::leader_locked(&st).ok_or(Error::NoLeader)?;
            let id = st.next_req_id;
            st.next_req_id += 1;
            let nd = st.nodes.get_mut(&lid).ok_or(Error::NoLeader)?;
            match nd.node.client_read(command, LOCAL_CLIENT, id) {
                Ok(()) => {}
                Err(Error::NotLeader) => return Err(Error::NoLeader),
                Err(e) => return Err(e),
            }
            id
        };
        enum Outcome {
            Pending,
            Ok,
            Aborted,
            Unexpected,
        }
        let end = wall_now_ms() + deadline_ms as i64;
        while wall_now_ms() < end {
            self.pump_all()?;
            thread::sleep(Duration::from_millis(2));
            let (outcome, out) = {
                let mut st = lock(&self.inner.state);
                let mut outcome = Outcome::Pending;
                let mut out = Vec::new();
                for nid in NetClusterInner::sorted_ids_locked(&st) {
                    let resps = match st.nodes.get_mut(&nid) {
                        Some(n) => n.node.take_responses(),
                        None => continue,
                    };
                    for r in resps {
                        if !matches!(outcome, Outcome::Pending) || r.id != id {
                            continue;
                        }
                        if r.response.kind == ResponseKind::Read {
                            out = r.response.data.clone();
                            outcome = Outcome::Ok;
                        } else if r.response.kind == ResponseKind::Err {
                            outcome = Outcome::Aborted;
                        } else {
                            outcome = Outcome::Unexpected;
                        }
                    }
                }
                (outcome, out)
            };
            match outcome {
                Outcome::Pending => {}
                Outcome::Ok => return Ok(out),
                Outcome::Aborted => return Err(Error::Aborted),
                Outcome::Unexpected => return Err(Error::UnexpectedResponse),
            }
        }
        Err(Error::Timeout)
    }

    /// Crashes a node: stops threads, closes handles and its DB, and keeps
    /// its on-disk directory for restart.
    pub fn kill(&self, id: NodeId) -> Result<()> {
        let node = {
            let mut st = lock(&self.inner.state);
            let node = match st.nodes.remove(&id) {
                Some(n) => n,
                None => return Err(Error::UnknownNode),
            };
            st.down.insert(id);
            node
        };
        let mut node = node;
        node.close();
        Ok(())
    }

    /// Restarts a killed node from its persisted on-disk state on the same
    /// port.
    pub fn restart(&self, id: NodeId) -> Result<()> {
        let mut st = lock(&self.inner.state);
        if st.nodes.contains_key(&id) {
            return Err(Error::AlreadyUp);
        }
        st.down.remove(&id);
        let dirname = match st.dirs.get(&id) {
            Some(d) => d.clone(),
            None => return Err(Error::UnknownNode),
        };
        let mut addrs = HashMap::new();
        for pid in 1..=self.inner.size as NodeId {
            addrs.insert(
                pid,
                loopback_addr(self.inner.port_base.wrapping_add(pid as u16)),
            );
        }
        let mut node = open_net_node(
            id,
            &dirname,
            self.inner.port_base.wrapping_add(id as u16),
            self.inner.client_port(id),
            &addrs,
            self.inner.config.clone(),
            self.inner.seed.wrapping_add(id),
        )?;
        if let Err(e) = node.start() {
            node.close();
            return Err(e);
        }
        st.nodes.insert(id, node);
        Ok(())
    }
}

impl Drop for NetCluster {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{encode_get, encode_set};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU16, AtomicU64};
    use std::sync::mpsc;

    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);
    // Each test reserves a 512-port range (client ports use +500..+504),
    // keeping parallel test clusters collision-free.
    static NEXT_PORT_BASE: AtomicU16 = AtomicU16::new(20000);

    fn alloc_port_base() -> u16 {
        NEXT_PORT_BASE.fetch_add(512, Ordering::SeqCst)
    }

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "furnacedb-raft-net-{}-{}-{}",
                tag,
                std::process::id(),
                n
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn net_test_config() -> Config {
        // Loopback tests run wall-clock Raft over real sockets/threads, unlike
        // the deterministic simulator. `Config::for_tests()`'s 40-80ms
        // election window is shorter than one initial dial-backoff retry
        // (100ms full jitter + 50ms poll) and shorter than scheduler pauses
        // on loaded runners, so a follower can expire before its outbound
        // stream dials and force a spurious re-election mid-request. Give
        // heartbeats and startup/reconnect dials ample wall-clock headroom.
        let mut cfg = Config::for_tests();
        cfg.election_timeout_min_ms = 500;
        cfg.election_timeout_max_ms = 1000;
        cfg.heartbeat_interval_ms = 50;
        cfg.client_timeout_ms = 500;
        cfg
    }

    fn open_test_net_cluster(dir: &TempDir, n: usize, port_base: u16) -> NetCluster {
        open_net_cluster(
            dir.path().join("net"),
            n,
            port_base,
            net_test_config(),
            9000,
        )
        .unwrap()
    }

    /// Retries writes that observed a transient leaderless window (a wall-
    /// clock re-election), pumping until a leader emerges again.
    fn propose_with_retry(c: &NetCluster, command: &[u8], deadline_ms: u64) -> Proposal {
        let deadline = Instant::now() + Duration::from_millis(deadline_ms);
        loop {
            match c.propose(command) {
                Ok(p) => return p,
                Err(Error::NoLeader) if Instant::now() < deadline => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    let _ = c.run_until_leader(remaining.as_millis() as u64);
                }
                Err(e) => panic!("propose failed: {e}"),
            }
        }
    }

    /// Linearizable read that retries on a leadership change (`Aborted` /
    /// `NoLeader`), which ReadIndex reports instead of serving a stale answer.
    fn read_on_leader_with_retry(c: &NetCluster, command: &[u8], deadline_ms: u64) -> Vec<u8> {
        let deadline = Instant::now() + Duration::from_millis(deadline_ms);
        loop {
            match c.read_on_leader(command, 2000) {
                Ok(data) => {
                    if net_decode_found(&data).is_some() {
                        return data;
                    }
                    if Instant::now() >= deadline {
                        return data;
                    }
                    // A newly elected leader can serve an empty read before its
                    // state machine has applied the committed write. Pump and retry
                    // until the expected value is visible (or deadline expires).
                    let _ = c.pump_all();
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e @ (Error::Aborted | Error::NoLeader)) => {
                    if Instant::now() < deadline {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        let _ = c.run_until_leader(remaining.as_millis() as u64);
                    } else {
                        panic!("read_on_leader failed: {e}");
                    }
                }
                Err(e) => panic!("read_on_leader failed: {e}"),
            }
        }
    }

    fn net_decode_found(data: &[u8]) -> Option<Vec<u8>> {
        if data.is_empty() || data[0] == 0 {
            return None;
        }
        let (vl, n) = furnacedb_kv::util::decode_uvarint(&data[1..]).ok()?;
        let s = furnacedb_kv::util::checked_slice(data, 1 + n, vl).ok()?;
        Some(s.to_vec())
    }

    fn first_node_not(size: usize, id: NodeId) -> NodeId {
        for nid in 1..=size as NodeId {
            if nid != id {
                return nid;
            }
        }
        0
    }

    fn node_is_voter(c: &NetCluster, id: NodeId) -> bool {
        let st = lock(&c.inner.state);
        st.nodes
            .get(&id)
            .map(|n| n.node.is_voter())
            .unwrap_or(false)
    }

    fn current_leader_has_peer(c: &NetCluster, peer: NodeId) -> Option<bool> {
        let st = lock(&c.inner.state);
        let lid = NetClusterInner::leader_locked(&st)?;
        st.nodes.get(&lid).map(|n| n.has_peer(peer))
    }

    #[test]
    fn net_dial_backoff_schedule_is_exponential_and_capped() {
        let cases: &[(u32, u64)] = &[
            (0, 100),
            (1, 200),
            (2, 400),
            (5, 3200),
            (6, 5000),
            (100, 5000),
            (u32::MAX, 5000),
        ];
        for (fails, want) in cases {
            assert_eq!(dial_backoff_ms(*fails), *want, "fails={fails}");
        }
        for i in 0..8u32 {
            let cap_ms = dial_backoff_ms(i);
            for r in 0..50u64 {
                let s = dial_sleep_ms(i, r.wrapping_mul(0x9E3779B97F4A7C15).wrapping_add(i as u64));
                assert!(s <= cap_ms, "dial_sleep_ms({i},{r}) = {s} > cap {cap_ms}");
            }
        }
        assert_eq!(dial_sleep_ms(0, 0), 0);
    }

    #[test]
    fn net_send_queue_fifo_and_close_semantics() {
        let q = SendQueue::new(3, 1 << 20);
        for s in ["a", "bb", "ccc"] {
            assert_eq!(q.push(s.as_bytes().to_vec()), 0, "push {s}");
        }
        assert_eq!(q.push(b"dddd".to_vec()), 1);
        q.close();
        let mut got = Vec::new();
        while let Some(b) = q.pop() {
            got.push(String::from_utf8(b).unwrap());
        }
        assert_eq!(got, vec!["bb", "ccc", "dddd"]);
        assert_eq!(q.push(b"x".to_vec()), 1);
        q.close();
        assert_eq!(q.pop(), None);
        q.drain();
    }

    #[test]
    fn net_send_queue_byte_cap_sheds_oldest() {
        let q = SendQueue::new(1024, 10);
        assert_eq!(q.push(b"12345".to_vec()), 0);
        assert_eq!(q.push(b"12345678".to_vec()), 1);
        let first = q.pop().unwrap();
        assert_eq!(first, b"12345678");
        q.close();
        assert_eq!(q.pop(), None);
    }

    #[test]
    fn parse_peer_addr_good_and_bad() {
        let good = [
            ("127.0.0.1:9004", "127.0.0.1:9004"),
            ("10.0.0.2:1", "10.0.0.2:1"),
            ("::1:9004", "[::1]:9004"),
        ];
        for (input, want) in good {
            assert_eq!(parse_peer_addr(input).unwrap(), want, "input={input}");
        }
        let bad = [
            "",
            "host:9004",
            "127.0.0.1:",
            ":9004",
            "127.0.0.1:abc",
            "127.0.0.1:99999",
            "127.0.0.1",
        ];
        for input in bad {
            assert_eq!(
                parse_peer_addr(input),
                Err(Error::InvalidPeerAddr),
                "input={input}"
            );
        }
    }

    #[test]
    fn client_frame_helpers_roundtrip_and_reject_corruption() {
        for kind in [ClientKind::Read, ClientKind::Write, ClientKind::Status] {
            for body in [&b""[..], &b"payload"[..]] {
                let frame = client_request_frame(42, kind, body).unwrap();
                let view = parse_client_request(&frame).unwrap();
                assert_eq!(view.id, 42);
                assert_eq!(view.kind, kind);
                assert_eq!(view.body, body);
                assert_eq!(frame.len(), CLIENT_HEADER_LEN + body.len());
            }
        }
        assert_eq!(
            client_request_frame_with_kind(1, 9, &[]),
            Err(Error::Corruption)
        );
        let req_frame = client_request_frame(7, ClientKind::Write, b"ab").unwrap();
        let mut bad_tag = req_frame.clone();
        bad_tag[0] = 0;
        assert!(parse_client_request(&bad_tag).is_none());
        let mut bad_kind = req_frame.clone();
        bad_kind[9] = 3;
        assert!(parse_client_request(&bad_kind).is_none());
        let mut bad_len = req_frame.clone();
        bad_len[10] += 1;
        assert!(parse_client_request(&bad_len).is_none());
        assert!(parse_client_request(&req_frame[..CLIENT_HEADER_LEN - 1]).is_none());

        let resp_frame = client_response_frame(99, 1, &[2]).unwrap();
        let rv = parse_client_response(&resp_frame).unwrap();
        assert_eq!(rv.id, 99);
        assert_eq!(rv.result, 1);
        assert_eq!(rv.body, &[2][..]);
        let mut bad_result = resp_frame.clone();
        bad_result[9] = 2;
        assert!(parse_client_response(&bad_result).is_none());
    }

    #[test]
    fn net_three_nodes_elect_replicate_and_read() {
        let dir = TempDir::new("net3");
        let base = alloc_port_base();
        let c = open_test_net_cluster(&dir, 3, base);
        let lid = c.run_until_leader(30000).unwrap();
        assert!((1..=3).contains(&lid));
        for i in 0..5 {
            let k = format!("nk{i:03}");
            let v = format!("nv{i}");
            let op = encode_set(k.as_bytes(), v.as_bytes());
            let p = propose_with_retry(&c, &op, 30000);
            c.wait_committed(p.index, 30000).unwrap();
            c.wait_applied(p.index, 30000).unwrap();
            let got = read_on_leader_with_retry(&c, &encode_get(k.as_bytes()), 30000);
            let val = net_decode_found(&got);
            assert_eq!(val.as_deref(), Some(v.as_bytes()));
        }
    }

    #[test]
    fn net_leader_kill_fails_over_without_losing_committed_writes() {
        let dir = TempDir::new("netkill");
        let base = alloc_port_base();
        let c = open_test_net_cluster(&dir, 3, base);
        let p0 = c.run_until_leader(30000).unwrap();
        let p = propose_with_retry(&c, &encode_set(b"fk", b"fv"), 30000);
        c.wait_committed(p.index, 30000).unwrap();
        c.wait_applied(p.index, 30000).unwrap();
        c.kill(p0).unwrap();
        let p1 = c.run_until_leader(30000).unwrap();
        assert_ne!(p1, p0);
        let got = read_on_leader_with_retry(&c, &encode_get(b"fk"), 30000);
        assert_eq!(net_decode_found(&got).as_deref(), Some(&b"fv"[..]));
        c.restart(p0).unwrap();
        let p2 = c.run_until_leader(30000).unwrap();
        assert_eq!(p2, p1);
    }

    #[test]
    fn net_conf_change_adds_voter_over_the_wire() {
        let dir = TempDir::new("netadd");
        let port_base = alloc_port_base();
        let c = open_test_net_cluster(&dir, 3, port_base);
        c.run_until_leader(30000).unwrap();
        let p = c.propose(&encode_set(b"mk", b"mv")).unwrap();
        c.wait_committed(p.index, 30000).unwrap();
        c.wait_applied(p.index, 30000).unwrap();
        let voters = c.current_voters().unwrap();
        c.join_node(4, &voters).unwrap();
        assert!(!node_is_voter(&c, 4));
        let addr = format!("127.0.0.1:{}", port_base + 4);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !node_is_voter(&c, 4) && Instant::now() < deadline {
            // A load-induced leader change can overwrite an uncommitted conf
            // entry or lose one before the joiner applies it; keep re-proposing
            // on the current leader and verify the joiner's real voter table.
            // AlreadyVoter/in-flight/no-leader errors are expected while converging.
            if c.leader().is_some() {
                let _ = c.propose_conf_add(4, addr.as_bytes());
            }
            c.pump_all().unwrap();
            thread::sleep(Duration::from_millis(2));
        }
        assert!(node_is_voter(&c, 4), "joiner did not become a voter");
        let p2 = propose_with_retry(&c, &encode_set(b"mk2", b"mv2"), 30000);
        c.wait_committed(p2.index, 30000).unwrap();
        c.wait_applied(p2.index, 30000).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut got = c.read_local(4, &encode_get(b"mk2")).unwrap();
        while net_decode_found(&got).as_deref() != Some(&b"mv2"[..]) && Instant::now() < deadline {
            c.pump_all().unwrap();
            thread::sleep(Duration::from_millis(2));
            got = c.read_local(4, &encode_get(b"mk2")).unwrap();
        }
        assert_eq!(net_decode_found(&got).as_deref(), Some(&b"mv2"[..]));
        c.kill(4).unwrap();
        c.restart(4).unwrap();
        c.run_until_leader(30000).unwrap();
        assert!(node_is_voter(&c, 4), "membership did not survive restart");
    }

    #[test]
    fn net_conf_change_removes_voter_tears_down_transport() {
        let dir = TempDir::new("netrm");
        let base = alloc_port_base();
        let c = open_test_net_cluster(&dir, 3, base);
        c.run_until_leader(30000).unwrap();
        let lid = c.leader().expect("leader");
        let fid = first_node_not(3, lid);
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            let has = current_leader_has_peer(&c, fid);
            if has == Some(false) {
                break;
            }
            if has.is_some() {
                // Re-propose removal on each pumped round: under heavy load a
                // leader change can overwrite the uncommitted conf entry's
                // index with a noop. wait_committed(index)/wait_applied(index)
                // then return Ok even though the voter was never removed, so
                // check the real peer table and retry until it converges.
                // Already-applied/in-flight/no-leader errors are expected.
                let _ = c.propose_conf_remove(fid);
            }
            c.pump_all().unwrap();
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(current_leader_has_peer(&c, fid), Some(false));
        let p = propose_with_retry(&c, &encode_set(b"rk", b"rv"), 30000);
        c.wait_committed(p.index, 30000).unwrap();
        c.wait_applied(p.index, 30000).unwrap();
        c.kill(fid).unwrap();
        let leader = c.run_until_leader(30000).unwrap();
        assert_ne!(leader, fid);
    }

    #[test]
    fn net_node_lifecycle_starts_pumps_stops_cleanly() {
        let dir = TempDir::new("netlife");
        let mut n = open_net_node(
            1,
            dir.path().join("n1"),
            0,
            0,
            &HashMap::new(),
            net_test_config(),
            777,
        )
        .unwrap();
        n.start().unwrap();
        for i in 0..50 {
            n.pump().unwrap_or_else(|e| panic!("pump {i}: {e}"));
        }
        n.close();
    }

    #[test]
    fn net_client_port_serves_reads_writes_status_with_forwarding() {
        let dir = TempDir::new("netclient");
        let base = alloc_port_base();
        let c = open_test_net_cluster(&dir, 3, base);
        let lid = c.run_until_leader(30000).unwrap();
        let fid = first_node_not(3, lid);
        let lead_addr = c.client_addr(lid);
        let follow_addr = c.client_addr(fid);
        c.start_pumps();

        let mut lead_cli = Client::open(lead_addr, wall_now_ms() as u64).unwrap();
        let set = encode_set(b"ck", b"cv");
        let w = lead_cli.request(ClientKind::Write, &set, 200).unwrap();
        let idx = write_response_index(&w).expect("write response index");
        assert!(idx > 0);
        let r = lead_cli
            .request(ClientKind::Read, &encode_get(b"ck"), 200)
            .unwrap();
        assert_eq!(r.kind, ResponseKind::Read);
        assert_eq!(net_decode_found(&r.data).as_deref(), Some(&b"cv"[..]));
        let st = lead_cli.request(ClientKind::Status, &[], 200).unwrap();
        assert_eq!(st.kind, ResponseKind::Status);
        assert_eq!(st.status.leader, lid);

        let mut fcli =
            Client::open(follow_addr, (wall_now_ms() as u64) ^ 0xA5A5A5A5A5A5A5A5).unwrap();
        let set2 = encode_set(b"fk2", b"fv2");
        let w2 = fcli.request(ClientKind::Write, &set2, 200).unwrap();
        assert!(write_response_index(&w2).is_some());
        let r2 = fcli
            .request(ClientKind::Read, &encode_get(b"fk2"), 200)
            .unwrap();
        assert_eq!(r2.kind, ResponseKind::Read);
        assert_eq!(net_decode_found(&r2.data).as_deref(), Some(&b"fv2"[..]));
        c.stop_pumps();
    }

    #[test]
    fn net_open_client_validation() {
        assert_eq!(
            Client::open("127.0.0.1:1", 0).err(),
            Some(Error::InvalidClientId)
        );
        let mut cli = Client::open("127.0.0.1:1", 7).unwrap();
        assert_eq!(
            cli.request(ClientKind::Read, &[], 0),
            Err(Error::InvalidAttempts)
        );
        assert_eq!(
            cli.request(ClientKind::Read, &[], -1),
            Err(Error::InvalidAttempts)
        );
        assert_eq!(
            client_request_frame_with_kind(1, 9, &[]),
            Err(Error::Corruption)
        );
    }

    #[test]
    fn dialer_does_not_hold_peers_lock_while_dialing() {
        let dir = TempDir::new("diallock");
        let mut peer_addrs = HashMap::new();
        peer_addrs.insert(1u64, "127.0.0.1:1".to_string());
        let mut n = open_net_node(
            2,
            dir.path().join("n2"),
            0,
            0,
            &peer_addrs,
            net_test_config(),
            5,
        )
        .unwrap();
        let (started_tx, started_rx) = mpsc::sync_channel::<()>(1);
        n.set_dialer(move |_addr, stop| {
            let _ = started_tx.try_send(());
            stop.wait_stopped();
            Err(io::Error::new(io::ErrorKind::Interrupted, "stopped"))
        });
        n.start().unwrap();
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dialLoop never attempted the peer");
        // Must return immediately even though the custom dialer is blocked.
        assert!(n.has_peer(1), "peer missing from transport map");
        n.close();
    }

    #[test]
    fn client_request_deadline_bounds_stalled_peer() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (accepted_tx, accepted_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let handle = thread::spawn(move || match listener.accept() {
            Ok((conn, _)) => {
                let _ = accepted_tx.send(());
                let _ = release_rx.recv();
                let _ = conn.shutdown(Shutdown::Both);
            }
            Err(_) => {
                let _ = accepted_tx.send(());
            }
        });
        let mut c = Client::open(addr, 1).unwrap();
        c.attempt_timeout = Duration::from_millis(50);
        let start = Instant::now();
        let res = c.request(ClientKind::Status, &[], 1);
        let elapsed = start.elapsed();
        let _ = release_tx.send(());
        let _ = accepted_rx.recv_timeout(Duration::from_secs(2));
        let _ = handle.join();
        assert_eq!(res, Err(Error::ClientExhausted));
        assert!(
            elapsed <= Duration::from_secs(1),
            "Request took {elapsed:?}, deadline did not bound stalled read"
        );
    }

    #[test]
    fn net_cluster_state_persists_across_close_and_reopen() {
        let dir = TempDir::new("netpersist");
        let port_base = alloc_port_base();
        let c = open_net_cluster(
            dir.path().join("net"),
            3,
            port_base,
            net_test_config(),
            1234,
        )
        .unwrap();
        c.run_until_leader(30000).unwrap();
        let p = propose_with_retry(&c, &encode_set(b"netpersist", b"ondisk"), 30000);
        c.wait_committed(p.index, 30000).unwrap();
        c.wait_applied(p.index, 30000).unwrap();
        c.close();
        let c2 = open_net_cluster(
            dir.path().join("net"),
            3,
            port_base,
            net_test_config(),
            1234,
        )
        .unwrap();
        c2.run_until_leader(30000).unwrap();
        let got = read_on_leader_with_retry(&c2, &encode_get(b"netpersist"), 30000);
        assert_eq!(net_decode_found(&got).as_deref(), Some(&b"ondisk"[..]));
    }
}
