//! Peer mesh transport: peers, sender/reader threads, dialer and shared
//! runtime state.

use super::wire::{read_frame, write_frame};
use super::*;

// ---------------------------------------------------------------------------
// Peer transport state
// ---------------------------------------------------------------------------

pub(super) type DialerFn =
    Arc<dyn Fn(&str, &StopToken) -> io::Result<TcpStream> + Send + Sync + 'static>;

pub(super) struct Peer {
    pub(super) id: NodeId,
    pub(super) addr: String,
    pub(super) queue: SendQueue,
    pub(super) inner: Mutex<PeerInner>,
    pub(super) sender_handle: Mutex<Option<JoinHandle<()>>>,
}

pub(super) struct PeerInner {
    pub(super) stream: Option<Arc<TcpStream>>,
    pub(super) closed: bool,
    pub(super) dial_fails: u32,
    pub(super) next_dial_ms: i64,
    pub(super) sent: u64,
    pub(super) dropped: u64,
}

impl Peer {
    pub(super) fn new(id: NodeId, addr: String, max_items: usize, max_bytes: usize) -> Self {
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

    pub(super) fn add_dropped(&self, k: u64) {
        let mut pi = lock(&self.inner);
        pi.dropped += k;
    }
}

pub(super) struct Tracker {
    pub(super) accepting: bool,
    pub(super) conns: HashMap<u64, Arc<TcpStream>>,
    pub(super) handles: Vec<JoinHandle<()>>,
    pub(super) next_conn_id: u64,
}

pub(super) struct PendingClient {
    pub(super) id: RequestId,
    pub(super) kind: ClientKind,
    pub(super) body: Vec<u8>,
}

pub(super) struct ClientSlot {
    pub(super) frame: Option<Vec<u8>>,
}

pub(super) struct ClientState {
    pub(super) inbox: VecDeque<PendingClient>,
    pub(super) waiters: HashMap<RequestId, u64>,
    pub(super) slots: HashMap<u64, ClientSlot>,
    pub(super) next_slot: u64,
}

pub(super) struct NetShared {
    pub(super) id: NodeId,
    pub(super) config: Config,
    pub(super) running: AtomicBool,
    pub(super) stopped: AtomicBool,
    pub(super) stop: StopToken,
    pub(super) peers: RwLock<HashMap<NodeId, Arc<Peer>>>,
    pub(super) synced_voters: Mutex<Option<Index>>,
    pub(super) addr_rejects: AtomicU64,
    pub(super) rx_chunk_drops: AtomicU64,
    pub(super) rx_inbox_drops: AtomicU64,
    pub(super) send_drops: AtomicU64,
    pub(super) inbox: Mutex<Vec<Envelope>>,
    pub(super) tracker: Mutex<Tracker>,
    pub(super) client: Mutex<ClientState>,
    pub(super) client_cv: Condvar,
}

impl NetShared {
    pub(super) fn spawn_tracked<F>(self: &Arc<Self>, f: F) -> bool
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

    pub(super) fn spawn_connection(self: &Arc<Self>, stream: TcpStream, is_client: bool) -> bool {
        let mut tr = lock(&self.tracker);
        if !tr.accepting || tr.conns.len() >= self.config.max_connections {
            drop(tr);
            let _ = stream.shutdown(Shutdown::Both);
            return false;
        }
        // Reap finished per-connection handles so the vector stays bounded.
        tr.handles.retain(|h| !h.is_finished());
        let conn_id = tr.next_conn_id;
        tr.next_conn_id = tr.next_conn_id.wrapping_add(1);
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

    pub(super) fn untrack_conn(&self, id: u64) {
        let mut tr = lock(&self.tracker);
        tr.conns.remove(&id);
    }

    pub(super) fn push_inbox(&self, env: Envelope) {
        let mut inbox = lock(&self.inbox);
        if inbox.len() >= self.config.max_inbox_messages {
            self.rx_inbox_drops.fetch_add(1, Ordering::SeqCst);
            return;
        }
        inbox.push(env);
    }

    pub(super) fn drain_inbox(&self) -> Vec<Envelope> {
        let mut inbox = lock(&self.inbox);
        std::mem::take(&mut *inbox)
    }

    pub(super) fn send(&self, env: &Envelope) {
        let peer = {
            let peers = read_lock(&self.peers);
            peers.get(&env.to).cloned()
        };
        let Some(p) = peer else {
            self.send_drops.fetch_add(1, Ordering::SeqCst);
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

pub(super) fn start_sender(shared: &Arc<NetShared>, peer: &Arc<Peer>) {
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
pub(super) fn shutdown_peer(peer: &Peer) -> Option<JoinHandle<()>> {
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

pub(super) fn replace_stream(peer: &Peer, failed: &Arc<TcpStream>) {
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
pub(super) fn sender_loop(_shared: Arc<NetShared>, peer: Arc<Peer>) {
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

pub(super) fn accept_loop(shared: Arc<NetShared>, listener: TcpListener, is_client: bool) {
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

pub(super) fn read_loop(shared: Arc<NetShared>, _conn_id: u64, stream: Arc<TcpStream>) {
    // Idle/partial-frame timeout so a stalled peer cannot pin a reader thread
    // forever; peers redial automatically when the idle connection closes.
    let timeout_ms = shared.config.client_timeout_ms.saturating_mul(4).max(5000);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(u64::from(timeout_ms))));
    let mut reasm = Assembler::new();
    let max_total = shared.config.max_reassembly_bytes as u64;
    while shared.running.load(Ordering::SeqCst) {
        let frame = match read_frame(&stream) {
            Ok(f) => f,
            Err(_) => return,
        };
        if !frame.is_empty() && frame[0] == CHUNK_TAG {
            match reasm.feed_with_limit(&frame, max_total) {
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

pub(super) fn client_connection(shared: Arc<NetShared>, _conn_id: u64, stream: Arc<TcpStream>) {
    let timeout_ms = shared.config.client_timeout_ms.max(1) as u64;
    let _ = stream.set_read_timeout(Some(Duration::from_millis(timeout_ms.max(1000))));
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

pub(super) fn default_dial(addr: &str, stop: &StopToken) -> io::Result<TcpStream> {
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

pub(super) fn dial_loop(shared: Arc<NetShared>, dialer: Option<DialerFn>) {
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
