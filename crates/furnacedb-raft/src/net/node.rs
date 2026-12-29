//! NetNode: one TCP-backed Raft node with peer/client listeners and pump API.

use super::transport::{
    accept_loop, dial_loop, shutdown_peer, start_sender, ClientState, DialerFn, NetShared, Peer,
    PendingClient, Tracker,
};
use super::wire::{encode_client_response, parse_peer_addr};
use super::*;

/// One TCP transport node: a Raft [`Node`] plus peer/client listeners, a
/// dialer, per-peer senders and a pump API. Node state is only ever touched by
/// the caller of [`NetNode::pump`] (or [`NetCluster`]'s serialized pump path).
pub struct NetNode {
    pub(super) id: NodeId,
    pub(super) port: u16,
    pub(super) client_port: u16,
    pub(super) dirname: PathBuf,
    pub(super) node: Node,
    pub(super) fsm: Arc<FurnaceStateMachine>,
    pub(super) db: Option<DB>,
    pub(super) config: Config,
    pub(super) shared: Arc<NetShared>,
    pub(super) dialer: Option<DialerFn>,
    pub(super) stop_done: bool,
    pub(super) close_done: bool,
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
        rx_inbox_drops: AtomicU64::new(0),
        send_drops: AtomicU64::new(0),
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

    /// Count of inbound envelopes dropped due to the inbox cap.
    pub fn rx_inbox_drops(&self) -> u64 {
        self.shared.rx_inbox_drops.load(Ordering::SeqCst)
    }

    /// Count of outbound envelopes dropped because no peer transport exists.
    pub fn send_drops(&self) -> u64 {
        self.shared.send_drops.load(Ordering::SeqCst)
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

    pub(super) fn sync_membership(&mut self) -> Result<()> {
        let voters_index = self.node.voters_index;
        let mut peers_guard = match self.shared.peers.try_write() {
            Ok(g) => g,
            Err(TryLockError::WouldBlock) => return Ok(()),
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let mut ids: Vec<NodeId> = self.node.voter_addrs.keys().copied().collect();
        ids.sort_unstable();
        let max_items = self.config.send_queue_items;
        let max_bytes = self.config.send_queue_bytes;
        let mut dropped = Vec::new();
        for pid in ids {
            if pid == self.id {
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
            if let Some(existing) = peers_guard.get(&pid) {
                if existing.addr == addr {
                    continue;
                }
                // Address changed (snapshot/voter update): replace the peer
                // and shut the old transport down outside the map lock.
                if let Some(old) = peers_guard.remove(&pid) {
                    dropped.push(old);
                }
            }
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

    pub(super) fn pump_client_requests(&mut self) {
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

    pub(super) fn deliver_client_responses(&mut self) {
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
        let tick_res = self.node.tick(wall_now_ms());
        let sync_res = self.sync_membership();
        // Always flush outbox/client responses even if tick or membership sync
        // failed, so a single fault does not strand completed work in memory.
        let out = self.node.take_outbox();
        for env in out {
            self.shared.send(&env);
        }
        self.deliver_client_responses();
        tick_res?;
        sync_res?;
        Ok(())
    }
}

impl Drop for NetNode {
    fn drop(&mut self) {
        self.close();
    }
}
