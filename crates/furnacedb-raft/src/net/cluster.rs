//! NetCluster: wall-clock loopback TCP Raft cluster harness.

use super::node::open_net_node;
use super::*;

// ---------------------------------------------------------------------------
// NetCluster
// ---------------------------------------------------------------------------

pub(super) struct ClusterState {
    pub(super) nodes: HashMap<NodeId, NetNode>,
    pub(super) dirs: HashMap<NodeId, PathBuf>,
    pub(super) down: HashSet<NodeId>,
    pub(super) next_req_id: u64,
}

pub(super) struct PumpControl {
    stop: Option<Arc<AtomicBool>>,
    done: Option<JoinHandle<()>>,
}

pub(super) struct NetClusterInner {
    pub(super) base_dir: PathBuf,
    pub(super) seed: u64,
    pub(super) config: Config,
    pub(super) size: usize,
    pub(super) port_base: u16,
    pub(super) state: Mutex<ClusterState>,
    pub(super) pump: Mutex<PumpControl>,
    pub(super) pump_error: Mutex<Option<String>>,
}

impl NetClusterInner {
    pub(super) fn sorted_ids_locked(st: &ClusterState) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = st.nodes.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub(super) fn leader_locked(st: &ClusterState) -> Option<NodeId> {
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
    pub(super) inner: Arc<NetClusterInner>,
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
        pump_error: Mutex::new(None),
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
        *lock(&self.inner.pump_error) = None;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let inner = self.inner.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                if let Err(e) = inner.pump_all() {
                    *lock(&inner.pump_error) = Some(e.to_string());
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

    /// Error that terminated the dedicated pump thread, if any.
    pub fn pump_error(&self) -> Option<String> {
        lock(&self.inner.pump_error).clone()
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
        let dirname = self.inner.base_dir.join(format!("n{id}"));
        if st.nodes.contains_key(&id) || st.dirs.contains_key(&id) || dirname.exists() {
            return Err(Error::AlreadyUp);
        }
        st.down.remove(&id);
        fs::create_dir_all(&dirname).map_err(io_err)?;
        let existed = false;
        st.dirs.insert(id, dirname.clone());
        let cleanup = |st: &mut ClusterState| {
            if !existed {
                st.dirs.remove(&id);
                let _ = fs::remove_dir_all(&dirname);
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
                    if !matches!(outcome, Outcome::Pending) {
                        break;
                    }
                    let resp = match st.nodes.get_mut(&nid) {
                        Some(n) => n.node.take_response_for(id),
                        None => continue,
                    };
                    if let Some(r) = resp {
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
