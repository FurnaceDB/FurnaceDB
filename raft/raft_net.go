package raft

// 对应 Zig: src/raft/raft_net.zig
//
// TCP transport for Raft: length-prefixed Envelope frames over a static peer
// mesh, plus the small client-port protocol. Loopback sockets mirror the
// simulator's delivery contract: at-most-once per envelope, loss tolerated
// (Raft timeouts/retries already assume an unreliable network), framing
// corruption fails the connection, never the process.
//
// Concurrency model: the Raft Node is touched only on the pump side (the
// NetNode.Pump / NetCluster pump path). Socket reader goroutines push decoded
// envelopes into a mutex-protected inbox; pump encodes and enqueues outbound
// frames into bounded per-peer send queues drained by one sender goroutine
// per peer, so a slow peer stalls only itself. All goroutines are tracked and
// torn down by Stop/Close; there is no use-after-free by construction (Go GC
// plus explicit joins).

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/summer-boythink/furnacedb/kv"
)

// Transport constants and defaults shared with tests.
const (
	// TestPortBase is the fixed loopback port base used by tests; each test
	// adds its own offset so sequential runs and TIME_WAIT leftovers never
	// collide (Go listeners use SO_REUSEADDR on Unix).
	TestPortBase uint16 = 24800
	// ClientPortOffset is added to the peer port base for client ports.
	ClientPortOffset uint16 = 500
	// DialBaseMs is the initial dial backoff delay.
	DialBaseMs uint64 = 100
	// DialCapMs is the maximum dial backoff delay.
	DialCapMs uint64 = 5000
	// ClientReqTag is the leading byte of a client request frame.
	ClientReqTag byte = 0xC1
	// ClientRespTag is the leading byte of a client response frame.
	ClientRespTag byte = 0xC2
	// ClientHeaderLen is tag(1) + id u64LE + kind/result(1) + len u32LE.
	ClientHeaderLen = 1 + 8 + 1 + 4
)

// Transport/client sentinel errors.
var (
	// ErrInvalidPeerAddr reports an unparseable membership dial address.
	ErrInvalidPeerAddr = errors.New("raft: invalid peer address")
	// ErrClientExhausted reports that all client retry attempts failed.
	ErrClientExhausted = errors.New("raft: client attempts exhausted")
	// ErrInvalidClientID reports OpenClient given a zero id base.
	ErrInvalidClientID = errors.New("raft: client id base must be nonzero")
	// ErrInvalidAttempts reports Request given a nonpositive attempt count.
	ErrInvalidAttempts = errors.New("raft: client attempts must be positive")
	// ErrNodeStopped reports starting a NetNode that has already been stopped.
	ErrNodeStopped = errors.New("raft: node stopped")
)

// DialBackoffMs is the pure exponential backoff schedule: 100ms base,
// doubled per consecutive failure, capped at 5s.
func DialBackoffMs(fails uint32) uint64 {
	shift := fails
	if shift > 6 {
		shift = 6
	}
	v := DialBaseMs << shift
	if v > DialCapMs {
		return DialCapMs
	}
	return v
}

// DialSleepMs applies full jitter: uniform-ish in [0, DialBackoffMs(fails)]
// using the caller-supplied random word.
func DialSleepMs(fails uint32, rand uint64) uint64 {
	cap := DialBackoffMs(fails)
	return rand % (cap + 1)
}

// ClientKind identifies the client-port request operation.
type ClientKind uint8

const (
	// ClientKindRead asks for a linearizable read (or follower forward).
	ClientKindRead ClientKind = 0
	// ClientKindWrite asks for a replicated write.
	ClientKindWrite ClientKind = 1
	// ClientKindStatus asks for a leader status snapshot.
	ClientKindStatus ClientKind = 2
)

// ErrCode is the one-byte error code in a client response frame body.
type ErrCode uint8

const (
	// ErrCodeAbort asks the client to retry with the same id.
	ErrCodeAbort ErrCode = 1
	// ErrCodeNotLeader reports no known leader to serve/forward the request.
	ErrCodeNotLeader ErrCode = 2
	// ErrCodeInvalid reports a malformed/duplicate/unsupported request.
	ErrCodeInvalid ErrCode = 3
)

func errCodeFrom(e ClientError) (ErrCode, error) {
	switch e {
	case ClientErrorAbort:
		return ErrCodeAbort, nil
	case ClientErrorNotLeader:
		return ErrCodeNotLeader, nil
	default:
		return 0, ErrCorruption
	}
}

func loopbackAddr(port uint16) string {
	return "127.0.0.1:" + strconv.Itoa(int(port))
}

func nowMs() int64 {
	return time.Now().UnixMilli()
}

// sendQueue is the bounded per-peer send queue drained by a sender goroutine.
// FIFO so chunk runs stay contiguous. Full (by count OR bytes, always keeping
// at least one item) drops OLDEST first and reports how many. Closed queues
// free pushed inputs and report them dropped.
type sendQueue struct {
	mu       sync.Mutex
	cond     *sync.Cond
	items    [][]byte
	bytes    int
	closed   bool
	maxItems int
	maxBytes int
}

func newSendQueue(maxItems, maxBytes int) *sendQueue {
	q := &sendQueue{maxItems: maxItems, maxBytes: maxBytes}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// push enqueues owned bytes and returns the number of older items dropped.
func (q *sendQueue) push(b []byte) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return 1
	}
	q.items = append(q.items, b)
	q.bytes += len(b)
	dropped := 0
	for (len(q.items) > q.maxItems || q.bytes > q.maxBytes) && len(q.items) > 1 {
		old := q.items[0]
		q.items[0] = nil
		q.items = q.items[1:]
		q.bytes -= len(old)
		dropped++
	}
	q.cond.Signal()
	return dropped
}

// pop blocks until an item is available or the queue is closed and drained;
// it returns nil only in the latter case.
func (q *sendQueue) pop() []byte {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 && !q.closed {
		q.cond.Wait()
	}
	if len(q.items) == 0 {
		return nil
	}
	out := q.items[0]
	q.items[0] = nil
	q.items = q.items[1:]
	if len(q.items) == 0 {
		q.items = nil
	}
	q.bytes -= len(out)
	return out
}

// close is idempotent: it wakes all waiters, which drain then exit.
func (q *sendQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

// drain frees all queued items (teardown paths; idempotent).
func (q *sendQueue) drain() {
	q.mu.Lock()
	for i := range q.items {
		q.items[i] = nil
	}
	q.items = nil
	q.bytes = 0
	q.mu.Unlock()
}

// deinit is a no-op retained for API symmetry with Zig's allocator cleanup.
func (q *sendQueue) deinit() {}

// readFrame reads one exact u32LE length-prefixed frame. Zero/oversize
// lengths fail closed with ErrCorruption.
func readFrame(conn net.Conn) ([]byte, error) {
	var lb [4]byte
	if _, err := io.ReadFull(conn, lb[:]); err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(lb[:])
	if length == 0 || uint64(length) > MaxFrameBytes {
		return nil, ErrCorruption
	}
	out := make([]byte, int(length))
	if _, err := io.ReadFull(conn, out); err != nil {
		return nil, err
	}
	return out, nil
}

func writeAll(conn net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := conn.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// writeFrame writes one exact u32LE length-prefixed frame (best effort; any
// error drops the message/connection).
func writeFrame(conn net.Conn, payload []byte) error {
	if len(payload) == 0 || len(payload) > MaxFrameBytes {
		return ErrCorruption
	}
	var lb [4]byte
	binary.LittleEndian.PutUint32(lb[:], uint32(len(payload)))
	if err := writeAll(conn, lb[:]); err != nil {
		return err
	}
	return writeAll(conn, payload)
}

// clientRequestFrame builds one client request frame:
// tag(0xC1) | id u64LE | kind(1) | len u32LE | body.
func clientRequestFrame(id uint64, kind ClientKind, body []byte) ([]byte, error) {
	if kind > ClientKindStatus {
		return nil, ErrCorruption
	}
	if len(body) > MaxFrameBytes-ClientHeaderLen {
		return nil, ErrCorruption
	}
	out := make([]byte, ClientHeaderLen+len(body))
	out[0] = ClientReqTag
	binary.LittleEndian.PutUint64(out[1:9], id)
	out[9] = byte(kind)
	binary.LittleEndian.PutUint32(out[10:14], uint32(len(body)))
	copy(out[ClientHeaderLen:], body)
	return out, nil
}

type clientRequestView struct {
	id   uint64
	kind ClientKind
	body []byte
}

func parseClientRequest(frame []byte) (clientRequestView, bool) {
	if len(frame) < ClientHeaderLen || frame[0] != ClientReqTag {
		return clientRequestView{}, false
	}
	id := binary.LittleEndian.Uint64(frame[1:9])
	kind := frame[9]
	if kind > byte(ClientKindStatus) {
		return clientRequestView{}, false
	}
	blen := binary.LittleEndian.Uint32(frame[10:14])
	if uint64(blen) != uint64(len(frame)-ClientHeaderLen) {
		return clientRequestView{}, false
	}
	return clientRequestView{id: id, kind: ClientKind(kind), body: frame[ClientHeaderLen:]}, true
}

// clientResponseFrame builds one client response frame:
// tag(0xC2) | id u64LE | result(1) | len u32LE | body.
func clientResponseFrame(id uint64, result byte, body []byte) ([]byte, error) {
	if len(body) > MaxFrameBytes-ClientHeaderLen {
		return nil, ErrCorruption
	}
	out := make([]byte, ClientHeaderLen+len(body))
	out[0] = ClientRespTag
	binary.LittleEndian.PutUint64(out[1:9], id)
	out[9] = result
	binary.LittleEndian.PutUint32(out[10:14], uint32(len(body)))
	copy(out[ClientHeaderLen:], body)
	return out, nil
}

type clientResponseView struct {
	id     uint64
	result byte
	body   []byte
}

func parseClientResponse(frame []byte) (clientResponseView, bool) {
	if len(frame) < ClientHeaderLen || frame[0] != ClientRespTag {
		return clientResponseView{}, false
	}
	id := binary.LittleEndian.Uint64(frame[1:9])
	result := frame[9]
	if result > 1 {
		return clientResponseView{}, false
	}
	blen := binary.LittleEndian.Uint32(frame[10:14])
	if uint64(blen) != uint64(len(frame)-ClientHeaderLen) {
		return clientResponseView{}, false
	}
	return clientResponseView{id: id, result: result, body: frame[ClientHeaderLen:]}, true
}

// parsePeerAddr parses a conf-change dial address: "host:port" with the last
// colon separating a decimal port from an IPv4 dotted or unbracketed IPv6
// host literal. Anything else is rejected and counted at sync time.
func parsePeerAddr(text string) (string, error) {
	ci := strings.LastIndexByte(text, ':')
	if ci <= 0 || ci+1 >= len(text) {
		return "", ErrInvalidPeerAddr
	}
	port, err := strconv.ParseUint(text[ci+1:], 10, 16)
	if err != nil {
		return "", ErrInvalidPeerAddr
	}
	host := text[:ci]
	if net.ParseIP(host) == nil {
		return "", ErrInvalidPeerAddr
	}
	return net.JoinHostPort(host, strconv.FormatUint(port, 10)), nil
}

// pendingClient is one parsed client-port request awaiting pump injection.
type pendingClient struct {
	id   uint64
	kind ClientKind
	body []byte
}

// clientSlot is a connected client handler's response slot, published in
// NetNode.clientWaiters for the pump to complete under clientMu.
type clientSlot struct {
	reqID uint64
	has   bool
	frame []byte
	ready chan struct{}
}

// peer is one mesh edge (our dialed connection to a peer).
type peer struct {
	id   NodeID
	addr string
	mu   sync.Mutex
	// stream is our outbound connection to addr; dialer is the only creator,
	// sender is the only writer (one goroutine), stop/sync tear both down.
	stream     net.Conn
	closed     bool // set once by shutdownPeerLocked so late dials can't install
	dialFails  uint32
	nextDialMs int64
	queue      *sendQueue
	senderDone chan struct{} // guarded by NetNode.peersMu
	sent       uint64
	dropped    uint64
}

func (p *peer) addDropped(k uint64) {
	p.mu.Lock()
	p.dropped += k
	p.mu.Unlock()
}

// NetNode is one TCP transport node: a Raft Node plus peer/client listeners,
// dialer, per-peer senders and a pump API. Node state is only ever touched
// by the caller of Pump (or NetCluster's serialized pump path).
type NetNode struct {
	id         NodeID
	port       uint16
	clientPort uint16
	dirname    string
	node       *Node
	store      *FurnaceStateMachine
	db         *kv.DB // owned on-disk backing opened by OpenNetNode
	config     Config

	peersMu      sync.RWMutex
	peers        map[NodeID]*peer
	syncedVoters *Index
	addrRejects  atomic.Uint64
	// dialContext is the outbound connector; nil uses net.Dialer (tests may
	// inject a blocking/failing dialer before Start).
	dialContext func(ctx context.Context, addr string) (net.Conn, error)

	inboxMu sync.Mutex
	inbox   []Envelope

	rxChunkDrops atomic.Uint64

	lifecycleMu    sync.Mutex
	running        atomic.Bool
	stopped        atomic.Bool
	stopCh         chan struct{}
	ctx            context.Context
	cancel         context.CancelFunc
	listener       net.Listener
	clientListener net.Listener
	loopWG         sync.WaitGroup
	stopOnce       sync.Once
	closeOnce      sync.Once

	connMu sync.Mutex
	conns  map[net.Conn]struct{}

	clientMu      sync.Mutex
	clientInbox   []pendingClient
	clientWaiters map[uint64]*clientSlot
}

// OpenNetNode opens a TCP transport node backed by an on-disk KV database at
// dirname (reopening persisted raft state when present). peerAddrs maps every
// initial peer id to its dial address; self is ignored. The node is not
// listening until Start.
func OpenNetNode(id NodeID, dirname string, port uint16, clientPort uint16, peerAddrs map[NodeID]string, config Config, seed uint64) (*NetNode, error) {
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return nil, err
	}
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		return nil, err
	}
	n, err := openNetNodeWithStore(id, dirname, port, clientPort, peerAddrs, config, seed, kv.FromDB(db))
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	n.db = db
	return n, nil
}

func openNetNodeWithStore(id NodeID, dirname string, port uint16, clientPort uint16, peerAddrs map[NodeID]string, config Config, seed uint64, store kv.KvStore) (*NetNode, error) {
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return nil, err
	}
	fsm, err := OpenFurnaceStateMachine(store)
	if err != nil {
		return nil, err
	}
	ids := make([]NodeID, 0, len(peerAddrs))
	for pid := range peerAddrs {
		if pid == id {
			continue
		}
		ids = append(ids, pid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	peers := make(map[NodeID]*peer, len(ids))
	for _, pid := range ids {
		peers[pid] = &peer{
			id:    pid,
			addr:  peerAddrs[pid],
			queue: newSendQueue(config.SendQueueItems, config.SendQueueBytes),
		}
	}
	node, err := OpenNode(id, ids, config, fsm.StateMachine(), store, seed, nowMs())
	if err != nil {
		return nil, err
	}
	return &NetNode{
		id:            id,
		port:          port,
		clientPort:    clientPort,
		dirname:       dirname,
		node:          node,
		store:         fsm,
		config:        config,
		peers:         peers,
		stopCh:        make(chan struct{}),
		conns:         make(map[net.Conn]struct{}),
		clientWaiters: make(map[uint64]*clientSlot),
	}, nil
}

// Start binds the peer listener and optional client listener and starts the
// accept/dialer/sender goroutines. Calling Start again while running is a
// no-op; starting after Stop fails with ErrNodeStopped.
func (n *NetNode) Start() error {
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()
	if n.stopped.Load() {
		return ErrNodeStopped
	}
	if n.running.Load() {
		return nil
	}
	ln, err := net.Listen("tcp4", loopbackAddr(n.port))
	if err != nil {
		return err
	}
	var cln net.Listener
	if n.clientPort != 0 {
		cln, err = net.Listen("tcp4", loopbackAddr(n.clientPort))
		if err != nil {
			_ = ln.Close()
			return err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.ctx = ctx
	n.cancel = cancel
	n.listener = ln
	n.clientListener = cln
	n.running.Store(true)

	n.loopWG.Add(1)
	go func() {
		defer n.loopWG.Done()
		n.acceptLoop(ln, false)
	}()
	if cln != nil {
		n.loopWG.Add(1)
		go func() {
			defer n.loopWG.Done()
			n.acceptLoop(cln, true)
		}()
	}
	n.loopWG.Add(1)
	go func() {
		defer n.loopWG.Done()
		n.dialLoop()
	}()

	n.peersMu.Lock()
	for _, p := range n.peers {
		n.startSenderLocked(p)
	}
	n.peersMu.Unlock()
	return nil
}

// Stop stops all goroutines/listeners/sockets and drains queues. It is
// idempotent and safe to call whether or not Start ran.
func (n *NetNode) Stop() {
	n.stopOnce.Do(func() {
		n.lifecycleMu.Lock()
		n.stopped.Store(true)
		n.running.Store(false)
		cancel := n.cancel
		ln := n.listener
		cln := n.clientListener
		n.listener = nil
		n.clientListener = nil
		n.lifecycleMu.Unlock()

		if cancel != nil {
			cancel()
		}
		close(n.stopCh)
		if ln != nil {
			_ = ln.Close()
		}
		if cln != nil {
			_ = cln.Close()
		}

		// Senders first: close queues so waiters drain and exit, close the
		// outbound stream to unblock any in-flight write, then join.
		n.peersMu.Lock()
		for _, p := range n.peers {
			n.shutdownPeerLocked(p)
		}
		n.peersMu.Unlock()

		// Close every tracked inbound socket (accepted peer readers and client
		// handlers); the connection goroutines untrack themselves on exit.
		for {
			n.connMu.Lock()
			if len(n.conns) == 0 {
				n.connMu.Unlock()
				break
			}
			conns := make([]net.Conn, 0, len(n.conns))
			for c := range n.conns {
				conns = append(conns, c)
				delete(n.conns, c)
			}
			n.connMu.Unlock()
			for _, c := range conns {
				_ = c.Close()
			}
		}
		n.loopWG.Wait()

		// Drain envelopes and unpumped client requests that never reached the
		// node (GC releases their slices).
		n.inboxMu.Lock()
		n.inbox = nil
		n.inboxMu.Unlock()
		n.clientMu.Lock()
		n.clientInbox = nil
		n.clientWaiters = make(map[uint64]*clientSlot)
		n.clientMu.Unlock()
	})
}

// Close stops the node, closes its Raft node/state-machine handles and its
// owned on-disk database. Idempotent.
func (n *NetNode) Close() {
	n.Stop()
	n.closeOnce.Do(func() {
		n.node.Close()
		n.store.Close()
		if n.db != nil {
			_ = n.db.Close()
			n.db = nil
		}
	})
}

// HasPeer reports whether the transport currently tracks a peer for id.
func (n *NetNode) HasPeer(id NodeID) bool {
	n.peersMu.RLock()
	_, ok := n.peers[id]
	n.peersMu.RUnlock()
	return ok
}

// RxChunkDrops returns the count of chunked-transfer reassembly failures.
func (n *NetNode) RxChunkDrops() uint64 {
	return n.rxChunkDrops.Load()
}

// AddrRejects returns the count of unparseable membership addresses seen by
// membership sync.
func (n *NetNode) AddrRejects() uint64 {
	return n.addrRejects.Load()
}

func (n *NetNode) startSenderLocked(p *peer) {
	if p.senderDone != nil {
		return
	}
	done := make(chan struct{})
	p.senderDone = done
	go func() {
		defer close(done)
		n.senderLoop(p)
	}()
}

// shutdownPeerLocked stops one peer's sender, closes its outbound stream and
// drains its queue. Caller holds n.peersMu.
func (n *NetNode) shutdownPeerLocked(p *peer) {
	p.queue.close()
	p.mu.Lock()
	p.closed = true
	if p.stream != nil {
		_ = p.stream.Close()
		p.stream = nil
	}
	done := p.senderDone
	p.senderDone = nil
	p.mu.Unlock()
	p.queue.drain()
	if done != nil {
		<-done
	}
	p.mu.Lock()
	if p.stream != nil {
		_ = p.stream.Close()
		p.stream = nil
	}
	p.mu.Unlock()
}

func (n *NetNode) trackConn(conn net.Conn) bool {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	if !n.running.Load() {
		return false
	}
	n.conns[conn] = struct{}{}
	n.loopWG.Add(1)
	return true
}

func (n *NetNode) untrackConn(conn net.Conn) bool {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	if _, ok := n.conns[conn]; ok {
		delete(n.conns, conn)
		return true
	}
	return false
}

func (n *NetNode) acceptLoop(ln net.Listener, client bool) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		if !n.trackConn(conn) {
			_ = conn.Close()
			return
		}
		go func() {
			defer n.loopWG.Done()
			if client {
				n.clientConnection(conn)
			} else {
				n.readLoop(conn)
			}
		}()
	}
}

func (n *NetNode) readLoop(conn net.Conn) {
	defer func() {
		if n.untrackConn(conn) {
			_ = conn.Close()
		}
	}()
	var reasm Assembler
	for n.running.Load() {
		frame, err := readFrame(conn)
		if err != nil {
			return
		}
		if len(frame) > 0 && frame[0] == ChunkTag {
			whole, err := reasm.Feed(frame)
			if err != nil {
				n.rxChunkDrops.Add(1)
				continue
			}
			if whole == nil {
				continue
			}
			env, err := DecodeEnvelope(whole)
			if err != nil {
				continue
			}
			if env.To != n.id {
				continue
			}
			n.pushInbox(env)
			continue
		}
		env, err := DecodeEnvelope(frame)
		if err != nil {
			continue
		}
		if env.To != n.id {
			continue
		}
		n.pushInbox(env)
	}
}

func (n *NetNode) pushInbox(env Envelope) {
	n.inboxMu.Lock()
	n.inbox = append(n.inbox, env)
	n.inboxMu.Unlock()
}

func (n *NetNode) drainInbox() []Envelope {
	n.inboxMu.Lock()
	out := n.inbox
	n.inbox = nil
	n.inboxMu.Unlock()
	return out
}

func (n *NetNode) clientConnection(conn net.Conn) {
	defer func() {
		if n.untrackConn(conn) {
			_ = conn.Close()
		}
	}()
	for n.running.Load() {
		frame, err := readFrame(conn)
		if err != nil {
			return
		}
		req, ok := parseClientRequest(frame)
		if !ok {
			return
		}
		body := clonePresent(req.body)
		slot := &clientSlot{reqID: req.id, ready: make(chan struct{}, 1)}

		accepted := true
		n.clientMu.Lock()
		if _, exists := n.clientWaiters[req.id]; exists {
			accepted = false
		} else {
			n.clientWaiters[req.id] = slot
			n.clientInbox = append(n.clientInbox, pendingClient{id: req.id, kind: req.kind, body: body})
		}
		n.clientMu.Unlock()
		if !accepted {
			bad, err := clientResponseFrame(req.id, 1, []byte{byte(ErrCodeInvalid)})
			if err != nil {
				return
			}
			if err := writeFrame(conn, bad); err != nil {
				return
			}
			continue
		}

		deadline := time.Now().Add(time.Duration(n.config.ClientTimeoutMs) * time.Millisecond)
		var answer []byte
		timer := time.NewTimer(time.Until(deadline))
		running := true
		for running {
			n.clientMu.Lock()
			if slot.has {
				answer = slot.frame
				slot.frame = nil
				slot.has = false
				n.clientMu.Unlock()
				break
			}
			n.clientMu.Unlock()
			select {
			case <-slot.ready:
			case <-timer.C:
				running = false
			case <-n.stopCh:
				running = false
			}
		}
		timer.Stop()
		if answer == nil {
			n.clientMu.Lock()
			if slot.has {
				answer = slot.frame
				slot.frame = nil
				slot.has = false
			} else if cur, ok := n.clientWaiters[req.id]; ok && cur == slot {
				delete(n.clientWaiters, req.id)
			}
			n.clientMu.Unlock()
		}
		if answer != nil {
			if err := writeFrame(conn, answer); err != nil {
				return
			}
		} else {
			late, err := clientResponseFrame(req.id, 1, []byte{byte(ErrCodeAbort)})
			if err != nil {
				return
			}
			if err := writeFrame(conn, late); err != nil {
				return
			}
		}
	}
}

// pumpClientRequests injects queued client requests into the node. A request
// whose delivery fails gets an immediate client-visible abort.
func (n *NetNode) pumpClientRequests() {
	n.clientMu.Lock()
	pending := n.clientInbox
	n.clientInbox = nil
	n.clientMu.Unlock()
	for i := range pending {
		p := pending[i]
		var req Request
		switch p.kind {
		case ClientKindRead:
			req = Request{Kind: RequestRead, Command: p.body}
		case ClientKindWrite:
			req = Request{Kind: RequestWrite, Command: p.body}
		case ClientKindStatus:
			req = Request{Kind: RequestStatus}
		default:
			n.node.AbortClient(RequestID(p.id))
			continue
		}
		if err := n.node.LocalClientRequest(RequestID(p.id), &req); err != nil {
			n.node.AbortClient(RequestID(p.id))
		}
	}
}

// encodeClientResponse encodes one node response into a client-port response
// frame (result + body).
func encodeClientResponse(id uint64, resp *Response) ([]byte, error) {
	switch resp.Kind {
	case ResponseRead:
		return clientResponseFrame(id, 0, resp.Data)
	case ResponseWrite:
		return clientResponseFrame(id, 0, resp.Data)
	case ResponseStatus:
		var body [32]byte
		binary.LittleEndian.PutUint64(body[0:8], uint64(resp.Status.Leader))
		binary.LittleEndian.PutUint64(body[8:16], uint64(resp.Status.Term))
		binary.LittleEndian.PutUint64(body[16:24], uint64(resp.Status.CommitIndex))
		binary.LittleEndian.PutUint64(body[24:32], uint64(resp.Status.AppliedIndex))
		return clientResponseFrame(id, 0, body[:])
	case ResponseErr:
		code, err := errCodeFrom(resp.Err)
		if err != nil {
			return nil, err
		}
		return clientResponseFrame(id, 1, []byte{byte(code)})
	default:
		return nil, ErrCorruption
	}
}

// deliverClientResponses matches completed responses to waiting client
// connections. Responses nobody is waiting for (in-process harness callers)
// are restored onto the node's response list unchanged.
func (n *NetNode) deliverClientResponses() {
	resps := n.node.TakeResponses()
	for i := range resps {
		r := resps[i]
		frame, ferr := encodeClientResponse(uint64(r.ID), &r.Response)
		n.clientMu.Lock()
		slot, waiter := n.clientWaiters[uint64(r.ID)]
		if waiter {
			delete(n.clientWaiters, uint64(r.ID))
			if ferr == nil && frame != nil {
				slot.frame = frame
				slot.has = true
				select {
				case slot.ready <- struct{}{}:
				default:
				}
			}
			n.clientMu.Unlock()
			continue
		}
		n.clientMu.Unlock()
		n.node.Responses = append(n.node.Responses, ClientResponse{ID: r.ID, Response: r.Response})
	}
}

// senderLoop is the only writer of a peer's outbound stream. It drains the
// queue FIFO (chunk runs stay contiguous) and writes frames. Socket failures
// close only the stream that failed so a concurrent redial is never nulled.
func (n *NetNode) senderLoop(p *peer) {
	for {
		bytes := p.queue.pop()
		if bytes == nil {
			return
		}
		p.mu.Lock()
		s := p.stream
		if s == nil {
			p.dropped++
			p.mu.Unlock()
			continue
		}
		p.mu.Unlock()
		if len(bytes) > MaxFrameBytes {
			chunks, err := ChunkEncode(bytes, ChunkBytes)
			if err != nil {
				p.addDropped(1)
				continue
			}
			ok := true
			for _, ch := range chunks {
				if err := writeFrame(s, ch); err != nil {
					ok = false
					break
				}
			}
			if !ok {
				n.replaceStream(p, s)
				p.addDropped(1)
				continue
			}
		} else {
			if err := writeFrame(s, bytes); err != nil {
				n.replaceStream(p, s)
				p.addDropped(1)
				continue
			}
		}
		p.mu.Lock()
		p.sent++
		p.mu.Unlock()
	}
}

// replaceStream closes and nulls the peer stream only if it is still the one
// that failed (a redial may already have replaced it).
func (n *NetNode) replaceStream(p *peer, failed net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stream != nil && p.stream == failed {
		_ = p.stream.Close()
		p.stream = nil
	}
}

func (n *NetNode) sortedPeerIDsLocked() []NodeID {
	ids := make([]NodeID, 0, len(n.peers))
	for id := range n.peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (n *NetNode) dialLoop() {
	// Jitter source for backoff (xorshift64*; seeded per node so two nodes
	// never share a retry phase, wall clock mixed in so restarts differ too).
	rng := uint64(n.id)*0x9E3779B97F4A7C15 ^ uint64(nowMs())
	if rng == 0 {
		rng = 0x853C49E6748FEA9B
	}
	dialer := net.Dialer{Timeout: 500 * time.Millisecond}
	dialFn := n.dialContext
	if dialFn == nil {
		dialFn = func(ctx context.Context, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp", addr)
		}
	}
	type dialCandidate struct {
		pid  NodeID
		p    *peer
		addr string
	}
	for {
		select {
		case <-n.ctx.Done():
			return
		default:
		}
		// Snapshot due candidates under a short read lock, then dial with the
		// lock released: a stuck SYN must never stall send/Pump (which take
		// peersMu.RLock) or membership sync try-lock.
		var candidates []dialCandidate
		n.peersMu.RLock()
		for _, pid := range n.sortedPeerIDsLocked() {
			p := n.peers[pid]
			p.mu.Lock()
			need := !p.closed && p.stream == nil && nowMs() >= p.nextDialMs
			addr := p.addr
			p.mu.Unlock()
			if need {
				candidates = append(candidates, dialCandidate{pid: pid, p: p, addr: addr})
			}
		}
		n.peersMu.RUnlock()
		for _, cand := range candidates {
			if n.ctx.Err() != nil {
				break
			}
			p := cand.p
			p.mu.Lock()
			stillNeeded := !p.closed && p.stream == nil && nowMs() >= p.nextDialMs
			p.mu.Unlock()
			if !stillNeeded {
				continue
			}
			conn, err := dialFn(n.ctx, cand.addr)
			if err != nil {
				// Back off with full jitter (thundering-herd-safe); saturate
				// the counter so it never wraps to zero delay.
				rng ^= rng << 13
				rng ^= rng >> 7
				rng ^= rng << 17
				p.mu.Lock()
				if p.closed {
					p.mu.Unlock()
					continue
				}
				if p.dialFails < math.MaxUint32-1 {
					p.dialFails++
				}
				p.nextDialMs = nowMs() + int64(DialSleepMs(p.dialFails, rng))
				p.mu.Unlock()
				continue
			}
			// Only install if this peer is still current and open; a removed
			// or stopped peer must not capture a late connection.
			n.peersMu.RLock()
			current := n.peers[cand.pid] == p
			n.peersMu.RUnlock()
			p.mu.Lock()
			if !current || p.closed || p.stream != nil {
				p.mu.Unlock()
				_ = conn.Close()
				continue
			}
			p.stream = conn
			p.dialFails = 0
			p.nextDialMs = nowMs()
			p.mu.Unlock()
		}
		select {
		case <-n.ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// syncMembership reconciles transport peers with the node's membership table.
// Runs in Pump after Tick (which moves VotersIndex) and before the outbox
// drains so first messages to a new voter route immediately. A contended
// peersMu defers the sync to the next pump.
func (n *NetNode) syncMembership() error {
	if n.syncedVoters != nil && *n.syncedVoters == n.node.VotersIndex {
		return nil
	}
	if !n.peersMu.TryLock() {
		return nil
	}
	defer n.peersMu.Unlock()

	// Add voters we have no transport for (never self).
	ids := make([]NodeID, 0, len(n.node.VoterAddrs))
	for id := range n.node.VoterAddrs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if id == n.id {
			continue
		}
		if _, ok := n.peers[id]; ok {
			continue
		}
		addrText := string(n.node.VoterAddrs[id])
		addr, err := parsePeerAddr(addrText)
		if err != nil {
			n.addrRejects.Add(1)
			continue
		}
		p := &peer{
			id:    id,
			addr:  addr,
			queue: newSendQueue(n.config.SendQueueItems, n.config.SendQueueBytes),
		}
		n.peers[id] = p
		n.startSenderLocked(p)
	}

	// Drop transport for removed voters. Sender joined before socket
	// teardown; dialer is excluded by peersMu.
	var drop []NodeID
	for pid := range n.peers {
		if _, ok := n.node.VoterAddrs[pid]; !ok {
			drop = append(drop, pid)
		}
	}
	sort.Slice(drop, func(i, j int) bool { return drop[i] < drop[j] })
	for _, pid := range drop {
		p := n.peers[pid]
		delete(n.peers, pid)
		n.shutdownPeerLocked(p)
	}
	v := n.node.VotersIndex
	n.syncedVoters = &v
	return nil
}

// send encodes and enqueues one envelope for its destination peer, never
// touching a socket (all writes are on the peer's sender goroutine).
func (n *NetNode) send(env *Envelope) {
	n.peersMu.RLock()
	p := n.peers[env.To]
	n.peersMu.RUnlock()
	if p == nil {
		return
	}
	bytes, err := EncodeEnvelope(env)
	if err != nil {
		p.addDropped(1)
		return
	}
	shed := p.queue.push(bytes)
	if shed > 0 {
		p.addDropped(uint64(shed))
	}
}

// Pump drains the network inbox into the node, injects client-port requests,
// ticks the node, syncs transport membership, enqueues outbox envelopes, and
// hands completed client responses to waiting connections. Callers must pump
// at least every Config.TickMs or timeouts stretch by the pump gap.
func (n *NetNode) Pump() error {
	arrived := n.drainInbox()
	for i := range arrived {
		n.node.Receive(arrived[i])
	}
	n.pumpClientRequests()
	if err := n.node.Tick(nowMs()); err != nil {
		return err
	}
	if err := n.syncMembership(); err != nil {
		return err
	}
	out := n.node.TakeOutbox()
	for i := range out {
		n.send(&out[i])
	}
	n.deliverClientResponses()
	return nil
}

// Client is a TCP client for the client-port protocol. Connect to any node;
// followers forward through Raft. On transport failure or an abort answer the
// caller retries with the SAME request id so the leader dedup cache makes
// retries at-most-once.
type Client struct {
	addr           string
	conn           net.Conn
	nextID         uint64
	attemptTimeout time.Duration // zero uses clientAttemptTimeout
}

// clientAttemptTimeout bounds one client-port write+read round so a stalled
// peer cannot hang Request forever (attempts only bound retry count).
const clientAttemptTimeout = 2 * time.Second

// OpenClient creates a client session whose request ids derive from idBase.
// idBase must be nonzero and unique per session: ids are the dedup key, so
// two clients sharing a base collide in the leader's cache.
func OpenClient(addr string, idBase uint64) (*Client, error) {
	if idBase == 0 {
		return nil, ErrInvalidClientID
	}
	return &Client{
		addr:   addr,
		nextID: idBase*0x9E3779B97F4A7C15 | 1,
	}, nil
}

// Close drops the underlying connection (idempotent).
func (c *Client) Close() {
	c.drop()
}

func (c *Client) drop() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

// ReturnClientResponse decodes a response frame according to the kind the
// caller asked for (the wire carries no kind on responses).
func decodeClientResponse(kind ClientKind, f clientResponseView) (Response, error) {
	if f.result == 1 {
		if len(f.body) != 1 {
			return Response{}, ErrCorruption
		}
		switch ErrCode(f.body[0]) {
		case ErrCodeAbort:
			return Response{Kind: ResponseErr, Err: ClientErrorAbort}, nil
		case ErrCodeNotLeader:
			return Response{Kind: ResponseErr, Err: ClientErrorNotLeader}, nil
		default:
			return Response{}, ErrCorruption
		}
	}
	if f.result != 0 {
		return Response{}, ErrCorruption
	}
	switch kind {
	case ClientKindRead:
		return Response{Kind: ResponseRead, Data: clonePresent(f.body)}, nil
	case ClientKindWrite:
		return Response{Kind: ResponseWrite, Data: clonePresent(f.body)}, nil
	case ClientKindStatus:
		if len(f.body) != 32 {
			return Response{}, ErrCorruption
		}
		return Response{Kind: ResponseStatus, Status: Status{
			Leader:       NodeID(binary.LittleEndian.Uint64(f.body[0:8])),
			Term:         Term(binary.LittleEndian.Uint64(f.body[8:16])),
			CommitIndex:  Index(binary.LittleEndian.Uint64(f.body[16:24])),
			AppliedIndex: Index(binary.LittleEndian.Uint64(f.body[24:32])),
		}}, nil
	default:
		return Response{}, ErrCorruption
	}
}

// Request sends one request over a fresh-or-reused connection, retrying with
// the same id up to attempts rounds (reconnect included). Abort answers count
// as retryable. Returns ErrClientExhausted if all attempts fail.
func (c *Client) Request(kind ClientKind, body []byte, attempts int) (Response, error) {
	if attempts <= 0 {
		return Response{}, ErrInvalidAttempts
	}
	if kind > ClientKindStatus {
		return Response{}, ErrCorruption
	}
	id := c.nextID
	c.nextID += 2 // odd stride: ids never collide with ourselves
	timeout := c.attemptTimeout
	if timeout <= 0 {
		timeout = clientAttemptTimeout
	}
	frame, err := clientRequestFrame(id, kind, body)
	if err != nil {
		return Response{}, err
	}
	for attempt := 0; attempt < attempts; attempt++ {
		if c.conn == nil {
			conn, err := net.DialTimeout("tcp", c.addr, time.Second)
			if err != nil {
				continue
			}
			c.conn = conn
		}
		if err := c.conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			c.drop()
			continue
		}
		if err := writeFrame(c.conn, frame); err != nil {
			c.drop()
			continue
		}
		rframe, err := readFrame(c.conn)
		if err != nil {
			c.drop()
			continue
		}
		parsed, ok := parseClientResponse(rframe)
		if !ok {
			c.drop()
			continue
		}
		if parsed.id != id {
			c.drop()
			continue
		}
		resp, err := decodeClientResponse(kind, parsed)
		if err != nil {
			c.drop()
			continue
		}
		if resp.Kind == ResponseErr && resp.Err == ClientErrorAbort && attempt+1 < attempts {
			// Back off a touch: the original may still be executing and an
			// instant re-ask just earns another abort.
			time.Sleep(10 * time.Millisecond)
			continue
		}
		_ = c.conn.SetDeadline(time.Time{})
		return resp, nil
	}
	return Response{}, ErrClientExhausted
}

// WriteResponseIndex extracts the applied entry index embedded in a write
// response body (the leading u64LE, requiring at least 8 bytes).
func WriteResponseIndex(response *Response) (Index, bool) {
	if response == nil || response.Kind != ResponseWrite || len(response.Data) < 8 {
		return 0, false
	}
	return Index(binary.LittleEndian.Uint64(response.Data[:8])), true
}

// NetCluster is a wall-clock-driven cluster over loopback TCP: same scenarios
// as the deterministic simulator, with real sockets, goroutines and timeouts.
type NetCluster struct {
	baseDir  string
	seed     uint64
	config   Config
	size     int
	portBase uint16

	mu        sync.Mutex
	nodes     map[NodeID]*NetNode
	dirs      map[NodeID]string
	down      map[NodeID]struct{}
	nextReqID uint64

	pumpStop chan struct{}
	pumpDone chan struct{}
}

// OpenNetCluster opens n nodes (ids 1..=n) on peer ports portBase+1..+n and
// client ports port_base+ClientPortOffset+1..+n.
func OpenNetCluster(baseDir string, n int, portBase uint16, config Config, seed uint64) (*NetCluster, error) {
	if n < 1 {
		return nil, ErrInvalidClusterSize
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	c := &NetCluster{
		baseDir:   baseDir,
		seed:      seed,
		config:    config,
		size:      n,
		portBase:  portBase,
		nodes:     make(map[NodeID]*NetNode),
		dirs:      make(map[NodeID]string),
		down:      make(map[NodeID]struct{}),
		nextReqID: 1,
	}
	addrs := make(map[NodeID]string, n)
	for id := NodeID(1); id <= NodeID(n); id++ {
		addrs[id] = loopbackAddr(portBase + uint16(id))
	}
	for id := NodeID(1); id <= NodeID(n); id++ {
		if err := c.addNode(id, addrs); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *NetCluster) addNode(id NodeID, addrs map[NodeID]string) error {
	dirname := filepath.Join(c.baseDir, "n"+strconv.FormatUint(uint64(id), 10))
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return err
	}
	node, err := OpenNetNode(id, dirname, c.portBase+uint16(id), c.ClientPort(id), addrs, c.config, c.seed+uint64(id))
	if err != nil {
		return err
	}
	if err := node.Start(); err != nil {
		node.Close()
		return err
	}
	c.dirs[id] = dirname
	c.nodes[id] = node
	return nil
}

// ClientPort returns the client-port number for node id.
func (c *NetCluster) ClientPort(id NodeID) uint16 {
	return c.portBase + ClientPortOffset + uint16(id)
}

// ClientAddr returns the loopback dial address of node id's client port.
func (c *NetCluster) ClientAddr(id NodeID) string {
	return loopbackAddr(c.ClientPort(id))
}

// StartPumps starts a dedicated pump goroutine for pure client-port tests
// (the test goroutine blocks in socket I/O). Exclusive with harness mutators
// and readers; StopPumps before calling any of those or Close.
func (c *NetCluster) StartPumps() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pumpStop != nil {
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	c.pumpStop = stop
	c.pumpDone = done
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := c.PumpAll(); err != nil {
				return
			}
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
}

// StopPumps stops the dedicated pump goroutine if running (idempotent).
func (c *NetCluster) StopPumps() {
	c.mu.Lock()
	stop := c.pumpStop
	done := c.pumpDone
	c.pumpStop = nil
	c.pumpDone = nil
	c.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
}

// Close stops pumps and closes all live transport nodes.
func (c *NetCluster) Close() {
	c.StopPumps()
	c.mu.Lock()
	for _, n := range c.nodes {
		n.Close()
	}
	c.nodes = make(map[NodeID]*NetNode)
	c.dirs = make(map[NodeID]string)
	c.down = make(map[NodeID]struct{})
	c.mu.Unlock()
}

func (c *NetCluster) sortedIDsLocked() []NodeID {
	ids := make([]NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (c *NetCluster) leaderLocked() (NodeID, bool) {
	var found NodeID
	any := false
	for _, id := range c.sortedIDsLocked() {
		if c.nodes[id].node.IsLeader() {
			if any {
				return 0, false
			}
			found = id
			any = true
		}
	}
	if !any {
		return 0, false
	}
	return found, true
}

func (c *NetCluster) pumpAllLocked() error {
	for _, id := range c.sortedIDsLocked() {
		if err := c.nodes[id].Pump(); err != nil {
			return err
		}
	}
	return nil
}

// PumpAll pumps every live node once (network in, tick, network out).
func (c *NetCluster) PumpAll() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pumpAllLocked()
}

// Leader returns the live leader id when exactly one node considers itself
// leader.
func (c *NetCluster) Leader() (NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderLocked()
}

// RunUntilLeader polls (pumping) until a single leader emerges or deadlineMs
// elapses.
func (c *NetCluster) RunUntilLeader(deadlineMs uint64) (NodeID, error) {
	end := nowMs() + int64(deadlineMs)
	for nowMs() < end {
		if id, ok := c.Leader(); ok {
			return id, nil
		}
		if err := c.PumpAll(); err != nil {
			return 0, err
		}
		time.Sleep(2 * time.Millisecond)
	}
	return 0, ErrNoLeader
}

// Propose proposes a write command on the current leader.
func (c *NetCluster) Propose(command []byte) (Proposal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	lid, ok := c.leaderLocked()
	if !ok {
		return Proposal{}, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	idx, err := nd.node.Propose(command, LocalClient, RequestID(id))
	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			return Proposal{}, ErrNoLeader
		}
		return Proposal{}, err
	}
	return Proposal{Leader: lid, Index: idx, ID: RequestID(id)}, nil
}

// WaitCommitted polls (pumping) until some live node has committed index.
func (c *NetCluster) WaitCommitted(index Index, deadlineMs uint64) error {
	end := nowMs() + int64(deadlineMs)
	for nowMs() < end {
		c.mu.Lock()
		found := false
		for _, id := range c.sortedIDsLocked() {
			if c.nodes[id].node.Log.CommitIndex >= index {
				found = true
				break
			}
		}
		c.mu.Unlock()
		if found {
			return nil
		}
		if err := c.PumpAll(); err != nil {
			return err
		}
		time.Sleep(2 * time.Millisecond)
	}
	return ErrTimeout
}

// WaitApplied polls until a quorum of the leader's current config (among
// live nodes) has applied index.
func (c *NetCluster) WaitApplied(index Index, deadlineMs uint64) error {
	end := nowMs() + int64(deadlineMs)
	for nowMs() < end {
		c.mu.Lock()
		done := false
		if lid, ok := c.leaderLocked(); ok {
			ldr := c.nodes[lid].node
			quorum := ldr.ClusterSize()/2 + 1
			checked := 0
			all := true
			for _, id := range c.sortedIDsLocked() {
				if _, voter := ldr.VoterAddrs[id]; !voter {
					continue
				}
				checked++
				if c.nodes[id].node.AppliedIndex < index {
					all = false
				}
			}
			if checked >= quorum && all {
				done = true
			}
		}
		c.mu.Unlock()
		if done {
			return nil
		}
		if err := c.PumpAll(); err != nil {
			return err
		}
		time.Sleep(2 * time.Millisecond)
	}
	return ErrTimeout
}

// ProposeConfAdd proposes a single-step voter add on the current leader.
func (c *NetCluster) ProposeConfAdd(node NodeID, addr []byte) (ConfResult, error) {
	return c.proposeConf(ConfOpAdd, node, addr)
}

// ProposeConfRemove proposes a single-step voter remove on the current
// leader.
func (c *NetCluster) ProposeConfRemove(node NodeID) (ConfResult, error) {
	return c.proposeConf(ConfOpRemove, node, nil)
}

func (c *NetCluster) proposeConf(op ConfOp, node NodeID, addr []byte) (ConfResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	lid, ok := c.leaderLocked()
	if !ok {
		return ConfResult{}, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	idx, err := nd.node.ProposeConfChange(op, node, addr, LocalClient, RequestID(id))
	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			return ConfResult{}, ErrNoLeader
		}
		return ConfResult{}, err
	}
	return ConfResult{Leader: lid, Index: idx}, nil
}

// CurrentVoters returns a sorted copy of the current leader's voter list.
func (c *NetCluster) CurrentVoters() ([]Voter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	lid, ok := c.leaderLocked()
	if !ok {
		return nil, ErrNoLeader
	}
	return c.nodes[lid].node.Voters(), nil
}

// JoinNode opens a transport node as a NON-voter seeded with initialVoters
// (the live config) on port portBase+id. It follows passively until a
// committed conf change admits it; current voters then dial the addr carried
// by that entry via syncMembership.
func (c *NetCluster) JoinNode(id NodeID, initialVoters []Voter) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[id]; ok {
		return ErrAlreadyUp
	}
	delete(c.down, id)
	dirname := filepath.Join(c.baseDir, "n"+strconv.FormatUint(uint64(id), 10))
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return err
	}
	_, existed := c.dirs[id]
	c.dirs[id] = dirname
	// Seed the voter table on disk first: Node.Open prefers persisted voters
	// over static args, so the joining node opens without a self-vote.
	seedDB, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	if err := SaveVoters(kv.FromDB(seedDB), 0, initialVoters); err != nil {
		_ = seedDB.Close()
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	if err := seedDB.Close(); err != nil {
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	addrs := make(map[NodeID]string)
	for _, nid := range c.sortedIDsLocked() {
		addrs[nid] = loopbackAddr(c.portBase + uint16(nid))
	}
	node, err := OpenNetNode(id, dirname, c.portBase+uint16(id), c.ClientPort(id), addrs, c.config, c.seed+uint64(id))
	if err != nil {
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	if err := node.Start(); err != nil {
		node.Close()
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	c.nodes[id] = node
	return nil
}

// ReadLocal performs a direct (possibly stale) read from one node's state
// machine.
func (c *NetCluster) ReadLocal(id NodeID, command []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return nil, ErrUnknownNode
	}
	return n.store.Read(command)
}

// ReadOnLeader performs a full linearizable read from the current leader.
func (c *NetCluster) ReadOnLeader(command []byte, deadlineMs uint64) ([]byte, error) {
	c.mu.Lock()
	lid, ok := c.leaderLocked()
	if !ok {
		c.mu.Unlock()
		return nil, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	err := nd.node.ClientRead(command, LocalClient, RequestID(id))
	c.mu.Unlock()
	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			return nil, ErrNoLeader
		}
		return nil, err
	}
	const (
		outcomePending = iota
		outcomeOK
		outcomeAborted
		outcomeUnexpected
	)
	end := nowMs() + int64(deadlineMs)
	for nowMs() < end {
		if err := c.PumpAll(); err != nil {
			return nil, err
		}
		time.Sleep(2 * time.Millisecond)
		c.mu.Lock()
		outcome := outcomePending
		var out []byte
		for _, nid := range c.sortedIDsLocked() {
			resps := c.nodes[nid].node.TakeResponses()
			for j := range resps {
				r := resps[j]
				if outcome != outcomePending || r.ID != RequestID(id) {
					continue
				}
				switch r.Response.Kind {
				case ResponseRead:
					out = clonePresent(r.Response.Data)
					outcome = outcomeOK
				case ResponseErr:
					outcome = outcomeAborted
				default:
					outcome = outcomeUnexpected
				}
			}
		}
		c.mu.Unlock()
		switch outcome {
		case outcomePending:
		case outcomeOK:
			return out, nil
		case outcomeAborted:
			return nil, ErrAborted
		case outcomeUnexpected:
			return nil, ErrUnexpectedResponse
		}
	}
	return nil, ErrTimeout
}

// Kill crashes a node: stops threads, closes handles and its DB, and keeps
// its on-disk directory for restart.
func (c *NetCluster) Kill(id NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.nodes[id]
	if !ok {
		return ErrUnknownNode
	}
	delete(c.nodes, id)
	c.down[id] = struct{}{}
	n.Close()
	return nil
}

// Restart restarts a killed node from its persisted on-disk state on the same
// port.
func (c *NetCluster) Restart(id NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.nodes[id]; ok {
		return ErrAlreadyUp
	}
	delete(c.down, id)
	dirname, ok := c.dirs[id]
	if !ok {
		return ErrUnknownNode
	}
	addrs := make(map[NodeID]string)
	for pid := NodeID(1); pid <= NodeID(c.size); pid++ {
		addrs[pid] = loopbackAddr(c.portBase + uint16(pid))
	}
	node, err := OpenNetNode(id, dirname, c.portBase+uint16(id), c.ClientPort(id), addrs, c.config, c.seed+uint64(id))
	if err != nil {
		return err
	}
	if err := node.Start(); err != nil {
		node.Close()
		return err
	}
	c.nodes[id] = node
	return nil
}
