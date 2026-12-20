package raft

// 对应 Zig: src/raft/raft_codec.zig
//
// Wire format v1 (all integers little-endian; lengths are uvarints):
//
//	envelope := version:u8(=2) from:u64 to:u64 term:u64 message
//	message  := tag:u8 body
//
// Tags 1..12 mirror Message variants in declaration order; scalars are fixed
// u64, blobs are uvarint-len + bytes, enums are single bytes. Unknown
// version/tag/kind fails closed (ErrCorruption); trailing bytes after one
// envelope are also corruption (framing is the transport's job, so surplus
// bytes mean a framing bug and failing loudly is the point).
//
// Oversize envelopes are split into chunk frames (see ChunkEncode/Assembler)
// under a 17-byte header (tag u8 ++ total u64LE ++ offset u64LE). ChunkTag
// (0xFF) can never start a v1 envelope (those start with WireVersion == 2),
// so the receiver peeks one byte to route without a format bump.

import (
	"encoding/binary"

	"github.com/summer-boythink/furnacedb/kv"
)

// Wire protocol constants shared with the TCP transport.
const (
	// WireVersion is the envelope version byte written/required by v1 frames.
	WireVersion byte = 2
	// MaxFrameBytes is the transport frame cap (64MB). Larger envelopes travel
	// as chunk frames, never truncated.
	MaxFrameBytes = 64 << 20
	// ChunkTag is the leading byte of a chunked-transfer frame.
	ChunkTag byte = 0xFF
	// ChunkBytes is the payload size of each chunk frame emitted by the
	// sender (the final chunk may be shorter).
	ChunkBytes = 1 << 20
	// ChunkHeaderLen is the fixed chunk header size: tag u8 + total u64LE +
	// offset u64LE.
	ChunkHeaderLen = 1 + 8 + 8
	// MaxReassemblyBytes is the fail-closed cap on one reassembled transfer.
	MaxReassemblyBytes = 1 << 30
)

const (
	// maxAppendEntriesPerMessage mirrors the Zig codec's "absurd batch" cap.
	maxAppendEntriesPerMessage = 1 << 20
	// maxWireVoters is the membership sanity bound for wire voter lists.
	maxWireVoters = 4096
)

// ChunkEncode splits an encoded envelope into chunk frames of at most
// chunkSize payload bytes (clamped to >= 1). The caller must only pass data
// larger than MaxFrameBytes; empty input is rejected with ErrCorruption
// (matching the Zig assertion, without panicking).
func ChunkEncode(data []byte, chunkSize int) ([][]byte, error) {
	if len(data) == 0 {
		return nil, ErrCorruption
	}
	step := chunkSize
	if step < 1 {
		step = 1
	}
	n := len(data) / step
	if len(data)%step != 0 {
		n++
	}
	out := make([][]byte, 0, n)
	total := uint64(len(data))
	for off := 0; off < len(data); {
		l := len(data) - off
		if l > step {
			l = step
		}
		f := make([]byte, ChunkHeaderLen+l)
		f[0] = ChunkTag
		binary.LittleEndian.PutUint64(f[1:9], total)
		binary.LittleEndian.PutUint64(f[9:17], uint64(off))
		copy(f[ChunkHeaderLen:], data[off:off+l])
		out = append(out, f)
		off += l
	}
	return out, nil
}

// Assembler is the incremental reassembly state for one chunked transfer.
// A reader owns one Assembler; frames of one transfer arrive back-to-back.
type Assembler struct {
	total    uint64
	buf      []byte
	received int
	active   bool
}

// Reset aborts any in-progress transfer (idempotent; Go GC owns the buffer).
func (a *Assembler) Reset() {
	a.total = 0
	a.buf = nil
	a.received = 0
	a.active = false
}

func (a *Assembler) abort() {
	a.total = 0
	a.buf = nil
	a.received = 0
	a.active = false
}

// Feed consumes one chunk frame. It returns (nil, nil) while the transfer is
// still in progress and the complete owned envelope bytes exactly once when
// the final chunk arrives. Any violation (bad tag, gap, overlap, size lie,
// over-cap) fails closed with ErrCorruption; in-progress violations abort the
// transfer so the sender retries the snapshot at Raft level.
func (a *Assembler) Feed(frame []byte) ([]byte, error) {
	if len(frame) < ChunkHeaderLen+1 || frame[0] != ChunkTag {
		return nil, ErrCorruption
	}
	total := binary.LittleEndian.Uint64(frame[1:9])
	offset := binary.LittleEndian.Uint64(frame[9:17])
	payload := frame[ChunkHeaderLen:]
	if total == 0 || total > MaxReassemblyBytes {
		a.abort()
		return nil, ErrCorruption
	}
	if !a.active {
		if offset != 0 {
			return nil, ErrCorruption
		}
		a.buf = make([]byte, int(total))
		a.total = total
		a.received = 0
		a.active = true
	}
	if total != a.total {
		a.abort()
		return nil, ErrCorruption
	}
	if offset != uint64(a.received) {
		a.abort()
		return nil, ErrCorruption
	}
	if uint64(len(payload)) > total-offset {
		a.abort()
		return nil, ErrCorruption
	}
	copy(a.buf[a.received:], payload)
	a.received += len(payload)
	if uint64(a.received) == a.total {
		done := a.buf
		a.total = 0
		a.buf = nil
		a.received = 0
		a.active = false
		return done, nil
	}
	return nil, nil
}

// wireReader is the bounds-checked cursor over one envelope buffer.
type wireReader struct {
	buf []byte
	pos int
}

func (r *wireReader) u8() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, ErrCorruption
	}
	b := r.buf[r.pos]
	r.pos++
	return b, nil
}

func (r *wireReader) u64() (uint64, error) {
	if r.pos+8 > len(r.buf) {
		return 0, ErrCorruption
	}
	v := binary.LittleEndian.Uint64(r.buf[r.pos : r.pos+8])
	r.pos += 8
	return v, nil
}

func (r *wireReader) uvarint() (uint64, error) {
	v, n, err := decodeUvarint64(r.buf[r.pos:])
	if err != nil {
		return 0, err
	}
	r.pos += n
	return v, nil
}

func (r *wireReader) bytes() ([]byte, error) {
	l, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	s, err := checkedSliceUint(r.buf, r.pos, l)
	if err != nil {
		return nil, err
	}
	r.pos += len(s)
	return s, nil
}

func wirePutU64(dst []byte, v uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	return append(dst, b[:]...)
}

func wirePutBytes(dst []byte, b []byte) []byte {
	dst = kv.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// clonePresent returns a non-nil owned copy of b (preserving an empty but
// present payload vs a nil/absent one).
func clonePresent(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// encodeVotersWire encodes a voter list: count uvarint ++ per voter
// {id u64 LE, addrlen uvarint, addr}. Strict both ways (empty addrs are
// allowed for in-process membership; id 0 and oversized addrs fail closed).
func encodeVotersWire(dst []byte, voters []Voter) ([]byte, error) {
	dst = kv.AppendUvarint(dst, uint64(len(voters)))
	for i := range voters {
		v := &voters[i]
		if v.ID == 0 || len(v.Addr) > MaxConfAddr {
			return nil, ErrCorruption
		}
		dst = wirePutU64(dst, uint64(v.ID))
		dst = wirePutBytes(dst, v.Addr)
	}
	return dst, nil
}

func decodeVotersWire(r *wireReader) ([]Voter, error) {
	nVal, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if nVal > maxWireVoters {
		return nil, ErrCorruption
	}
	n := int(nVal)
	out := make([]Voter, n)
	for i := 0; i < n; i++ {
		id, err := r.u64()
		if err != nil {
			return nil, err
		}
		if id == 0 {
			return nil, ErrCorruption
		}
		addr, err := r.bytes()
		if err != nil {
			return nil, err
		}
		if len(addr) > MaxConfAddr {
			return nil, ErrCorruption
		}
		out[i] = Voter{ID: NodeID(id), Addr: clonePresent(addr)}
	}
	return out, nil
}

func encodeEntryWire(dst []byte, e *Entry) ([]byte, error) {
	dst = wirePutU64(dst, uint64(e.Index))
	dst = wirePutU64(dst, uint64(e.Term))
	if e.Conf != nil {
		if e.Command != nil {
			return nil, ErrCorruption
		}
		dst = append(dst, 2)
		payload, err := e.Conf.Encode()
		if err != nil {
			return nil, err
		}
		dst = wirePutBytes(dst, payload)
		return dst, nil
	}
	if e.Command != nil {
		dst = append(dst, 1)
		return wirePutBytes(dst, e.Command), nil
	}
	return append(dst, 0), nil
}

func decodeEntryWire(r *wireReader) (Entry, error) {
	index, err := r.u64()
	if err != nil {
		return Entry{}, err
	}
	term, err := r.u64()
	if err != nil {
		return Entry{}, err
	}
	has, err := r.u8()
	if err != nil {
		return Entry{}, err
	}
	switch has {
	case 0:
		return Entry{Index: Index(index), Term: Term(term)}, nil
	case 1:
		cmd, err := r.bytes()
		if err != nil {
			return Entry{}, err
		}
		return Entry{Index: Index(index), Term: Term(term), Command: clonePresent(cmd)}, nil
	case 2:
		payload, err := r.bytes()
		if err != nil {
			return Entry{}, err
		}
		cf, err := DecodeConfChange(payload)
		if err != nil {
			return Entry{}, err
		}
		return Entry{Index: Index(index), Term: Term(term), Conf: &cf}, nil
	default:
		return Entry{}, ErrCorruption
	}
}

func encodeRequestWire(dst []byte, q *Request) ([]byte, error) {
	switch q.Kind {
	case RequestRead:
		dst = append(dst, 0)
		return wirePutBytes(dst, q.Command), nil
	case RequestWrite:
		dst = append(dst, 1)
		return wirePutBytes(dst, q.Command), nil
	case RequestStatus:
		return append(dst, 2), nil
	default:
		return nil, ErrCorruption
	}
}

func decodeRequestWire(r *wireReader) (Request, error) {
	tag, err := r.u8()
	if err != nil {
		return Request{}, err
	}
	switch tag {
	case 0:
		cmd, err := r.bytes()
		if err != nil {
			return Request{}, err
		}
		return Request{Kind: RequestRead, Command: clonePresent(cmd)}, nil
	case 1:
		cmd, err := r.bytes()
		if err != nil {
			return Request{}, err
		}
		return Request{Kind: RequestWrite, Command: clonePresent(cmd)}, nil
	case 2:
		return Request{Kind: RequestStatus}, nil
	default:
		return Request{}, ErrCorruption
	}
}

func encodeResponseWire(dst []byte, resp *Response) ([]byte, error) {
	switch resp.Kind {
	case ResponseRead:
		dst = append(dst, 0)
		return wirePutBytes(dst, resp.Data), nil
	case ResponseWrite:
		dst = append(dst, 1)
		return wirePutBytes(dst, resp.Data), nil
	case ResponseStatus:
		dst = append(dst, 2)
		dst = wirePutU64(dst, uint64(resp.Status.Leader))
		dst = wirePutU64(dst, uint64(resp.Status.Term))
		dst = wirePutU64(dst, uint64(resp.Status.CommitIndex))
		dst = wirePutU64(dst, uint64(resp.Status.AppliedIndex))
		return dst, nil
	case ResponseErr:
		dst = append(dst, 3)
		switch resp.Err {
		case ClientErrorAbort:
			return append(dst, 0), nil
		case ClientErrorNotLeader:
			return append(dst, 1), nil
		default:
			return nil, ErrCorruption
		}
	default:
		return nil, ErrCorruption
	}
}

func decodeResponseWire(r *wireReader) (Response, error) {
	tag, err := r.u8()
	if err != nil {
		return Response{}, err
	}
	switch tag {
	case 0:
		data, err := r.bytes()
		if err != nil {
			return Response{}, err
		}
		return Response{Kind: ResponseRead, Data: clonePresent(data)}, nil
	case 1:
		data, err := r.bytes()
		if err != nil {
			return Response{}, err
		}
		return Response{Kind: ResponseWrite, Data: clonePresent(data)}, nil
	case 2:
		leader, err := r.u64()
		if err != nil {
			return Response{}, err
		}
		term, err := r.u64()
		if err != nil {
			return Response{}, err
		}
		commitIndex, err := r.u64()
		if err != nil {
			return Response{}, err
		}
		appliedIndex, err := r.u64()
		if err != nil {
			return Response{}, err
		}
		return Response{Kind: ResponseStatus, Status: Status{
			Leader:       NodeID(leader),
			Term:         Term(term),
			CommitIndex:  Index(commitIndex),
			AppliedIndex: Index(appliedIndex),
		}}, nil
	case 3:
		code, err := r.u8()
		if err != nil {
			return Response{}, err
		}
		var ce ClientError
		switch code {
		case 0:
			ce = ClientErrorAbort
		case 1:
			ce = ClientErrorNotLeader
		default:
			return Response{}, ErrCorruption
		}
		return Response{Kind: ResponseErr, Err: ce}, nil
	default:
		return Response{}, ErrCorruption
	}
}

func encodeMessageWire(dst []byte, m *Message) ([]byte, error) {
	arms := 0
	if m.Campaign != nil {
		arms++
	}
	if m.CampaignResponse != nil {
		arms++
	}
	if m.Heartbeat != nil {
		arms++
	}
	if m.HeartbeatResponse != nil {
		arms++
	}
	if m.Append != nil {
		arms++
	}
	if m.AppendResponse != nil {
		arms++
	}
	if m.Read != nil {
		arms++
	}
	if m.ReadResponse != nil {
		arms++
	}
	if m.Snapshot != nil {
		arms++
	}
	if m.SnapshotResponse != nil {
		arms++
	}
	if m.ClientRequest != nil {
		arms++
	}
	if m.ClientResponse != nil {
		arms++
	}
	if arms != 1 {
		return nil, ErrCorruption
	}
	switch {
	case m.Campaign != nil:
		c := m.Campaign
		dst = append(dst, 1)
		dst = wirePutU64(dst, uint64(c.LastIndex))
		dst = wirePutU64(dst, uint64(c.LastTerm))
		return dst, nil
	case m.CampaignResponse != nil:
		c := m.CampaignResponse
		dst = append(dst, 2)
		if c.Vote {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
		return dst, nil
	case m.Heartbeat != nil:
		h := m.Heartbeat
		dst = append(dst, 3)
		dst = wirePutU64(dst, uint64(h.LastIndex))
		dst = wirePutU64(dst, uint64(h.CommitIndex))
		dst = wirePutU64(dst, uint64(h.ReadSeq))
		return dst, nil
	case m.HeartbeatResponse != nil:
		h := m.HeartbeatResponse
		dst = append(dst, 4)
		dst = wirePutU64(dst, uint64(h.MatchIndex))
		dst = wirePutU64(dst, uint64(h.ReadSeq))
		return dst, nil
	case m.Append != nil:
		a := m.Append
		dst = append(dst, 5)
		dst = wirePutU64(dst, uint64(a.BaseIndex))
		dst = wirePutU64(dst, uint64(a.BaseTerm))
		dst = kv.AppendUvarint(dst, uint64(len(a.Entries)))
		for i := range a.Entries {
			var err error
			dst, err = encodeEntryWire(dst, &a.Entries[i])
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case m.AppendResponse != nil:
		a := m.AppendResponse
		dst = append(dst, 6)
		dst = wirePutU64(dst, uint64(a.MatchIndex))
		dst = wirePutU64(dst, uint64(a.RejectIndex))
		return dst, nil
	case m.Read != nil:
		dst = append(dst, 7)
		dst = wirePutU64(dst, uint64(m.Read.Seq))
		return dst, nil
	case m.ReadResponse != nil:
		dst = append(dst, 8)
		dst = wirePutU64(dst, uint64(m.ReadResponse.Seq))
		return dst, nil
	case m.Snapshot != nil:
		s := m.Snapshot
		dst = append(dst, 9)
		dst = wirePutU64(dst, uint64(s.LastIndex))
		dst = wirePutU64(dst, uint64(s.LastTerm))
		dst = wirePutBytes(dst, s.Data)
		var err error
		dst, err = encodeVotersWire(dst, s.Voters)
		if err != nil {
			return nil, err
		}
		dst = wirePutU64(dst, uint64(s.VotersIndex))
		return dst, nil
	case m.SnapshotResponse != nil:
		dst = append(dst, 10)
		if m.SnapshotResponse.OK {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
		return dst, nil
	case m.ClientRequest != nil:
		c := m.ClientRequest
		dst = append(dst, 11)
		dst = wirePutU64(dst, uint64(c.ReplyTo))
		dst = wirePutU64(dst, uint64(c.ID))
		return encodeRequestWire(dst, &c.Request)
	case m.ClientResponse != nil:
		c := m.ClientResponse
		dst = append(dst, 12)
		dst = wirePutU64(dst, uint64(c.ReplyTo))
		dst = wirePutU64(dst, uint64(c.ID))
		return encodeResponseWire(dst, &c.Response)
	default:
		return nil, ErrCorruption
	}
}

func decodeMessageWire(r *wireReader) (Message, error) {
	tag, err := r.u8()
	if err != nil {
		return Message{}, err
	}
	switch tag {
	case 1:
		lastIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		lastTerm, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{Campaign: &CampaignMessage{
			LastIndex: Index(lastIndex),
			LastTerm:  Term(lastTerm),
		}}, nil
	case 2:
		vote, err := r.u8()
		if err != nil {
			return Message{}, err
		}
		return Message{CampaignResponse: &CampaignResponseMessage{Vote: vote != 0}}, nil
	case 3:
		lastIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		commitIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		readSeq, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{Heartbeat: &HeartbeatMessage{
			LastIndex:   Index(lastIndex),
			CommitIndex: Index(commitIndex),
			ReadSeq:     ReadSequence(readSeq),
		}}, nil
	case 4:
		matchIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		readSeq, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{HeartbeatResponse: &HeartbeatResponseMessage{
			MatchIndex: Index(matchIndex),
			ReadSeq:    ReadSequence(readSeq),
		}}, nil
	case 5:
		baseIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		baseTerm, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		n, err := r.uvarint()
		if err != nil {
			return Message{}, err
		}
		if n > maxAppendEntriesPerMessage {
			return Message{}, ErrCorruption
		}
		// Each entry is at least 17 bytes (index u64 + term u64 + has u8).
		// Reject impossible counts before allocating a huge slice.
		if n > uint64(len(r.buf)-r.pos)/17 {
			return Message{}, ErrCorruption
		}
		entries := make([]Entry, int(n))
		for i := range entries {
			e, err := decodeEntryWire(r)
			if err != nil {
				return Message{}, err
			}
			entries[i] = e
		}
		return Message{Append: &AppendMessage{
			BaseIndex: Index(baseIndex),
			BaseTerm:  Term(baseTerm),
			Entries:   entries,
		}}, nil
	case 6:
		matchIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		rejectIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{AppendResponse: &AppendResponseMessage{
			MatchIndex:  Index(matchIndex),
			RejectIndex: Index(rejectIndex),
		}}, nil
	case 7:
		seq, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{Read: &ReadMessage{Seq: ReadSequence(seq)}}, nil
	case 8:
		seq, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{ReadResponse: &ReadResponseMessage{Seq: ReadSequence(seq)}}, nil
	case 9:
		lastIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		lastTerm, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		data, err := r.bytes()
		if err != nil {
			return Message{}, err
		}
		voters, err := decodeVotersWire(r)
		if err != nil {
			return Message{}, err
		}
		votersIndex, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		return Message{Snapshot: &SnapshotMessage{
			LastIndex:   Index(lastIndex),
			LastTerm:    Term(lastTerm),
			Data:        clonePresent(data),
			Voters:      voters,
			VotersIndex: Index(votersIndex),
		}}, nil
	case 10:
		ok, err := r.u8()
		if err != nil {
			return Message{}, err
		}
		return Message{SnapshotResponse: &SnapshotResponseMessage{OK: ok != 0}}, nil
	case 11:
		replyTo, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		id, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		req, err := decodeRequestWire(r)
		if err != nil {
			return Message{}, err
		}
		return Message{ClientRequest: &ClientRequestMessage{
			ReplyTo: NodeID(replyTo),
			ID:      RequestID(id),
			Request: req,
		}}, nil
	case 12:
		replyTo, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		id, err := r.u64()
		if err != nil {
			return Message{}, err
		}
		resp, err := decodeResponseWire(r)
		if err != nil {
			return Message{}, err
		}
		return Message{ClientResponse: &ClientResponseMessage{
			ReplyTo:  NodeID(replyTo),
			ID:       RequestID(id),
			Response: resp,
		}}, nil
	default:
		return Message{}, ErrCorruption
	}
}

// EncodeEnvelope encodes one envelope into owned wire bytes.
func EncodeEnvelope(env *Envelope) ([]byte, error) {
	if env == nil {
		return nil, ErrCorruption
	}
	out := make([]byte, 0, 64)
	out = append(out, WireVersion)
	out = wirePutU64(out, uint64(env.From))
	out = wirePutU64(out, uint64(env.To))
	out = wirePutU64(out, uint64(env.Term))
	out, err := encodeMessageWire(out, &env.Message)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DecodeEnvelope decodes exactly one envelope from buf. Trailing bytes after
// one envelope are corruption, as is any unknown version/tag/kind; truncated
// fixed fields fail with ErrCorruption and truncated varints with
// ErrTruncated/ErrOverflow.
func DecodeEnvelope(buf []byte) (Envelope, error) {
	r := wireReader{buf: buf}
	version, err := r.u8()
	if err != nil {
		return Envelope{}, ErrCorruption
	}
	if version != WireVersion {
		return Envelope{}, ErrCorruption
	}
	from, err := r.u64()
	if err != nil {
		return Envelope{}, err
	}
	to, err := r.u64()
	if err != nil {
		return Envelope{}, err
	}
	term, err := r.u64()
	if err != nil {
		return Envelope{}, err
	}
	msg, err := decodeMessageWire(&r)
	if err != nil {
		return Envelope{}, err
	}
	if r.pos != len(buf) {
		return Envelope{}, ErrCorruption
	}
	return Envelope{
		From:    NodeID(from),
		To:      NodeID(to),
		Term:    Term(term),
		Message: msg,
	}, nil
}
