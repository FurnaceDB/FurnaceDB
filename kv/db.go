// db.go 对应 Zig: src/kv/db.zig
package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
)

// ErrAlreadyExists 表示 Open 时目标数据库已存在且 Options.ErrorIfExists 为真。
var ErrAlreadyExists = fmt.Errorf("furnacedb: already exists: %w", os.ErrExist)

// ErrInvalidDowngrade 表示 FormatMajorVersion 只允许向前棘轮，拒绝降级。
var ErrInvalidDowngrade = errors.New("furnacedb: invalid format major version downgrade")

// ActiveTxn 是一个活跃事务登记（first-committer-wins 与行锁归属）。
type ActiveTxn struct {
	ID       uint64
	BeginSeq SequenceNum
}

// PendingUnique 是一个待提交的唯一索引前缀占用登记。
type PendingUnique struct {
	Owner  uint64
	Cursor int
}

// TableStats 是表统计聚合结果。
type TableStats struct {
	NumFiles   int
	NumEntries int
	TotalBytes uint64
}

// DB 是 LSM 存储编排器：MemTable + WAL + SSTables + Manifest + 压缩 +
// 快照 + batch + 迭代器 + checkpoint + 事务支持钩子。
type DB struct {
	mu sync.Mutex

	dirname string
	opts    Options

	mem        *MemTable
	immutables []*MemTable

	version    Version
	nextFile   uint64
	lastSeq    SequenceNum
	formatVer  FormatMajorVersion
	walNum     uint64
	log        *WalWriter
	snapshots  []SequenceNum
	rangeDels  RangeDelStore
	rangeKeys  RangeKeyStore
	fileCache  *FileCache
	blockCache *BlockCache
	closed     bool
	dirty      bool
	metrics    Metrics

	recentWrites  map[string]SequenceNum
	activeTxns    []ActiveTxn
	nextTxnID     uint64
	rowLocks      map[string]uint64
	pendingUnique map[string]PendingUnique
	lastRangeSeq  SequenceNum

	// replayedWALs are old WAL files whose records were folded into the
	// active memtable at Open; kept for crash durability until that memtable
	// is flushed to SST, then removed with its fresh WAL.
	replayedWALs []uint64
	replayMemLog uint64

	// 事件回调在解锁后同步派发，避免回调重入 DB 造成自锁。
	pendingEvents []func()
}

type replaySpan struct {
	start []byte
	end   []byte
	seq   SequenceNum
}

// Open 打开或创建数据库，并重放 WAL 到活跃 memtable。
func Open(dirname string, opts Options) (*DB, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if !opts.ReadOnly {
		if err := os.MkdirAll(dirname, 0o777); err != nil {
			return nil, err
		}
	}
	existing, err := LoadVersion(dirname)
	if err != nil {
		return nil, err
	}
	if existing == nil && (!opts.CreateIfMissing || opts.ReadOnly) {
		return nil, ErrNotFound
	}
	if existing != nil && opts.ErrorIfExists {
		return nil, ErrAlreadyExists
	}

	db := &DB{
		dirname:       dirname,
		opts:          opts,
		version:       NewVersion(),
		nextFile:      1,
		lastSeq:       0,
		formatVer:     opts.FormatMajorVersion,
		log:           NewWalWriter(),
		fileCache:     NewFileCache(opts.FileCacheCapacity),
		blockCache:    NewBlockCache(opts.BlockCacheCapacity),
		metrics:       Metrics{},
		recentWrites:  make(map[string]SequenceNum),
		nextTxnID:     1,
		rowLocks:      make(map[string]uint64),
		pendingUnique: make(map[string]PendingUnique),
	}
	if existing != nil {
		db.version = *existing.Version
		db.nextFile = existing.NextFile
		db.lastSeq = existing.LastSeq
		if existing.Format > db.formatVer {
			db.formatVer = existing.Format
		}
	}

	if opts.WALDir != "" && !opts.ReadOnly {
		if err := os.MkdirAll(opts.WALDir, 0o777); err != nil {
			return nil, err
		}
	}
	walDir := db.walDir()
	replayMem := NewMemTable(0, opts.MemtableBackend)
	var spans []replaySpan
	var replayedWals []uint64
	replayedMax := db.lastSeq
	hasLiveLogs := false
	upper := db.nextFile + 4
	if db.nextFile < 4 {
		upper = 8
	}
	for n := uint64(1); n < upper; n++ {
		lp := WALPath(walDir, n)
		recs, rerr := ReadFileRecords(lp)
		if rerr != nil {
			continue
		}
		if len(recs) == 0 {
			continue
		}
		hasLiveLogs = true
		replayedWals = append(replayedWals, n)
		for _, payload := range recs {
			b, derr := DecodeBatch(payload)
			if derr != nil {
				continue
			}
			base := b.Seq
			if base == 0 {
				base = replayedMax + 1
			}
			for idx := range b.Ops {
				op := &b.Ops[idx]
				s := base + SequenceNum(idx)
				replayMem.Put(s, op.Kind, op.Key, op.Value)
				if s > replayedMax {
					replayedMax = s
				}
			}
			rseq := base + SequenceNum(b.PointLen())
			for i := range b.RangeDels {
				rd := &b.RangeDels[i]
				if aerr := db.rangeDels.Add(rd.Start, rd.End, rseq); aerr != nil {
					return nil, aerr
				}
				if rseq > replayedMax {
					replayedMax = rseq
				}
				spans = append(spans, replaySpan{
					start: cloneBytesPresent(rd.Start),
					end:   cloneBytesPresent(rd.End),
					seq:   rseq,
				})
				rseq++
			}
			for i := range b.RangeKeys {
				rk := &b.RangeKeys[i]
				var kerr error
				switch rk.Kind {
				case 1:
					kerr = db.rangeKeys.RangeKeySet(rk.Start, rk.End, rk.Suffix, rk.Value, rseq)
				case 2:
					kerr = db.rangeKeys.RangeKeyUnset(rk.Start, rk.End, rk.Suffix, rseq)
				case 3:
					kerr = db.rangeKeys.RangeKeyDelete(rk.Start, rk.End, rseq)
				}
				if kerr != nil && !errors.Is(kerr, ErrEmptyRange) {
					return nil, kerr
				}
				if rseq > replayedMax {
					replayedMax = rseq
				}
				rseq++
			}
		}
	}
	// A WAL found above the manifest's next_file (crash between WAL sync and
	// manifest persist) must never collide with the fresh WAL we adopt now.
	for _, n := range replayedWals {
		if n >= db.nextFile {
			db.nextFile = n + 1
		}
	}
	db.lastSeq = replayedMax
	if err := db.loadKeyspans(); err != nil {
		return nil, err
	}

	if hasLiveLogs {
		replayMem.LogNum = db.nextFile
		db.mem = replayMem
		db.walNum = db.nextFile
		db.replayMemLog = db.walNum
		db.replayedWALs = append([]uint64(nil), replayedWals...)
		db.nextFile++
		for _, sp := range spans {
			if err := db.materializeRangeDel(sp.start, sp.end, sp.seq, db.lastSeq); err != nil {
				return nil, err
			}
		}
		if !opts.ReadOnly {
			if err := db.persistManifest(); err != nil {
				return nil, err
			}
		}
	} else {
		db.mem = NewMemTable(db.nextFile, opts.MemtableBackend)
		db.walNum = db.nextFile
		db.nextFile++
		if !opts.ReadOnly {
			if err := db.persistManifest(); err != nil {
				return nil, err
			}
		}
	}
	db.drainEventsOpen()
	return db, nil
}

// ---------------------------------------------------------------------------
// 事件队列（回调在释放 DB 锁后同步触发）
// ---------------------------------------------------------------------------

func (db *DB) queueEvent(fn func()) {
	db.pendingEvents = append(db.pendingEvents, fn)
}

func (db *DB) finishOp() {
	ev := db.pendingEvents
	db.pendingEvents = nil
	db.mu.Unlock()
	for _, fn := range ev {
		fn()
	}
}

func (db *DB) drainEventsOpen() {
	ev := db.pendingEvents
	db.pendingEvents = nil
	for _, fn := range ev {
		fn()
	}
}

func (db *DB) flushBegin(info FlushInfo) {
	fn := db.opts.Listener.OnFlushBegin
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(&info) })
}

func (db *DB) flushEnd(info FlushInfo) {
	fn := db.opts.Listener.OnFlushEnd
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(&info) })
}

func (db *DB) compactionBegin(info CompactionInfo) {
	fn := db.opts.Listener.OnCompactionBegin
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(&info) })
}

func (db *DB) compactionEnd(info CompactionInfo) {
	fn := db.opts.Listener.OnCompactionEnd
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(&info) })
}

func (db *DB) walCreated(info WalInfo) {
	fn := db.opts.Listener.OnWalCreated
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(&info) })
}

func (db *DB) manifestCreated(nextFile uint64) {
	fn := db.opts.Listener.OnManifestCreated
	if fn == nil {
		return
	}
	db.queueEvent(func() { fn(nextFile) })
}

// ---------------------------------------------------------------------------
// Close / Sync / 状态检查
// ---------------------------------------------------------------------------

func (db *DB) checkOpen() error {
	if db.closed {
		return ErrClosed
	}
	return nil
}

func (db *DB) checkWritable() error {
	if err := db.checkOpen(); err != nil {
		return err
	}
	if db.opts.ReadOnly {
		return ErrReadOnly
	}
	return nil
}

func (db *DB) walDir() string {
	if db.opts.WALDir != "" {
		return db.opts.WALDir
	}
	return db.dirname
}

// Close 持久化脏状态并释放资源；错误通过返回值报告（也见 CloseWithError）。
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.finishOp()
	return db.closeLocked()
}

// CloseWithError 与 Close 相同，并把持久化失败暴露给调用方。
func (db *DB) CloseWithError() error {
	db.mu.Lock()
	defer db.finishOp()
	return db.closeLocked()
}

func (db *DB) closeLocked() error {
	if db.closed {
		return nil
	}
	db.closed = true
	var err error
	if !db.opts.ReadOnly && db.dirty {
		if err = db.syncWalLocked(); err == nil {
			if err = db.persistManifestLocked(); err == nil {
				err = db.persistKeyspansLocked()
			}
		}
	}
	db.freeResourcesLocked()
	return err
}

// SyncAll 持久化所有脏状态但不关闭数据库。
func (db *DB) SyncAll() error {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return nil
	}
	if db.opts.ReadOnly || !db.dirty {
		return nil
	}
	if err := db.syncWalLocked(); err != nil {
		return err
	}
	if err := db.persistManifestLocked(); err != nil {
		return err
	}
	if err := db.persistKeyspansLocked(); err != nil {
		return err
	}
	db.dirty = false
	return nil
}

func (db *DB) freeResourcesLocked() {
	if db.mem != nil {
		db.mem.Deinit()
		db.mem = nil
	}
	for _, m := range db.immutables {
		m.Deinit()
	}
	db.immutables = nil
	db.version.Deinit()
	db.log.Deinit()
	db.snapshots = nil
	db.recentWrites = nil
	db.activeTxns = nil
	db.rowLocks = nil
	db.pendingUnique = nil
	db.rangeDels = RangeDelStore{}
	db.rangeKeys = RangeKeyStore{}
	if db.fileCache != nil {
		db.fileCache.Deinit()
		db.fileCache = nil
	}
	db.blockCache = nil
}

func fsyncPath(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (db *DB) persistManifest() error {
	return db.persistManifestLocked()
}

func (db *DB) persistManifestLocked() error {
	buf := db.version.EncodeWithFormat(nil, db.nextFile, db.lastSeq, db.formatVer)
	mpath := JoinPath(db.dirname, "MANIFEST")
	tpath := JoinPath(db.dirname, "MANIFEST.tmp")
	if err := os.WriteFile(tpath, buf, 0o666); err != nil {
		return err
	}
	if err := fsyncPath(tpath); err != nil {
		return err
	}
	if err := os.Rename(tpath, mpath); err != nil {
		return err
	}
	cpath := JoinPath(db.dirname, "CURRENT")
	if err := os.WriteFile(cpath, []byte("MANIFEST\n"), 0o666); err != nil {
		return err
	}
	db.manifestCreated(db.nextFile)
	if db.opts.ParanoidChecks {
		if err := db.verifyManifestLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) verifyManifestLocked() error {
	check, err := LoadVersion(db.dirname)
	if err != nil {
		return err
	}
	if check == nil {
		return ErrCorruption
	}
	if check.NextFile != db.nextFile {
		return ErrCorruption
	}
	if check.LastSeq != db.lastSeq {
		return ErrCorruption
	}
	if check.Version.NumFiles() != db.version.NumFiles() {
		return ErrCorruption
	}
	return nil
}

func (db *DB) paranoidVerifyTableLocked(fileNum uint64) error {
	if !db.opts.ParanoidChecks {
		return nil
	}
	sp := SSTPath(db.dirname, fileNum)
	r, err := OpenTableReaderFile(sp)
	if err != nil {
		return err
	}
	r.Deinit()
	return nil
}

func (db *DB) persistKeyspansLocked() error {
	var rd []byte
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], uint32(len(db.rangeDels.Spans)))
	rd = append(rd, b4[:]...)
	var b8 [8]byte
	for i := range db.rangeDels.Spans {
		s := &db.rangeDels.Spans[i]
		rd = AppendUvarint(rd, uint64(len(s.Start)))
		rd = append(rd, s.Start...)
		rd = AppendUvarint(rd, uint64(len(s.End)))
		rd = append(rd, s.End...)
		binary.LittleEndian.PutUint64(b8[:], uint64(s.Seq))
		rd = append(rd, b8[:]...)
	}
	rdPath := JoinPath(db.dirname, "RANGEDELS")
	if err := os.WriteFile(rdPath, rd, 0o666); err != nil {
		return err
	}

	var kb []byte
	binary.LittleEndian.PutUint32(b4[:], uint32(len(db.rangeKeys.Spans)))
	kb = append(kb, b4[:]...)
	for i := range db.rangeKeys.Spans {
		s := &db.rangeKeys.Spans[i]
		kb = append(kb, byte(s.Kind))
		kb = AppendUvarint(kb, uint64(len(s.Start)))
		kb = append(kb, s.Start...)
		kb = AppendUvarint(kb, uint64(len(s.End)))
		kb = append(kb, s.End...)
		kb = AppendUvarint(kb, uint64(len(s.Suffix)))
		kb = append(kb, s.Suffix...)
		if s.Kind == RangeKeyKindSet {
			kb = AppendUvarint(kb, uint64(len(s.Value)))
			kb = append(kb, s.Value...)
		}
		binary.LittleEndian.PutUint64(b8[:], uint64(s.Seq))
		kb = append(kb, b8[:]...)
	}
	rkPath := JoinPath(db.dirname, "RANGEKEYS")
	return os.WriteFile(rkPath, kb, 0o666)
}

func (db *DB) loadKeyspans() error {
	rdPath := JoinPath(db.dirname, "RANGEDELS")
	if data, err := os.ReadFile(rdPath); err == nil {
		if len(data) >= 4 {
			n := binary.LittleEndian.Uint32(data[0:4])
			pos := 4
			for i := uint32(0); i < n; i++ {
				if pos > len(data) {
					break
				}
				sl, sln, derr := DecodeUvarint(data[pos:])
				if derr != nil {
					break
				}
				pos += sln
				st, serr := CheckedSlice(data, pos, sl)
				if serr != nil {
					break
				}
				pos += len(st)
				if pos > len(data) {
					break
				}
				el, eln, derr := DecodeUvarint(data[pos:])
				if derr != nil {
					break
				}
				pos += eln
				en, eerr := CheckedSlice(data, pos, el)
				if eerr != nil {
					break
				}
				pos += len(en)
				if pos+8 > len(data) {
					break
				}
				sq := SequenceNum(binary.LittleEndian.Uint64(data[pos : pos+8]))
				pos += 8
				if aerr := db.rangeDels.Add(st, en, sq); aerr != nil {
					return aerr
				}
			}
		}
	}
	rkPath := JoinPath(db.dirname, "RANGEKEYS")
	if data, err := os.ReadFile(rkPath); err == nil {
		if len(data) >= 4 {
			n := binary.LittleEndian.Uint32(data[0:4])
			pos := 4
			for i := uint32(0); i < n; i++ {
				if pos+1 > len(data) {
					break
				}
				kind := data[pos]
				pos++
				if pos > len(data) {
					break
				}
				sl, sln, derr := DecodeUvarint(data[pos:])
				if derr != nil {
					break
				}
				pos += sln
				st, serr := CheckedSlice(data, pos, sl)
				if serr != nil {
					break
				}
				pos += len(st)
				if pos > len(data) {
					break
				}
				el, eln, derr := DecodeUvarint(data[pos:])
				if derr != nil {
					break
				}
				pos += eln
				en, eerr := CheckedSlice(data, pos, el)
				if eerr != nil {
					break
				}
				pos += len(en)
				if pos > len(data) {
					break
				}
				xl, xln, derr := DecodeUvarint(data[pos:])
				if derr != nil {
					break
				}
				pos += xln
				xs, xerr := CheckedSlice(data, pos, xl)
				if xerr != nil {
					break
				}
				pos += len(xs)
				var vv []byte
				if kind == 1 {
					if pos > len(data) {
						break
					}
					vl, vln, derr := DecodeUvarint(data[pos:])
					if derr != nil {
						break
					}
					pos += vln
					vs, verr := CheckedSlice(data, pos, vl)
					if verr != nil {
						break
					}
					pos += len(vs)
					vv = vs
				}
				if pos+8 > len(data) {
					break
				}
				sq := SequenceNum(binary.LittleEndian.Uint64(data[pos : pos+8]))
				pos += 8
				var kerr error
				switch kind {
				case 1:
					kerr = db.rangeKeys.RangeKeySet(st, en, xs, vv, sq)
				case 2:
					kerr = db.rangeKeys.RangeKeyUnset(st, en, xs, sq)
				case 3:
					kerr = db.rangeKeys.RangeKeyDelete(st, en, sq)
				}
				if kerr != nil {
					return kerr
				}
			}
		}
	}
	return nil
}

func (db *DB) syncWal() error {
	return db.syncWalLocked()
}

func (db *DB) syncWalLocked() error {
	if db.opts.DisableWAL {
		return nil
	}
	lp := WALPath(db.walDir(), db.walNum)
	return db.log.Sync(lp)
}

func (db *DB) allocFileNum() uint64 {
	n := db.nextFile
	db.nextFile++
	return n
}

// ---------------------------------------------------------------------------
// 写路径
// ---------------------------------------------------------------------------

// Apply 以默认写选项（sync=true）原子提交 batch。
func (db *DB) Apply(b *Batch) error {
	return db.ApplyWithOptions(b, DefaultWriteOptions)
}

// ApplyWithOptions 按 wopts 原子提交 batch。
func (db *DB) ApplyWithOptions(b *Batch, wopts WriteOptions) error {
	db.mu.Lock()
	defer db.finishOp()
	return db.applyLocked(b, wopts)
}

func (db *DB) applyLocked(b *Batch, wopts WriteOptions) error {
	if err := db.checkWritable(); err != nil {
		return err
	}
	if b == nil || b.IsEmpty() {
		return nil
	}
	// Validate range-key ops before touching WAL/memtable: a rejected record
	// left in the WAL would make the database fail to reopen later.
	for i := range b.RangeKeys {
		rk := &b.RangeKeys[i]
		if rk.Kind < 1 || rk.Kind > 3 {
			return ErrCorruption
		}
		if CompareUser(rk.Start, rk.End) >= 0 {
			return ErrEmptyRange
		}
	}
	db.dirty = true
	base := db.lastSeq + 1
	newLast := db.lastSeq + SequenceNum(b.Len())
	b.Seq = base
	enc := b.Encode()
	if !db.opts.DisableWAL {
		db.log.AddRecord(enc)
		if wopts.Sync {
			if err := db.syncWalLocked(); err != nil {
				return err
			}
		}
	}
	db.metrics.WalBytes += uint64(len(enc))
	for _, d := range b.LogDatas {
		db.metrics.LogDataBytes += uint64(len(d))
	}
	db.mem.ApplyBatch(b, base)
	rseq := base + SequenceNum(b.PointLen())
	for i := range b.RangeDels {
		rd := &b.RangeDels[i]
		if err := db.rangeDels.Add(rd.Start, rd.End, rseq); err != nil {
			return err
		}
		if err := db.materializeRangeDel(rd.Start, rd.End, rseq, newLast); err != nil {
			return err
		}
		rseq++
		db.metrics.RangeDels++
	}
	for i := range b.RangeKeys {
		rk := &b.RangeKeys[i]
		var err error
		switch rk.Kind {
		case 1:
			err = db.rangeKeys.RangeKeySet(rk.Start, rk.End, rk.Suffix, rk.Value, rseq)
		case 2:
			err = db.rangeKeys.RangeKeyUnset(rk.Start, rk.End, rk.Suffix, rseq)
		case 3:
			err = db.rangeKeys.RangeKeyDelete(rk.Start, rk.End, rseq)
		}
		if err != nil {
			return err
		}
		rseq++
		db.metrics.RangeKeys++
	}
	db.lastSeq = newLast
	db.metrics.KeysWritten += uint64(b.PointLen())
	db.recordCommitLocked(b, base)
	db.pruneRecentWritesLocked()
	return db.maybeRotateAndFlushLocked()
}

// materializeRangeDel 把 snapshot 下可见的 [start,end) 键写成与范围墓碑
// 同 seq 的点 DEL。空区间直接返回。调用方持有 DB 锁（Open 阶段除外）。
func (db *DB) materializeRangeDel(start, end []byte, seq, snapshot SequenceNum) error {
	if CompareUser(start, end) >= 0 {
		return nil
	}
	it, err := db.buildLazyIterLocked(IterOptions{
		Lower:       start,
		Upper:       end,
		Snapshot:    snapshot,
		SnapshotSet: true,
	}, nil, db.resolveValueLocked)
	if err != nil {
		return err
	}
	defer it.Deinit()
	it.SeekToFirst()
	var toDel [][]byte
	for it.Valid() {
		k := it.Key()
		if CompareUser(k, start) >= 0 && CompareUser(k, end) < 0 {
			toDel = append(toDel, cloneBytesPresent(k))
		}
		it.Next()
	}
	if err := it.Err(); err != nil {
		return err
	}
	for _, k := range toDel {
		db.mem.Put(seq, KindDel, k, []byte{})
	}
	return nil
}

// Set 写入一个键值对。
func (db *DB) Set(key, value []byte) error {
	return db.SetWithOptions(key, value, DefaultWriteOptions)
}

// SetWithOptions 按 wopts 写入一个键值对。
func (db *DB) SetWithOptions(key, value []byte, wopts WriteOptions) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.Set(key, value)
	return db.applyLocked(b, wopts)
}

// Delete 写入点删除墓碑。
func (db *DB) Delete(key []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.Delete(key)
	return db.applyLocked(b, DefaultWriteOptions)
}

// SingleDelete 写入 single-delete 墓碑（简化语义等同 DEL）。
func (db *DB) SingleDelete(key []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.SingleDelete(key)
	return db.applyLocked(b, DefaultWriteOptions)
}

// DeleteSized 写入带值大小提示的墓碑。
func (db *DB) DeleteSized(key []byte, valueSize uint64) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.DeleteSized(key, valueSize)
	return db.applyLocked(b, DefaultWriteOptions)
}

// Merge 追加一个 merge 操作数。
func (db *DB) Merge(key, value []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.Merge(key, value)
	return db.applyLocked(b, DefaultWriteOptions)
}

// LogData 追加只进 WAL 的负载（不进入键空间）。
func (db *DB) LogData(data []byte) error {
	return db.LogDataWithOptions(data, DefaultWriteOptions)
}

// LogDataWithOptions 按 wopts 追加只进 WAL 的负载。
func (db *DB) LogDataWithOptions(data []byte, wopts WriteOptions) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.LogData(data)
	return db.applyLocked(b, wopts)
}

// DeleteRange 写入 [start,end) 范围墓碑并立即物化点 DEL。
func (db *DB) DeleteRange(start, end []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.DeleteRange(start, end)
	return db.applyLocked(b, DefaultWriteOptions)
}

// RangeKeySet 在 [start,end) 上设置带 suffix 的 range key。
func (db *DB) RangeKeySet(start, end, suffix, value []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.RangeKeySet(start, end, suffix, value)
	return db.applyLocked(b, DefaultWriteOptions)
}

// RangeKeyUnset 清除 [start,end) 上指定 suffix 的 range key。
func (db *DB) RangeKeyUnset(start, end, suffix []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.RangeKeyUnset(start, end, suffix)
	return db.applyLocked(b, DefaultWriteOptions)
}

// RangeKeyDelete 删除 [start,end) 上全部 range key。
func (db *DB) RangeKeyDelete(start, end []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	b := NewBatch()
	b.RangeKeyDelete(start, end)
	return db.applyLocked(b, DefaultWriteOptions)
}

// RangeKeyLookup 返回覆盖 key 的最新可见 range-key SET；snapshot 为 nil 表示最新。
func (db *DB) RangeKeyLookup(key []byte, snapshot *SequenceNum) *RangeKey {
	db.mu.Lock()
	defer db.finishOp()
	snap := db.lastSeq
	if snapshot != nil {
		snap = *snapshot
	}
	return db.rangeKeys.Lookup(key, snap)
}

// NewBatch 返回空非索引 batch。
func (db *DB) NewBatch() *Batch { return NewBatch() }

// NewBatchWithSize 返回空非索引 batch（大小提示当前忽略）。
func (db *DB) NewBatchWithSize(sizeHint int) *Batch { return NewBatch() }

// NewIndexedBatch 返回可读/可迭代的空 indexed batch。
func (db *DB) NewIndexedBatch() *Batch { return NewIndexedBatch() }

// NewIndexedBatchWithSize 返回可读/可迭代的空 indexed batch。
func (db *DB) NewIndexedBatchWithSize(sizeHint int) *Batch { return NewIndexedBatch() }

func (db *DB) maybeRotateAndFlushLocked() error {
	memOpts := db.opts.MemtableOptions()
	cmpOpts := db.opts.CompactionOptions()
	if db.mem.ApproxSize() < memOpts.SizeBytes {
		return nil
	}
	if len(db.immutables)+1 >= cmpOpts.L0StopWritesThreshold {
		if err := db.rotateMemtableLocked(); err != nil {
			return err
		}
		return db.flushImmutablesLocked()
	}
	if err := db.rotateMemtableLocked(); err != nil {
		return err
	}
	if err := db.flushImmutablesLocked(); err != nil {
		return err
	}
	return db.maybeAutoCompactLocked()
}

func (db *DB) rotateMemtableLocked() error {
	newLog := db.allocFileNum()
	m := NewMemTable(newLog, db.opts.MemtableBackend)
	db.immutables = append(db.immutables, db.mem)
	db.mem = m
	db.log.Reset()
	db.walNum = newLog
	db.dirty = true
	db.walCreated(WalInfo{FileNum: newLog, Bytes: 0})
	if err := db.syncWalLocked(); err != nil {
		return err
	}
	return db.persistManifestLocked()
}

// ---------------------------------------------------------------------------
// 读路径
// ---------------------------------------------------------------------------

// Get 返回 key 最新值的 owned 副本；不存在/已删除返回 ErrNotFound。
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.Lock()
	defer db.finishOp()
	return db.getAtLocked(key, db.lastSeq)
}

// GetAt 返回 key 在 snapshot 下的值的 owned 副本；不存在/已删除返回 ErrNotFound。
func (db *DB) GetAt(key []byte, snapshot SequenceNum) ([]byte, error) {
	db.mu.Lock()
	defer db.finishOp()
	return db.getAtLocked(key, snapshot)
}

func (db *DB) foldLevelChainLocked(key []byte, acc *[][]byte, chain *Chain) (bool, []byte, error) {
	if chain == nil {
		return false, nil, nil
	}
	for _, m := range chain.Merges {
		v, err := db.resolveValueLocked(key, m)
		if err != nil {
			return false, nil, err
		}
		*acc = append(*acc, v)
	}
	if chain.Deleted {
		return true, nil, nil
	}
	if chain.HasBase {
		base, err := db.resolveValueLocked(key, chain.Base)
		if err != nil {
			return false, nil, err
		}
		out, err := db.opts.Merger().Assemble(base, *acc)
		if err != nil {
			return false, nil, err
		}
		return true, out, nil
	}
	return false, nil, nil
}

func (db *DB) getAtLocked(key []byte, snapshot SequenceNum) ([]byte, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	db.metrics.KeysRead++
	var acc [][]byte
	finishFound := func(v []byte) ([]byte, error) {
		if v == nil {
			return nil, ErrNotFound
		}
		return v, nil
	}
	chain, err := db.mem.GetChain(key, snapshot)
	if err != nil {
		return nil, err
	}
	found, val, err := db.foldLevelChainLocked(key, &acc, chain)
	if err != nil {
		return nil, err
	}
	if found {
		db.metrics.MemtableHits++
		return finishFound(val)
	}
	for i := len(db.immutables) - 1; i >= 0; i-- {
		chain, err := db.immutables[i].GetChain(key, snapshot)
		if err != nil {
			return nil, err
		}
		found, val, err = db.foldLevelChainLocked(key, &acc, chain)
		if err != nil {
			return nil, err
		}
		if found {
			db.metrics.MemtableHits++
			return finishFound(val)
		}
	}
	db.metrics.MemtableMisses++
	l0 := db.version.Levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		chain, err := db.sstGetChainLocked(&l0[i], key, snapshot)
		if err != nil {
			return nil, err
		}
		found, val, err := db.foldLevelChainLocked(key, &acc, chain)
		if err != nil {
			return nil, err
		}
		if found {
			return finishFound(val)
		}
	}
	for lvl := 1; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			fm := &files[i]
			sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
			if serr != nil {
				continue
			}
			lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
			if lerr != nil {
				continue
			}
			if CompareUser(key, sm.UserKey) < 0 {
				continue
			}
			if CompareUser(key, lg.UserKey) > 0 {
				continue
			}
			chain, err := db.sstGetChainLocked(fm, key, snapshot)
			if err != nil {
				return nil, err
			}
			found, val, err := db.foldLevelChainLocked(key, &acc, chain)
			if err != nil {
				return nil, err
			}
			if found {
				return finishFound(val)
			}
		}
	}
	out, err := db.opts.Merger().Assemble(nil, acc)
	if err != nil {
		return nil, err
	}
	return finishFound(out)
}

func sstCacheKey(fileNum uint64) []byte {
	return []byte("sst-" + strconv.FormatUint(fileNum, 10))
}

func blobCacheKey(fileNum uint64) []byte {
	return []byte("blob-" + strconv.FormatUint(fileNum, 10))
}

// GetCachedReader 返回缓存的表 reader（owned 仍属缓存）。
func (db *DB) GetCachedReader(fileNum uint64) (*TableReader, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	return db.getCachedReaderLocked(fileNum)
}

func (db *DB) getCachedReaderLocked(fileNum uint64) (*TableReader, error) {
	if r, ok := db.fileCache.Lookup(fileNum); ok {
		db.metrics.FileCacheHits++
		return r, nil
	}
	db.metrics.FileCacheMisses++
	p := SSTPath(db.dirname, fileNum)
	ck := sstCacheKey(fileNum)
	var data []byte
	fromCache := false
	if db.opts.BlockCacheCapacity > 0 {
		if cached, ok := db.blockCache.Lookup(ck); ok {
			db.metrics.BlockCacheHits++
			data = cloneBytesPresent(cached)
			fromCache = true
		} else {
			db.metrics.BlockCacheMisses++
		}
	}
	if !fromCache {
		var err error
		data, err = os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		if db.opts.BlockCacheCapacity > 0 {
			db.blockCache.Insert(ck, data)
		}
	}
	r, err := OpenTableReader(data)
	if err != nil {
		return nil, err
	}
	db.fileCache.Insert(fileNum, r)
	return r, nil
}

func (db *DB) evictCachesLocked(fileNum uint64) {
	db.fileCache.Evict(fileNum)
	if db.opts.BlockCacheCapacity == 0 || db.blockCache == nil {
		return
	}
	db.blockCache.Remove(sstCacheKey(fileNum))
}

func (db *DB) resolveValueLocked(key, value []byte) ([]byte, error) {
	h, ok := DecodeBlobHandle(value)
	if !ok {
		return cloneBytesPresent(value), nil
	}
	useCache := db.opts.BlockCacheCapacity > 0
	var ck []byte
	if useCache {
		ck = blobCacheKey(h.FileNum)
		if db.blockCache != nil {
			if cached, hit := db.blockCache.Lookup(ck); hit {
				db.metrics.BlockCacheHits++
				return db.resolveFromBlobImageLocked(key, cached, &h)
			}
			db.metrics.BlockCacheMisses++
		}
	}
	p := BlobPath(db.dirname, h.FileNum)
	data, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrCorruption
		}
		return nil, err
	}
	if useCache && db.blockCache != nil {
		db.blockCache.Insert(ck, data)
	}
	return db.resolveFromBlobImageLocked(key, data, &h)
}

func (db *DB) resolveFromBlobImageLocked(key, image []byte, h *BlobHandle) ([]byte, error) {
	rec, err := ReadBlobRecordFromData(image, h.Offset)
	if err != nil {
		return nil, err
	}
	if uint64(len(rec.Value)) != h.Len {
		return nil, ErrCorruption
	}
	if !bytes.Equal(rec.Key, key) {
		return nil, ErrCorruption
	}
	return rec.Value, nil
}

// resolveValueExternal 是给懒迭代器（在 DB 锁外运行）使用的解析回调。
func (db *DB) resolveValueExternal(key, raw []byte) ([]byte, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	return db.resolveValueLocked(key, raw)
}

func (db *DB) sstGetChainLocked(fm *FileMeta, key []byte, snapshot SequenceNum) (*Chain, error) {
	r, err := db.getCachedReaderLocked(fm.FileNum)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	db.metrics.SSTReads++
	return r.GetChain(key, snapshot)
}

// ---------------------------------------------------------------------------
// 迭代器与快照
// ---------------------------------------------------------------------------

func fileRelevantForIter(fm *FileMeta, lower, upper, prefix []byte) bool {
	sm, err := DecodeInternalKeyBorrowed(fm.SmallestEnc)
	if err != nil {
		return true
	}
	lg, err := DecodeInternalKeyBorrowed(fm.LargestEnc)
	if err != nil {
		return true
	}
	if lower != nil && CompareUser(lg.UserKey, lower) < 0 {
		return false
	}
	if upper != nil && CompareUser(sm.UserKey, upper) >= 0 {
		return false
	}
	if prefix != nil {
		pf := &PrefixFilter{Prefix: prefix}
		flt := pf.Filter()
		props := TableProperties{SmallestUser: sm.UserKey, LargestUser: lg.UserKey}
		if !flt.Intersects(&props) {
			return false
		}
	}
	return true
}

// NewIter 返回覆盖整个键空间的 detached 懒合并迭代器。
func (db *DB) NewIter(opts IterOptions) (*DBIterator, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	return db.buildLazyIterLocked(opts, nil, db.resolveValueExternal)
}

// NewIterWithPropertyFilter 返回带表级属性预过滤的懒迭代器。
func (db *DB) NewIterWithPropertyFilter(opts IterOptions, filter *Filter) (*DBIterator, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	return db.buildLazyIterLocked(opts, filter, db.resolveValueExternal)
}

func (db *DB) buildLazyIterLocked(opts IterOptions, propFilter *Filter, resolver ResolveFunc) (*DBIterator, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	o := opts
	o.Merger = db.opts.Merger()
	if !o.SnapshotSet && (o.Snapshot == 0 || o.Snapshot == MaxSequenceNum) {
		o.Snapshot = db.lastSeq
	}
	lazy := NewLazyIterator(LazyIterOptions{
		Snapshot:    o.Snapshot,
		Merger:      o.Merger,
		Lower:       o.Lower,
		Upper:       o.Upper,
		Prefix:      o.Prefix,
		TableFilter: o.TableFilter,
	}, resolver)
	cleanup := true
	defer func() {
		if cleanup {
			lazy.Close()
		}
	}()

	closing := func(err error) (*DBIterator, error) {
		return nil, err
	}
	if err := db.addMemtableSnapshotLocked(lazy, db.mem); err != nil {
		return closing(err)
	}
	for _, m := range db.immutables {
		if err := db.addMemtableSnapshotLocked(lazy, m); err != nil {
			return closing(err)
		}
	}
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			fm := &files[i]
			if !fileRelevantForIter(fm, o.Lower, o.Upper, o.Prefix) {
				continue
			}
			r, err := db.openFileTableForIterLocked(fm.FileNum)
			if err != nil {
				return closing(err)
			}
			if propFilter != nil {
				keep, perr := db.tablePassesFilterLocked(r, propFilter)
				if perr != nil {
					r.Deinit()
					return closing(perr)
				}
				if !keep {
					r.Deinit()
					continue
				}
			}
			lazy.AddTableReader(r)
		}
	}
	cleanup = false
	return NewLazyDBIterator(lazy), nil
}

func (db *DB) addMemtableSnapshotLocked(lazy *LazyIterator, m *MemTable) error {
	if m == nil || m.Count() == 0 {
		return nil
	}
	it := m.Iterator()
	var list []OwnedEntry
	for it.Valid() {
		list = append(list, OwnedEntry{
			EncKey: cloneBytesPresent(it.Key()),
			Value:  cloneBytesPresent(it.Value()),
		})
		it.Next()
	}
	if len(list) == 0 {
		return nil
	}
	lazy.AddOwnedEntries(list)
	return nil
}

func (db *DB) openFileTableForIterLocked(fileNum uint64) (*TableReader, error) {
	sp := SSTPath(db.dirname, fileNum)
	return OpenTableReaderFile(sp)
}

func (db *DB) tablePassesFilterLocked(r *TableReader, flt *Filter) (bool, error) {
	it := r.BlockIterator()
	defer it.Deinit()
	if err := it.SeekToFirst(); err != nil {
		return false, err
	}
	var first, last []byte
	count := 0
	var dataBytes uint64
	for it.Valid() {
		enc := it.Key()
		val := it.Value()
		d, err := DecodeInternalKeyBorrowed(enc)
		if err != nil {
			return false, ErrCorruption
		}
		count++
		dataBytes += uint64(len(enc) + len(val))
		if first == nil {
			first = cloneBytesPresent(d.UserKey)
		}
		last = cloneBytesPresent(d.UserKey)
		if err := it.Next(); err != nil {
			return false, err
		}
	}
	props := TableProperties{
		NumEntries:   count,
		DataBytes:    dataBytes,
		SmallestUser: first,
		LargestUser:  last,
	}
	if flt == nil || flt.Match == nil {
		return true, nil
	}
	return flt.Intersects(&props), nil
}

// Merger 返回当前配置的合并运算符。
func (db *DB) Merger() *Merger {
	return db.opts.Merger()
}

// NewSnapshot 固定当前序列号用于一致读取。
func (db *DB) NewSnapshot() (*Snapshot, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	db.snapshots = append(db.snapshots, db.lastSeq)
	return &Snapshot{Seq: db.lastSeq}, nil
}

// ReleaseSnapshot 释放快照（幂等）。
func (db *DB) ReleaseSnapshot(snap *Snapshot) {
	if snap == nil {
		return
	}
	db.mu.Lock()
	defer db.finishOp()
	if snap.Closed {
		return
	}
	snap.Closed = true
	for i, s := range db.snapshots {
		if s == snap.Seq {
			db.snapshots = append(db.snapshots[:i], db.snapshots[i+1:]...)
			break
		}
	}
}

// ---------------------------------------------------------------------------
// 事务钩子（对应 Zig DB pub 方法）
// ---------------------------------------------------------------------------

// NextTxnID 分配新的唯一事务 id。
func (db *DB) NextTxnID() uint64 {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return 0
	}
	id := db.nextTxnID
	db.nextTxnID++
	return id
}

// RegisterTxn 登记活跃事务用于 first-committer-wins 跟踪。
func (db *DB) RegisterTxn(id uint64, beginSeq SequenceNum) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return err
	}
	db.activeTxns = append(db.activeTxns, ActiveTxn{ID: id, BeginSeq: beginSeq})
	return nil
}

// UnregisterTxn 移除事务，释放其行锁与 pending unique 登记并裁剪冲突索引。
func (db *DB) UnregisterTxn(id uint64) {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return
	}
	for i, t := range db.activeTxns {
		if t.ID == id {
			db.activeTxns = append(db.activeTxns[:i], db.activeTxns[i+1:]...)
			break
		}
	}
	for k, holder := range db.rowLocks {
		if holder == id {
			delete(db.rowLocks, k)
		}
	}
	db.removePendsOfLocked(id)
	db.pruneRecentWritesLocked()
}

func (db *DB) txnLiveLocked(id uint64) bool {
	for _, t := range db.activeTxns {
		if t.ID == id {
			return true
		}
	}
	return false
}

// TryLock 为 id 获取行锁（fail-fast NOWAIT：被其他活跃事务持有时报错）。
func (db *DB) TryLock(key []byte, id uint64) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return err
	}
	if holder, ok := db.rowLocks[string(key)]; ok {
		if holder != id && db.txnLiveLocked(holder) {
			return ErrLockConflict
		}
	}
	db.rowLocks[string(key)] = id
	return nil
}

// LockedByOther 返回 key 是否被除 id 之外的活跃事务锁定。
func (db *DB) LockedByOther(key []byte, id uint64) bool {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed || len(db.rowLocks) == 0 {
		return false
	}
	holder, ok := db.rowLocks[string(key)]
	if !ok || holder == id {
		return false
	}
	return db.txnLiveLocked(holder)
}

// CheckUniquePending 在相同唯一前缀被其他活跃事务占用时返回 ErrLockConflict。
func (db *DB) CheckUniquePending(prefix []byte, me uint64) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return err
	}
	return db.checkUniquePendingLocked(prefix, me)
}

func (db *DB) checkUniquePendingLocked(prefix []byte, me uint64) error {
	if len(db.pendingUnique) == 0 {
		return nil
	}
	pend, ok := db.pendingUnique[string(prefix)]
	if !ok {
		return nil
	}
	if pend.Owner == me {
		return nil
	}
	if db.txnLiveLocked(pend.Owner) {
		return ErrLockConflict
	}
	return nil
}

// ClaimUnique 为 owner 占用唯一前缀；重复占用保留最早 cursor。
func (db *DB) ClaimUnique(prefix []byte, owner uint64, cursor int) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return err
	}
	if err := db.checkUniquePendingLocked(prefix, owner); err != nil {
		return err
	}
	key := string(prefix)
	if _, ok := db.pendingUnique[key]; ok {
		return nil
	}
	db.pendingUnique[key] = PendingUnique{Owner: owner, Cursor: cursor}
	return nil
}

// TruncateUniquePending 丢弃 owner 在 cursor 及之后登记的前缀（savepoint 回滚）。
func (db *DB) TruncateUniquePending(owner uint64, cursor int) {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return
	}
	for k, pend := range db.pendingUnique {
		if pend.Owner == owner && pend.Cursor >= cursor {
			delete(db.pendingUnique, k)
		}
	}
}

func (db *DB) removePendsOfLocked(id uint64) {
	for k, pend := range db.pendingUnique {
		if pend.Owner == id {
			delete(db.pendingUnique, k)
		}
	}
}

// HasConflict 返回 key 是否在 beginSeq 之后被点提交过。
func (db *DB) HasConflict(beginSeq SequenceNum, key []byte) bool {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return false
	}
	s, ok := db.recentWrites[string(key)]
	return ok && s > beginSeq
}

// RangeConflicted 返回 beginSeq 之后是否提交过任何范围操作。
func (db *DB) RangeConflicted(beginSeq SequenceNum) bool {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return false
	}
	return db.lastRangeSeq > beginSeq
}

// TxnSchemaCheck pins one committed catalog key observation for commit.
// Value == nil expects the key absent; non-nil (including empty) expects
// an exact byte match.
type TxnSchemaCheck struct {
	Key   []byte
	Value []byte
}

// TxnCommitRequest describes one atomic transaction commit: conflict
// validation (point write keys, read dependencies, range fence, table-row
// prefixes, catalog schema bytes) and the batch apply happen under one DB
// lock so concurrent commits cannot both pass stale checks.
type TxnCommitRequest struct {
	BeginSeq      SequenceNum
	Batch         *Batch
	WriteKeys     [][]byte
	ReadKeys      [][]byte
	FencePrefixes [][]byte
	Schemas       []TxnSchemaCheck
	CheckRange    bool
}

// CommitTxn validates and applies a transaction atomically. Conflicts return
// ErrTxnConflict (and increment the write-conflict metric) without applying.
func (db *DB) CommitTxn(req TxnCommitRequest) error {
	db.mu.Lock()
	defer db.finishOp()
	conflict := func() error {
		db.metrics.WriteConflicts++
		return ErrTxnConflict
	}
	for _, k := range req.WriteKeys {
		if s, ok := db.recentWrites[string(k)]; ok && s > req.BeginSeq {
			return conflict()
		}
	}
	if req.CheckRange && len(req.WriteKeys) > 0 && db.lastRangeSeq > req.BeginSeq {
		return conflict()
	}
	for _, k := range req.ReadKeys {
		if s, ok := db.recentWrites[string(k)]; ok && s > req.BeginSeq {
			return conflict()
		}
	}
	for _, pfx := range req.FencePrefixes {
		for k, s := range db.recentWrites {
			if s > req.BeginSeq && bytes.HasPrefix([]byte(k), pfx) {
				return conflict()
			}
		}
	}
	for _, sc := range req.Schemas {
		cur, err := db.getAtLocked(sc.Key, db.lastSeq)
		has := err == nil
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		same := false
		if sc.Value != nil {
			same = has && bytes.Equal(sc.Value, cur)
		} else {
			same = !has
		}
		if !same {
			return conflict()
		}
	}
	return db.applyLocked(req.Batch, DefaultWriteOptions)
}

// NoteWriteConflict 记录一次写冲突计数。
func (db *DB) NoteWriteConflict() {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return
	}
	db.metrics.WriteConflicts++
}

func (db *DB) pruneRecentWritesLocked() {
	if len(db.recentWrites) == 0 {
		return
	}
	floor := db.lastSeq + 1
	for _, t := range db.activeTxns {
		if t.BeginSeq < floor {
			floor = t.BeginSeq
		}
	}
	for k, s := range db.recentWrites {
		if s <= floor {
			delete(db.recentWrites, k)
		}
	}
}

func (db *DB) recordCommitLocked(b *Batch, base SequenceNum) {
	if len(db.activeTxns) == 0 {
		return
	}
	for i := range b.Ops {
		seq := base + SequenceNum(i)
		db.recentWrites[string(b.Ops[i].Key)] = seq
	}
	if len(b.RangeDels)+len(b.RangeKeys) > 0 {
		db.lastRangeSeq = base + SequenceNum(b.Len()) - 1
	}
}

// ---------------------------------------------------------------------------
// Flush
// ---------------------------------------------------------------------------

// Flush 冻结活跃 memtable 并把所有 immutable 落成 L0 表。
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if !db.mem.IsEmpty() {
		if err := db.rotateMemtableLocked(); err != nil {
			return err
		}
	}
	return db.flushImmutablesLocked()
}

// removeFlushedWALsLocked removes the memtable's fresh WAL file and, when
// that memtable was adopted from Open's WAL replay, every old WAL image that
// fed it. Otherwise stale records survive later flushes and can resurrect
// old merge operands above newer SST bases.
func (db *DB) removeFlushedWALsLocked(logNum uint64) {
	_ = os.Remove(WALPath(db.walDir(), logNum))
	if db.replayMemLog != 0 && logNum == db.replayMemLog {
		for _, n := range db.replayedWALs {
			if n != logNum {
				_ = os.Remove(WALPath(db.walDir(), n))
			}
		}
		db.replayedWALs = nil
		db.replayMemLog = 0
	}
}

func (db *DB) flushImmutablesLocked() error {
	for len(db.immutables) > 0 {
		m := db.immutables[0]
		db.immutables = db.immutables[1:]
		if m.IsEmpty() {
			db.removeFlushedWALsLocked(m.LogNum)
			continue
		}
		fileNum := db.allocFileNum()
		builder := NewTableBuilderWithLevel(db.opts.BlockSize, db.opts.Compression, int(db.opts.ZstdLevel))
		it := m.Iterator()
		var smallest, largest []byte
		sseq := MaxSequenceNum
		var lseq SequenceNum
		blobAllocated := false
		var blobFile uint64
		for it.Valid() {
			v := it.Value()
			storeVal := v
			d, derr := DecodeInternalKeyBorrowed(it.Key())
			if derr != nil {
				return ErrCorruption
			}
			if db.opts.BlobThresholdBytes > 0 && len(v) >= db.opts.BlobThresholdBytes && d.Kind == KindSet {
				if !blobAllocated {
					blobFile = db.allocFileNum()
					blobAllocated = true
				}
				off, err := AppendBlobRecord(db.dirname, blobFile, d.UserKey, uint64(d.Seq), v, db.opts.BlobCompression, int(db.opts.ZstdLevel))
				if err != nil {
					return err
				}
				h := BlobHandle{FileNum: blobFile, Offset: off, Len: uint64(len(v))}
				storeVal = h.EncodeBytes()
			}
			if err := builder.Add(it.Key(), storeVal); err != nil {
				return err
			}
			if smallest == nil {
				smallest = cloneBytesPresent(it.Key())
			}
			largest = cloneBytesPresent(it.Key())
			if d.Seq < sseq {
				sseq = d.Seq
			}
			if d.Seq > lseq {
				lseq = d.Seq
			}
			it.Next()
		}
		if !db.opts.Compression.IsSupported() {
			return ErrUnsupportedCompression
		}
		fileBytes, ferr := builder.Finish()
		if ferr != nil {
			return ferr
		}
		db.flushBegin(FlushInfo{FileNum: fileNum, NumEntries: m.Count(), SizeBytes: len(fileBytes)})
		sp := SSTPath(db.dirname, fileNum)
		if err := os.WriteFile(sp, fileBytes, 0o666); err != nil {
			return err
		}
		if err := fsyncPath(sp); err != nil {
			return err
		}
		if err := db.paranoidVerifyTableLocked(fileNum); err != nil {
			return err
		}
		fm := NewFileMeta(fileNum, uint64(len(fileBytes)), smallest, largest, sseq, lseq)
		if err := db.version.AddFile(0, fm); err != nil {
			return err
		}
		db.metrics.Flushes++
		db.flushEnd(FlushInfo{FileNum: fileNum, NumEntries: m.Count(), SizeBytes: len(fileBytes)})
		db.removeFlushedWALsLocked(m.LogNum)
		if err := db.persistManifestLocked(); err != nil {
			return err
		}
	}
	return db.maybeAutoCompactLocked()
}

// ---------------------------------------------------------------------------
// 压缩
// ---------------------------------------------------------------------------

func (db *DB) maybeAutoCompactLocked() error {
	if db.opts.ReadOnly {
		return nil
	}
	switch db.opts.CompactionStyle {
	case CompactionStyleFIFO:
		return db.maybeFifoCompactLocked()
	case CompactionStyleUniversal:
		return db.maybeUniversalCompactLocked()
	default:
		if len(db.version.Levels[0]) >= db.opts.L0CompactionThreshold {
			parts := db.opts.SubcompactionConcurrency
			if parts < 1 {
				parts = 1
			}
			if err := db.compactLevelInnerLocked(0, nil, nil, parts); err != nil {
				return err
			}
		}
		for lvl := 1; lvl < NumLevels-1; lvl++ {
			sz := db.version.LevelSize(lvl)
			exp := lvl
			if exp > 6 {
				exp = 6
			}
			trigger := uint64(db.opts.TargetFileSize) << uint(exp)
			if sz > trigger && len(db.version.Levels[lvl]) > 0 {
				if err := db.compactLevelInnerLocked(lvl, nil, nil, 1); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

func (db *DB) maybeFifoCompactLocked() error {
	totalFiles := 0
	var totalBytes uint64
	removedAny := false
	for lvl := 0; lvl < NumLevels; lvl++ {
		totalFiles += len(db.version.Levels[lvl])
		totalBytes += db.version.LevelSize(lvl)
	}
	for totalFiles > db.opts.FifoMaxFiles || totalBytes > db.opts.FifoMaxBytes {
		oldestLv := -1
		oldestIdx := 0
		oldestNum := ^uint64(0)
		for lvl := 0; lvl < NumLevels; lvl++ {
			for i, fm := range db.version.Levels[lvl] {
				if fm.FileNum < oldestNum {
					oldestNum = fm.FileNum
					oldestLv = lvl
					oldestIdx = i
				}
			}
		}
		if oldestLv < 0 {
			break
		}
		sz := db.version.Levels[oldestLv][oldestIdx].Size
		db.version.RemoveFile(oldestLv, oldestNum)
		db.evictCachesLocked(oldestNum)
		_ = os.Remove(SSTPath(db.dirname, oldestNum))
		totalFiles--
		if sz >= totalBytes {
			totalBytes = 0
		} else {
			totalBytes -= sz
		}
		db.metrics.Compactions++
		removedAny = true
		if totalFiles == 0 {
			break
		}
	}
	if removedAny {
		db.dirty = true
		return db.persistManifestLocked()
	}
	return nil
}

func (db *DB) maybeUniversalCompactLocked() error {
	total := 0
	for lvl := 0; lvl < NumLevels; lvl++ {
		total += len(db.version.Levels[lvl])
	}
	if total < 2 {
		return nil
	}
	if len(db.version.Levels[0]) < db.opts.L0CompactionThreshold && total < 4 {
		return nil
	}
	return db.compactUniversalLocked()
}

// CompactUniversal 把所有层逐层合并到 L6。
func (db *DB) CompactUniversal() error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	return db.compactUniversalLocked()
}

func (db *DB) compactUniversalLocked() error {
	nInputs := 0
	for lvl := 0; lvl < NumLevels; lvl++ {
		nInputs += len(db.version.Levels[lvl])
	}
	if nInputs < 2 {
		return nil
	}
	for lvl := 0; lvl < NumLevels-1; lvl++ {
		if len(db.version.Levels[lvl]) == 0 {
			continue
		}
		if err := db.compactLevelInnerLocked(lvl, nil, nil, 1); err != nil {
			return err
		}
	}
	return nil
}

// Compact 手动压缩；start/end 为 nil 表示该侧无界。
func (db *DB) Compact(start, end []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	parts := db.opts.SubcompactionConcurrency
	if parts < 1 {
		parts = 1
	}
	for lvl := 0; lvl < NumLevels-1; lvl++ {
		if len(db.version.Levels[lvl]) == 0 {
			continue
		}
		if err := db.compactLevelInnerLocked(lvl, start, end, parts); err != nil {
			return err
		}
	}
	return nil
}

func fileInRange(fm *FileMeta, start, end []byte) bool {
	if start == nil && end == nil {
		return true
	}
	sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
	if serr != nil {
		return true
	}
	lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
	if lerr != nil {
		return true
	}
	if start != nil && CompareUser(lg.UserKey, start) < 0 {
		return false
	}
	if end != nil && CompareUser(sm.UserKey, end) >= 0 {
		return false
	}
	return true
}

func (db *DB) publishBuiltFilesLocked(target int, built []BuiltFile) (int, error) {
	nOut := 0
	for i := range built {
		f := &built[i]
		fn := db.allocFileNum()
		sp := SSTPath(db.dirname, fn)
		if err := os.WriteFile(sp, f.Bytes, 0o666); err != nil {
			return nOut, err
		}
		if err := fsyncPath(sp); err != nil {
			return nOut, err
		}
		if err := db.paranoidVerifyTableLocked(fn); err != nil {
			return nOut, err
		}
		fm := NewFileMeta(fn, uint64(len(f.Bytes)), f.Smallest, f.Largest, f.Sseq, f.Lseq)
		if err := db.version.AddFile(target, fm); err != nil {
			return nOut, err
		}
		nOut++
	}
	return nOut, nil
}

func (db *DB) emitCompactionOutputsLocked(target int, owned []Entry, kept []int) (int, error) {
	if len(kept) == 0 {
		return 0, nil
	}
	built, err := BuildChunkFiles(db.buildOpts(), owned, kept)
	if err != nil {
		return 0, err
	}
	return db.publishBuiltFilesLocked(target, built)
}

func (db *DB) emitPartitionedLocked(target int, owned []Entry, kept []int, parts int) (int, error) {
	if len(kept) == 0 {
		return 0, nil
	}
	if parts <= 1 {
		return db.emitCompactionOutputsLocked(target, owned, kept)
	}
	return db.emitParallelLocked(target, owned, kept, parts)
}

func (db *DB) emitParallelLocked(target int, owned []Entry, kept []int, parts int) (int, error) {
	bounds := ChunkBounds(owned, kept, parts)
	var chunks [][]int
	for b := 0; b+1 < len(bounds); b++ {
		if bounds[b] < bounds[b+1] {
			chunks = append(chunks, kept[bounds[b]:bounds[b+1]])
		}
	}
	if len(chunks) == 0 {
		return 0, nil
	}
	opts := db.buildOpts()
	results := make([][]BuiltFile, len(chunks))
	errs := make([]error, len(chunks))
	var wg sync.WaitGroup
	for i := range chunks {
		wg.Add(1)
		go func(idx int, chunk []int) {
			defer wg.Done()
			out, err := BuildChunkFiles(opts, owned, chunk)
			results[idx] = out
			errs[idx] = err
		}(i, chunks[i])
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return 0, err
		}
	}
	nOut := 0
	for _, out := range results {
		n, err := db.publishBuiltFilesLocked(target, out)
		nOut += n
		if err != nil {
			return nOut, err
		}
	}
	return nOut, nil
}

func (db *DB) buildOpts() BuildOptions {
	return BuildOptions{
		BlockSize:      db.opts.BlockSize,
		Compression:    db.opts.Compression,
		ZstdLevel:      db.opts.ZstdLevel,
		TargetFileSize: db.opts.TargetFileSize,
	}
}

func (db *DB) emitCompactionGroupLocked(entries []Entry, hasSnaps bool, oldest SequenceNum, keptIdx *[]int, emit func(enc, val []byte) error) error {
	if len(entries) == 0 {
		return nil
	}
	*keptIdx = (*keptIdx)[:0]
	var err error
	if hasSnaps {
		err = GcGroupWithSnap(entries, keptIdx, 0, len(entries), oldest)
	} else {
		err = GcGroupNoSnaps(entries, keptIdx, 0, len(entries))
	}
	if err != nil {
		return err
	}
	for _, idx := range *keptIdx {
		e := &entries[idx]
		if err := emit(e.Enc, e.Val); err != nil {
			return err
		}
	}
	return nil
}

// scanCompactionSurvivorsLocked 共享流式压缩扫描：选择输入、逐块归并、
// 按 user-key 组做快照 GC，并把幸存者交给 emit。
func (db *DB) scanCompactionSurvivorsLocked(
	level, target int,
	start, end []byte,
	inputNums *[]uint64,
	inputLevels *[]int,
	emit func(enc, val []byte) error,
) (bool, error) {
	var rangeSmall, rangeLarge []byte
	hasSource := false
	levelFiles := db.version.Levels[level]
	for i := range levelFiles {
		fm := &levelFiles[i]
		if !fileInRange(fm, start, end) {
			continue
		}
		hasSource = true
		sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
		if serr != nil {
			return false, ErrCorruption
		}
		lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
		if lerr != nil {
			return false, ErrCorruption
		}
		if rangeSmall == nil {
			rangeSmall = fm.SmallestEnc
			rangeLarge = fm.LargestEnc
		} else {
			s0, e0 := DecodeInternalKeyBorrowed(rangeSmall)
			l0, e1 := DecodeInternalKeyBorrowed(rangeLarge)
			if e0 != nil || e1 != nil {
				return false, ErrCorruption
			}
			if CompareUser(sm.UserKey, s0.UserKey) < 0 {
				rangeSmall = fm.SmallestEnc
			}
			if CompareUser(lg.UserKey, l0.UserKey) > 0 {
				rangeLarge = fm.LargestEnc
			}
		}
	}
	if !hasSource {
		return false, nil
	}

	mergerIter := newMergeIter()
	defer mergerIter.Close()
	for i := range levelFiles {
		fm := &levelFiles[i]
		if fileInRange(fm, start, end) {
			r, err := db.openFileTableForIterLocked(fm.FileNum)
			if err != nil {
				return false, err
			}
			mergerIter.AddTableReader(r)
			*inputNums = append(*inputNums, fm.FileNum)
			*inputLevels = append(*inputLevels, level)
		}
	}
	targetFiles := db.version.Levels[target]
	for i := range targetFiles {
		fm := &targetFiles[i]
		if fm.Overlaps(rangeSmall, rangeLarge) {
			r, err := db.openFileTableForIterLocked(fm.FileNum)
			if err != nil {
				return false, err
			}
			mergerIter.AddTableReader(r)
			*inputNums = append(*inputNums, fm.FileNum)
			*inputLevels = append(*inputLevels, target)
		}
	}

	hasSnaps := len(db.snapshots) > 0
	var oldest SequenceNum
	if hasSnaps {
		oldest = db.oldestSnapshotLocked()
	}
	var groupEntries []Entry
	var keptIdx []int
	var curUser []byte
	sawEntry := false

	if err := mergerIter.SeekToFirst(); err != nil {
		return false, err
	}
	for mergerIter.Valid() {
		sawEntry = true
		enc := mergerIter.Key()
		raw := mergerIter.Value()
		d, derr := DecodeInternalKeyBorrowed(enc)
		if derr != nil {
			return false, ErrCorruption
		}
		if len(groupEntries) > 0 && !bytes.Equal(d.UserKey, curUser) {
			if err := db.emitCompactionGroupLocked(groupEntries, hasSnaps, oldest, &keptIdx, emit); err != nil {
				return false, err
			}
			groupEntries = groupEntries[:0]
			curUser = nil
		}
		if len(groupEntries) == 0 {
			curUser = cloneBytesPresent(d.UserKey)
		}
		groupEntries = append(groupEntries, Entry{
			Enc: cloneBytesPresent(enc),
			Val: cloneBytesPresent(raw),
		})
		if err := mergerIter.Advance(); err != nil {
			return false, err
		}
	}
	if len(groupEntries) > 0 {
		if err := db.emitCompactionGroupLocked(groupEntries, hasSnaps, oldest, &keptIdx, emit); err != nil {
			return false, err
		}
	}
	return sawEntry, nil
}

func (db *DB) compactLevelStreamingLocked(level, target int, start, end []byte, beginInfo *CompactionInfo) (bool, error) {
	var inputNums []uint64
	var inputLevels []int
	var pending []FileMeta
	committed := false
	transferred := 0
	defer func() {
		if !committed {
			for i := transferred; i < len(pending); i++ {
				_ = os.Remove(SSTPath(db.dirname, pending[i].FileNum))
			}
		}
	}()

	stageEmit := func(file BuiltFile) error {
		fn := db.allocFileNum()
		sp := SSTPath(db.dirname, fn)
		wrote := false
		var stageErr error
		defer func() {
			if stageErr != nil && wrote {
				_ = os.Remove(sp)
			}
		}()
		if stageErr = os.WriteFile(sp, file.Bytes, 0o666); stageErr != nil {
			return stageErr
		}
		wrote = true
		if stageErr = fsyncPath(sp); stageErr != nil {
			return stageErr
		}
		if stageErr = db.paranoidVerifyTableLocked(fn); stageErr != nil {
			return stageErr
		}
		fm := NewFileMeta(fn, uint64(len(file.Bytes)), file.Smallest, file.Largest, file.Sseq, file.Lseq)
		pending = append(pending, fm)
		wrote = false
		return nil
	}
	roller := NewFileRoller(db.buildOpts(), stageEmit)
	defer roller.Deinit()

	saw, err := db.scanCompactionSurvivorsLocked(level, target, start, end, &inputNums, &inputLevels, func(enc, val []byte) error {
		return roller.Add(enc, val)
	})
	if err != nil {
		return false, err
	}
	if !saw {
		return false, nil
	}
	if err := roller.Finish(); err != nil {
		return false, err
	}

	db.dirty = true
	for i := range pending {
		if err := db.version.AddFile(target, pending[i]); err != nil {
			return false, err
		}
		transferred++
	}
	committed = true
	for i, fn := range inputNums {
		lv := inputLevels[i]
		db.version.RemoveFile(lv, fn)
		db.evictCachesLocked(fn)
		_ = os.Remove(SSTPath(db.dirname, fn))
	}
	if err := db.persistManifestLocked(); err != nil {
		return false, err
	}
	db.metrics.Compactions++
	endInfo := CompactionInfo{
		LevelFrom:   level,
		LevelTo:     target,
		NumInputs:   len(inputNums),
		NumOutputs:  len(pending),
		InputBytes:  beginInfo.InputBytes,
		OutputBytes: 0,
	}
	db.compactionEnd(endInfo)
	return true, nil
}

func (db *DB) compactLevelInnerLocked(level int, start, end []byte, parts int) error {
	if level < 0 || level+1 >= NumLevels {
		return ErrInvalidOptions
	}
	if len(db.version.Levels[level]) == 0 {
		return nil
	}
	if !db.opts.Compression.IsSupported() {
		return ErrUnsupportedCompression
	}
	target := level + 1
	beginInfo := CompactionInfo{
		LevelFrom:   level,
		LevelTo:     target,
		NumInputs:   len(db.version.Levels[level]),
		NumOutputs:  0,
		InputBytes:  db.version.LevelSize(level),
		OutputBytes: 0,
	}
	db.compactionBegin(beginInfo)
	if parts <= 1 {
		_, err := db.compactLevelStreamingLocked(level, target, start, end, &beginInfo)
		return err
	}

	var inputNums []uint64
	var inputLevels []int
	var owned []Entry
	saw, err := db.scanCompactionSurvivorsLocked(level, target, start, end, &inputNums, &inputLevels, func(enc, val []byte) error {
		owned = append(owned, Entry{
			Enc: cloneBytesPresent(enc),
			Val: cloneBytesPresent(val),
		})
		return nil
	})
	if err != nil {
		return err
	}
	if !saw {
		return nil
	}
	db.dirty = true
	kept := make([]int, len(owned))
	for i := range kept {
		kept[i] = i
	}
	nOut, err := db.emitPartitionedLocked(target, owned, kept, parts)
	if err != nil {
		return err
	}
	for i, fn := range inputNums {
		lv := inputLevels[i]
		db.version.RemoveFile(lv, fn)
		db.evictCachesLocked(fn)
		_ = os.Remove(SSTPath(db.dirname, fn))
	}
	if err := db.persistManifestLocked(); err != nil {
		return err
	}
	db.metrics.Compactions++
	endInfo := CompactionInfo{
		LevelFrom:   level,
		LevelTo:     target,
		NumInputs:   len(inputNums),
		NumOutputs:  nOut,
		InputBytes:  beginInfo.InputBytes,
		OutputBytes: 0,
	}
	db.compactionEnd(endInfo)
	return nil
}

// CompactLevelSubcompacted 对指定层做按键分块的并行子压缩。
func (db *DB) CompactLevelSubcompacted(level, parts int) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	if parts < 1 {
		parts = 1
	}
	return db.compactLevelInnerLocked(level, nil, nil, parts)
}

// CompactLevelRange 只压缩与 [start,end) 重叠的表。
func (db *DB) CompactLevelRange(level int, start, end []byte) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	parts := db.opts.SubcompactionConcurrency
	if parts < 1 {
		parts = 1
	}
	return db.compactLevelInnerLocked(level, start, end, parts)
}

// ---------------------------------------------------------------------------
// Blob GC / Checkpoint / Metrics / 管理接口
// ---------------------------------------------------------------------------

// GCBlobs 标记并清扫未被任何 SST 引用的 BLOB 文件，返回删除数。
func (db *DB) GCBlobs() (int, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return 0, err
	}
	live := make(map[uint64]struct{})
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			r, err := db.getCachedReaderLocked(files[i].FileNum)
			if err != nil {
				return 0, err
			}
			if err := r.EnsureEntries(); err != nil {
				return 0, err
			}
			for j := range r.allEntries {
				if h, ok := DecodeBlobHandle(r.allEntries[j].Value); ok {
					live[h.FileNum] = struct{}{}
				}
			}
		}
	}
	candidates := make(map[uint64]struct{})
	if entries, derr := os.ReadDir(db.dirname); derr == nil {
		for _, ent := range entries {
			name := ent.Name()
			if len(name) <= len("BLOB-.blob") || name[:5] != "BLOB-" || name[len(name)-5:] != ".blob" {
				continue
			}
			num, perr := strconv.ParseUint(name[5:len(name)-5], 10, 64)
			if perr != nil {
				continue
			}
			candidates[num] = struct{}{}
		}
	}
	for n := uint64(1); n < db.nextFile+4; n++ {
		candidates[n] = struct{}{}
	}
	nums := make([]uint64, 0, len(candidates))
	for n := range candidates {
		nums = append(nums, n)
	}
	slices.Sort(nums)
	removed := 0
	for _, n := range nums {
		if _, ok := live[n]; ok {
			continue
		}
		p := BlobPath(db.dirname, n)
		f, err := os.Open(p)
		if err == nil {
			_ = f.Close()
			_ = os.Remove(p)
			if db.opts.BlockCacheCapacity > 0 && db.blockCache != nil {
				db.blockCache.Remove(blobCacheKey(n))
			}
			db.dirty = true
			removed++
		}
	}
	return removed, nil
}

// Checkpoint 复制一致快照（表、blob、keyspan 文件、manifest）到新目录。
func (db *DB) Checkpoint(dstDirname string) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return err
	}
	if !db.opts.ReadOnly {
		if err := db.flushLocked(); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dstDirname, 0o777); err != nil {
		return err
	}
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			src := SSTPath(db.dirname, files[i].FileNum)
			data, err := os.ReadFile(src)
			if err != nil {
				return err
			}
			dst := SSTPath(dstDirname, files[i].FileNum)
			if err := os.WriteFile(dst, data, 0o666); err != nil {
				return err
			}
		}
	}
	// 复制被 SST 引用的 blob 文件（+ 仍存活的额外 blob）。
	live := make(map[uint64]struct{})
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			r, err := db.getCachedReaderLocked(files[i].FileNum)
			if err != nil {
				continue
			}
			if err := r.EnsureEntries(); err != nil {
				continue
			}
			for j := range r.allEntries {
				if h, ok := DecodeBlobHandle(r.allEntries[j].Value); ok {
					live[h.FileNum] = struct{}{}
				}
			}
		}
	}
	for fn := range live {
		src := BlobPath(db.dirname, fn)
		data, err := os.ReadFile(src)
		if err != nil {
			continue
		}
		dst := BlobPath(dstDirname, fn)
		if err := os.WriteFile(dst, data, 0o666); err != nil {
			return err
		}
	}
	for _, side := range []string{"RANGEDELS", "RANGEKEYS"} {
		src := JoinPath(db.dirname, side)
		data, err := os.ReadFile(src)
		if err != nil {
			continue
		}
		dst := JoinPath(dstDirname, side)
		if err := os.WriteFile(dst, data, 0o666); err != nil {
			return err
		}
	}
	buf := db.version.EncodeWithFormat(nil, db.nextFile, db.lastSeq, db.formatVer)
	mpath := JoinPath(dstDirname, "MANIFEST")
	if err := os.WriteFile(mpath, buf, 0o666); err != nil {
		return err
	}
	cpath := JoinPath(dstDirname, "CURRENT")
	return os.WriteFile(cpath, []byte("MANIFEST\n"), 0o666)
}

// NoteVectorScan 记录一次向量索引扫描的候选行数。
func (db *DB) NoteVectorScan(candidates int) {
	db.mu.Lock()
	defer db.finishOp()
	db.metrics.VecIndexScans++
	db.metrics.VecCandidates += uint64(candidates)
}

// NowNs 返回当前墙钟纳秒时间。
func (db *DB) NowNs() int64 {
	return time.Now().UnixNano()
}

// GetMetrics 返回计数器快照并填充实时 gauge。
func (db *DB) GetMetrics() Metrics {
	db.mu.Lock()
	defer db.finishOp()
	m := db.metrics
	m.LiveSSTFiles = uint64(db.version.NumFiles())
	if db.mem != nil {
		m.LiveMemtableBytes = uint64(db.mem.ApproxSize())
	} else {
		m.LiveMemtableBytes = 0
	}
	m.PinnedSnapshots = uint64(len(db.snapshots))
	return m
}

// EstimateDiskUsageByBackingType 返回与 [start,end) 重叠的表字节总和。
func (db *DB) EstimateDiskUsageByBackingType(start, end []byte) (uint64, error) {
	return db.EstimateDiskUsage(start, end)
}

// EstimateDiskUsage 返回与 [start,end) 重叠的表字节总和。
func (db *DB) EstimateDiskUsage(start, end []byte) (uint64, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return 0, err
	}
	var total uint64
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			fm := &files[i]
			sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
			if serr != nil {
				return 0, ErrCorruption
			}
			lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
			if lerr != nil {
				return 0, ErrCorruption
			}
			if CompareUser(lg.UserKey, start) < 0 {
				continue
			}
			if CompareUser(sm.UserKey, end) >= 0 {
				continue
			}
			total += fm.Size
		}
	}
	return total, nil
}

// DiskSpaceUsage 返回表字节总和加活跃 memtable 近似大小。
func (db *DB) DiskSpaceUsage() (uint64, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return 0, err
	}
	var total uint64
	for lvl := 0; lvl < NumLevels; lvl++ {
		for i := range db.version.Levels[lvl] {
			total += db.version.Levels[lvl][i].Size
		}
	}
	if db.mem != nil {
		total += uint64(db.mem.ApproxSize())
	}
	return total, nil
}

// SSTables 返回所有层的表摘要（调用方拥有切片内容）。
func (db *DB) SSTables() ([]SstableInfo, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	out := make([]SstableInfo, 0)
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			fm := &files[i]
			r, err := db.getCachedReaderLocked(fm.FileNum)
			if err != nil {
				continue
			}
			st, err := r.Stats()
			if err != nil {
				continue
			}
			sm := []byte{}
			if st.SmallestUser != nil {
				sm = cloneBytesPresent(st.SmallestUser)
			}
			lg := []byte{}
			if st.LargestUser != nil {
				lg = cloneBytesPresent(st.LargestUser)
			}
			out = append(out, SstableInfo{
				FileNum:      fm.FileNum,
				Level:        lvl,
				SizeBytes:    fm.Size,
				NumEntries:   st.NumEntries,
				SmallestUser: sm,
				LargestUser:  lg,
			})
		}
	}
	return out, nil
}

// TableStats 聚合所有层表统计；条目数仅覆盖当前常驻文件缓存的表。
func (db *DB) TableStats() TableStats {
	db.mu.Lock()
	defer db.finishOp()
	if db.closed {
		return TableStats{}
	}
	var st TableStats
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		for i := range files {
			fm := &files[i]
			st.NumFiles++
			st.TotalBytes += fm.Size
			if r, ok := db.fileCache.Lookup(fm.FileNum); ok {
				if err := r.EnsureEntries(); err == nil {
					st.NumEntries += r.NumEntries
				}
			}
		}
	}
	return st
}

// FormatMajorVersion 返回当前格式主版本。
func (db *DB) FormatMajorVersion() FormatMajorVersion {
	db.mu.Lock()
	defer db.finishOp()
	return db.formatVer
}

// CheckLevels 校验 LSM 不变量（内部键有序、边界匹配、L1+ 有序不重叠）。
func (db *DB) CheckLevels() (CheckLevelsStats, error) {
	db.mu.Lock()
	defer db.finishOp()
	var st CheckLevelsStats
	if err := db.checkOpen(); err != nil {
		return st, err
	}
	missingErr := func(err error) bool {
		return errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrNotFound)
	}
	for lvl := 0; lvl < NumLevels; lvl++ {
		files := db.version.Levels[lvl]
		if len(files) == 0 {
			continue
		}
		st.LevelsChecked++
		var prevLargest []byte
		for i := range files {
			fm := &files[i]
			r, err := db.getCachedReaderLocked(fm.FileNum)
			if err != nil {
				if missingErr(err) {
					return st, ErrCorruption
				}
				return st, err
			}
			if err := r.EnsureEntries(); err != nil {
				return st, err
			}
			var prevEnc []byte
			for j := range r.allEntries {
				e := &r.allEntries[j]
				if prevEnc != nil && CompareEncoded(prevEnc, e.EncKey) > 0 {
					return st, ErrCorruption
				}
				prevEnc = e.EncKey
				st.EntriesChecked++
			}
			if len(r.allEntries) > 0 {
				if !bytes.Equal(r.allEntries[0].EncKey, fm.SmallestEnc) {
					return st, ErrCorruption
				}
				if !bytes.Equal(r.allEntries[len(r.allEntries)-1].EncKey, fm.LargestEnc) {
					return st, ErrCorruption
				}
			}
			st.FilesChecked++
			if lvl > 0 {
				sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
				if serr != nil {
					return st, ErrCorruption
				}
				lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
				if lerr != nil {
					return st, ErrCorruption
				}
				if prevLargest != nil && CompareUser(sm.UserKey, prevLargest) <= 0 {
					return st, ErrCorruption
				}
				prevLargest = lg.UserKey
			}
		}
	}
	return st, nil
}

// RatchetFormatMajorVersion 只向前提升格式主版本并持久化 manifest。
func (db *DB) RatchetFormatMajorVersion(v FormatMajorVersion) error {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkWritable(); err != nil {
		return err
	}
	if v < db.formatVer {
		return ErrInvalidDowngrade
	}
	if v == db.formatVer {
		return nil
	}
	db.formatVer = v
	db.dirty = true
	return db.persistManifestLocked()
}

// Ingest 把外部 SST 文件复制入库并放到最低不重叠层（序列号保留）。
func (db *DB) Ingest(paths []string) error {
	db.mu.Lock()
	defer db.finishOp()
	return db.ingestLocked(paths)
}

func (db *DB) ingestLocked(paths []string) error {
	if err := db.checkWritable(); err != nil {
		return err
	}
	if len(paths) > 0 {
		db.dirty = true
	}
	for _, src := range paths {
		data, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		r, err := OpenTableReader(cloneBytesPresent(data))
		if err != nil {
			return err
		}
		if err := r.EnsureEntries(); err != nil {
			r.Deinit()
			return err
		}
		if r.NumEntries == 0 {
			r.Deinit()
			continue
		}
		smallestEnc := r.allEntries[0].EncKey
		largestEnc := r.allEntries[len(r.allEntries)-1].EncKey
		sseq := MaxSequenceNum
		var lseq SequenceNum
		for j := range r.allEntries {
			d, derr := DecodeInternalKeyBorrowed(r.allEntries[j].EncKey)
			if derr != nil {
				r.Deinit()
				return ErrCorruption
			}
			if d.Seq < sseq {
				sseq = d.Seq
			}
			if d.Seq > lseq {
				lseq = d.Seq
			}
		}
		fn := db.allocFileNum()
		dst := SSTPath(db.dirname, fn)
		if err := os.WriteFile(dst, data, 0o666); err != nil {
			r.Deinit()
			return err
		}
		level := NumLevels - 1
		for level > 1 {
			if !db.version.OverlapsLevel(level, smallestEnc, largestEnc) {
				break
			}
			level--
		}
		if level == 1 && db.version.OverlapsLevel(1, smallestEnc, largestEnc) {
			fits := false
			for lv := 2; lv < NumLevels; lv++ {
				if !db.version.OverlapsLevel(lv, smallestEnc, largestEnc) {
					level = lv
					fits = true
					break
				}
			}
			if !fits {
				level = 0
			}
		}
		fm := NewFileMeta(fn, uint64(len(data)), smallestEnc, largestEnc, sseq, lseq)
		if err := db.version.AddFile(level, fm); err != nil {
			r.Deinit()
			return err
		}
		if lseq > db.lastSeq {
			db.lastSeq = lseq
		}
		db.metrics.Ingests++
		r.Deinit()
	}
	return db.persistManifestLocked()
}

// IngestWithStats 执行 ingest 并返回新增文件数与字节数。
func (db *DB) IngestWithStats(paths []string) (IngestStats, error) {
	db.mu.Lock()
	defer db.finishOp()
	beforeFiles := 0
	var beforeBytes uint64
	for lvl := 0; lvl < NumLevels; lvl++ {
		beforeFiles += len(db.version.Levels[lvl])
		beforeBytes += db.version.LevelSize(lvl)
	}
	if err := db.ingestLocked(paths); err != nil {
		return IngestStats{}, err
	}
	afterFiles := 0
	var afterBytes uint64
	for lvl := 0; lvl < NumLevels; lvl++ {
		afterFiles += len(db.version.Levels[lvl])
		afterBytes += db.version.LevelSize(lvl)
	}
	return IngestStats{Files: afterFiles - beforeFiles, Bytes: afterBytes - beforeBytes}, nil
}

// Excise 删除 [span.Start,span.End) 内的全部数据，返回整表删除的文件数。
func (db *DB) Excise(span ExciseSpan) (int, error) {
	db.mu.Lock()
	defer db.finishOp()
	return db.exciseLocked(span)
}

func (db *DB) exciseLocked(span ExciseSpan) (int, error) {
	if err := db.checkWritable(); err != nil {
		return 0, err
	}
	cmp := db.opts.Comparer()
	removed := 0
	for lvl := 0; lvl < NumLevels; lvl++ {
		i := 0
		for i < len(db.version.Levels[lvl]) {
			fm := db.version.Levels[lvl][i]
			sm, serr := DecodeInternalKeyBorrowed(fm.SmallestEnc)
			if serr != nil {
				i++
				continue
			}
			lg, lerr := DecodeInternalKeyBorrowed(fm.LargestEnc)
			if lerr != nil {
				i++
				continue
			}
			fullyInside := cmp.Compare(sm.UserKey, span.Start) >= 0 &&
				cmp.Compare(lg.UserKey, span.End) < 0
			if fullyInside {
				fn := fm.FileNum
				db.version.RemoveFile(lvl, fn)
				db.evictCachesLocked(fn)
				_ = os.Remove(SSTPath(db.dirname, fn))
				removed++
				db.metrics.Excises++
			} else {
				i++
			}
		}
	}
	b := NewBatch()
	b.DeleteRange(span.Start, span.End)
	if err := db.applyLocked(b, DefaultWriteOptions); err != nil {
		return removed, err
	}
	if err := db.persistManifestLocked(); err != nil {
		return removed, err
	}
	return removed, nil
}

// IngestAndExcise 先（可选）excise 再 ingest。
func (db *DB) IngestAndExcise(paths []string, span *ExciseSpan) error {
	db.mu.Lock()
	defer db.finishOp()
	if span != nil {
		if _, err := db.exciseLocked(*span); err != nil {
			return err
		}
	}
	return db.ingestLocked(paths)
}

// NewExternalIter 直接对调用方提供的外部 SST 文件做只读迭代。
func (db *DB) NewExternalIter(paths []string, opts IterOptions) (*DBIterator, error) {
	db.mu.Lock()
	defer db.finishOp()
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	var borrowed []BorrowedEntry
	var readers []*TableReader
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		r, err := OpenTableReader(data)
		if err != nil {
			continue
		}
		if err := r.EnsureEntries(); err != nil {
			r.Deinit()
			continue
		}
		readers = append(readers, r)
		for j := range r.allEntries {
			e := &r.allEntries[j]
			if _, ok := DecodeBlobHandle(e.Value); ok {
				ed, derr := DecodeInternalKeyBorrowed(e.EncKey)
				if derr != nil {
					for _, rr := range readers {
						rr.Deinit()
					}
					return nil, ErrCorruption
				}
				inl, rerr := db.resolveValueLocked(ed.UserKey, e.Value)
				if rerr != nil {
					for _, rr := range readers {
						rr.Deinit()
					}
					return nil, rerr
				}
				borrowed = append(borrowed, BorrowedEntry{EncKey: e.EncKey, Value: inl})
			} else {
				borrowed = append(borrowed, BorrowedEntry{EncKey: e.EncKey, Value: e.Value})
			}
		}
	}
	o := opts
	o.Merger = db.opts.Merger()
	if !o.SnapshotSet && o.Snapshot == 0 {
		o.Snapshot = MaxSequenceNum
	}
	it, err := NewEagerDBIterator(borrowed, o)
	for _, rr := range readers {
		rr.Deinit()
	}
	if err != nil {
		return nil, err
	}
	return it, nil
}

// Levels 返回每层文件数量视图。
func (db *DB) Levels() [NumLevels]int {
	db.mu.Lock()
	defer db.finishOp()
	var out [NumLevels]int
	for i := 0; i < NumLevels; i++ {
		out[i] = len(db.version.Levels[i])
	}
	return out
}

func (db *DB) oldestSnapshotLocked() SequenceNum {
	m := db.lastSeq
	has := false
	for _, s := range db.snapshots {
		if !has || s < m {
			m = s
			has = true
		}
	}
	if !has {
		return db.lastSeq
	}
	return m
}

// ---------------------------------------------------------------------------
// KvStore 适配器（对应 Zig: kv.zig fromDb）
// ---------------------------------------------------------------------------

type dbKVStore struct {
	db *DB
}

// FromDB 把借用（borrowed）的 *DB 包装为窄 KvStore 接口。
func FromDB(db *DB) KvStore {
	return &dbKVStore{db: db}
}

func (s *dbKVStore) Get(key []byte) ([]byte, error) {
	v, err := s.db.Get(key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return v, nil
}

func (s *dbKVStore) Apply(writes []Write) error {
	b := NewBatch()
	for _, w := range writes {
		if w.Value != nil {
			b.Set(w.Key, w.Value)
		} else {
			b.Delete(w.Key)
		}
	}
	return s.db.Apply(b)
}

func (s *dbKVStore) Scan(prefix []byte) ([]KV, error) {
	it, err := s.db.NewIter(IterOptions{Prefix: prefix})
	if err != nil {
		return nil, err
	}
	defer it.Deinit()
	it.SeekToFirst()
	out := make([]KV, 0)
	for it.Valid() {
		out = append(out, KV{
			Key:   cloneBytesPresent(it.Key()),
			Value: cloneBytesPresent(it.Value()),
		})
		it.Next()
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *dbKVStore) ScanPage(prefix, startAfter []byte, limit int) ([]KV, error) {
	if limit <= 0 {
		return nil, ErrBadLimit
	}
	it, err := s.db.NewIter(IterOptions{Prefix: prefix})
	if err != nil {
		return nil, err
	}
	defer it.Deinit()
	if startAfter != nil {
		it.SeekGE(startAfter)
		if it.Valid() && bytes.Equal(it.Key(), startAfter) {
			it.Next()
		}
	} else {
		it.SeekToFirst()
	}
	out := make([]KV, 0)
	for it.Valid() && len(out) < limit {
		out = append(out, KV{
			Key:   cloneBytesPresent(it.Key()),
			Value: cloneBytesPresent(it.Value()),
		})
		it.Next()
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
