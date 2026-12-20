// txn.go 对应 Zig: src/txn/txn.zig
package txn

import (
	"errors"
	"sort"

	"github.com/summer-boythink/furnacedb/kv"
)

// 事务哨兵错误。
var (
	ErrWriteConflict      = errors.New("furnacedb: write conflict")
	ErrTxnClosed          = kv.ErrTxnClosed
	ErrLockConflict       = kv.ErrLockConflict
	ErrSchemaUntracked    = errors.New("furnacedb: schema untracked")
	ErrDuplicateSavepoint = errors.New("furnacedb: duplicate savepoint")
	ErrNoSuchSavepoint    = errors.New("furnacedb: no such savepoint")
	ErrInternal           = errors.New("furnacedb: internal txn error")
)

// KV 是扫描结果的一对 owned 键值。
type KV struct {
	Key   []byte
	Value []byte
}

// FreeKVs 兼容释放（Go GC）。
func FreeKVs(kvs []KV) {}

type mirrorOp struct {
	base    []byte // owned SET 值（nil 表示无 SET 基值；存在空值为非 nil 空切片）
	deleted bool
	merges  [][]byte // 调用序（oldest-first）的 owned 操作数
}

func cloneBytesPresent(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func presentBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

func cloneMirror(src map[string]*mirrorOp) map[string]*mirrorOp {
	out := make(map[string]*mirrorOp, len(src))
	for k, m := range src {
		cp := &mirrorOp{deleted: m.deleted}
		if m.base != nil {
			cp.base = cloneBytesPresent(m.base)
		}
		for _, v := range m.merges {
			cp.merges = append(cp.merges, cloneBytesPresent(v))
		}
		out[k] = cp
	}
	return out
}

type seenSchema struct {
	catkey []byte
	bytes  []byte // nil = absent
}

type savepoint struct {
	name     []byte
	batchLen int
	mirror   map[string]*mirrorOp
}

type txnState int

const (
	stateActive txnState = iota
	stateCommitted
	stateRolledBack
)

// Txn 是快照隔离事务（begin -> commit/rollback）。
type Txn struct {
	db     *kv.DB
	id     uint64
	snap   kv.Snapshot
	batch  *kv.Batch
	mirror map[string]*mirrorOp
	sps    []*savepoint

	schemaSeen  map[string]*seenSchema
	rowsWritten map[string]struct{}
	readKeys    map[string]struct{}
	rowFences   map[string]struct{}
	state       txnState
}

// Begin 固定当前序列号并注册到 first-committer-wins 跟踪。
func Begin(db *kv.DB) (*Txn, error) {
	snap, err := db.NewSnapshot()
	if err != nil {
		return nil, err
	}
	id := db.NextTxnID()
	if err := db.RegisterTxn(id, snap.Seq); err != nil {
		db.ReleaseSnapshot(snap)
		return nil, err
	}
	return &Txn{
		db:          db,
		id:          id,
		snap:        *snap,
		batch:       kv.NewBatch(),
		mirror:      make(map[string]*mirrorOp),
		schemaSeen:  make(map[string]*seenSchema),
		rowsWritten: make(map[string]struct{}),
		readKeys:    make(map[string]struct{}),
		rowFences:   make(map[string]struct{}),
		state:       stateActive,
	}, nil
}

// Deinit 丢弃事务：仍活跃则自动回滚。
func (t *Txn) Deinit() {
	if t.state == stateActive {
		t.abortActive()
	}
	t.batch = nil
	t.mirror = nil
	t.sps = nil
	t.schemaSeen = nil
	t.rowsWritten = nil
	t.readKeys = nil
	t.rowFences = nil
}

func (t *Txn) checkActive() error {
	if t.state != stateActive {
		return ErrTxnClosed
	}
	return nil
}

func (t *Txn) mirrorFor(key []byte) *mirrorOp {
	k := string(key)
	if m, ok := t.mirror[k]; ok {
		return m
	}
	m := &mirrorOp{}
	t.mirror[k] = m
	return m
}

// Lock 获取行锁（fail-fast NOWAIT）。
func (t *Txn) Lock(key []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if err := t.db.TryLock(key, t.id); err != nil {
		if errors.Is(err, kv.ErrLockConflict) {
			return ErrLockConflict
		}
		return err
	}
	return nil
}

func (t *Txn) checkWriteLock(key []byte) error {
	if t.db.LockedByOther(key, t.id) {
		return ErrLockConflict
	}
	return nil
}

// Set 缓冲一次写入（仅事务内可见，提交后对外可见）。
func (t *Txn) Set(key, value []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if err := t.checkWriteLock(key); err != nil {
		return err
	}
	t.batch.Set(key, value)
	m := t.mirrorFor(key)
	m.base = cloneBytesPresent(value)
	m.deleted = false
	m.merges = nil
	return nil
}

// Delete 缓冲一个点墓碑。
func (t *Txn) Delete(key []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if err := t.checkWriteLock(key); err != nil {
		return err
	}
	t.batch.Delete(key)
	m := t.mirrorFor(key)
	m.base = nil
	m.deleted = true
	m.merges = nil
	return nil
}

// Merge 缓冲一个 merge 操作数。
func (t *Txn) Merge(key, value []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if err := t.checkWriteLock(key); err != nil {
		return err
	}
	t.batch.Merge(key, value)
	m := t.mirrorFor(key)
	m.merges = append(m.merges, cloneBytesPresent(value))
	return nil
}

func (t *Txn) materialize(snapBase []byte, hasSnapBase bool, m *mirrorOp) ([]byte, error) {
	if m.deleted {
		return nil, nil
	}
	if len(m.merges) == 0 {
		if m.base == nil {
			return nil, nil
		}
		return cloneBytesPresent(m.base), nil
	}
	rev := make([][]byte, len(m.merges))
	for i := range m.merges {
		rev[i] = m.merges[len(m.merges)-1-i]
	}
	var base []byte
	if m.base != nil {
		base = m.base
	} else if hasSnapBase {
		base = presentBytes(snapBase)
	}
	out, err := t.db.Merger().Assemble(base, rev)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	return out, nil
}

// Get 点读（read-your-writes）；不存在/被删除返回 kv.ErrNotFound。
func (t *Txn) Get(key []byte) ([]byte, error) {
	if err := t.checkActive(); err != nil {
		return nil, err
	}
	if m, ok := t.mirror[string(key)]; ok {
		if m.base == nil && !m.deleted && len(m.merges) > 0 {
			base, err := t.db.GetAt(key, t.snap.Seq)
			if err != nil {
				if errors.Is(err, kv.ErrNotFound) {
					out, merr := t.materialize(nil, false, m)
					if merr != nil {
						return nil, merr
					}
					if out == nil {
						return nil, kv.ErrNotFound
					}
					return out, nil
				}
				return nil, err
			}
			out, merr := t.materialize(base, true, m)
			if merr != nil {
				return nil, merr
			}
			if out == nil {
				return nil, kv.ErrNotFound
			}
			return out, nil
		}
		out, err := t.materialize(nil, false, m)
		if err != nil {
			return nil, err
		}
		if out == nil {
			return nil, kv.ErrNotFound
		}
		return out, nil
	}
	return t.db.GetAt(key, t.snap.Seq)
}

// ScanPrefix 返回带 read-your-writes overlay 的前缀扫描（按键升序）。
func (t *Txn) ScanPrefix(prefix []byte) ([]KV, error) {
	if err := t.checkActive(); err != nil {
		return nil, err
	}
	rows := make(map[string][]byte)
	it, err := t.db.NewIter(kv.IterOptions{Prefix: prefix, Snapshot: t.snap.Seq, SnapshotSet: true})
	if err != nil {
		return nil, err
	}
	defer it.Deinit()
	it.SeekToFirst()
	for it.Valid() {
		k := cloneBytesPresent(it.Key())
		v := cloneBytesPresent(it.Value())
		rows[string(k)] = v
		it.Next()
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	for k, m := range t.mirror {
		if len(prefix) > 0 && (len(k) < len(prefix) || k[:len(prefix)] != string(prefix)) {
			continue
		}
		snapBase, hasBase := rows[k]
		built, err := t.materialize(snapBase, hasBase, m)
		if err != nil {
			return nil, err
		}
		if built != nil {
			rows[k] = built
		} else {
			delete(rows, k)
		}
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]KV, 0, len(keys))
	for _, k := range keys {
		out = append(out, KV{Key: []byte(k), Value: rows[k]})
	}
	return out, nil
}

// NoteSchema 记录表 schema 的首次已提交观测（nil=不存在）。
func (t *Txn) NoteSchema(table, catkey, committed []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if _, ok := t.schemaSeen[string(table)]; ok {
		return nil
	}
	s := &seenSchema{catkey: cloneBytesPresent(catkey)}
	if committed != nil {
		s.bytes = cloneBytesPresent(committed)
	}
	t.schemaSeen[string(table)] = s
	return nil
}

// NoteRowWrite 记录该表收到行写入（提交时检查 schema 冲突）。
func (t *Txn) NoteRowWrite(table []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	t.rowsWritten[string(table)] = struct{}{}
	return nil
}

// FenceRows 记录该事务依赖 table 的全部行（键前缀 keyPrefix）：提交时
// 若其他事务在 beginSeq 之后写过该前缀的行，则以写冲突中止（用于 DROP
// TABLE / 建索引 / REINDEX 等读取整表的 DDL）。同时把表记入 schema 检查。
func (t *Txn) FenceRows(table, keyPrefix []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	t.rowsWritten[string(table)] = struct{}{}
	if t.rowFences == nil {
		t.rowFences = make(map[string]struct{})
	}
	t.rowFences[string(keyPrefix)] = struct{}{}
	return nil
}

// NoteReadKey 记录事务读过的一个键（提交时与并发提交做冲突校验，用于
// 例如 DML 读取向量质心后并发 REINDEX 的场景）。
func (t *Txn) NoteReadKey(key []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	t.readKeys[string(key)] = struct{}{}
	return nil
}

func (t *Txn) abortActive() {
	if t.state != stateActive {
		return
	}
	t.db.UnregisterTxn(t.id)
	snap := t.snap
	t.db.ReleaseSnapshot(&snap)
	t.state = stateRolledBack
}

// Commit 提交事务；冲突/错误自动回滚并返回错误。
func (t *Txn) Commit() (err error) {
	if err := t.checkActive(); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			t.abortActive()
		}
	}()
	writeKeys := make([][]byte, 0, len(t.mirror))
	for k := range t.mirror {
		writeKeys = append(writeKeys, []byte(k))
	}
	readKeys := make([][]byte, 0, len(t.readKeys))
	for k := range t.readKeys {
		readKeys = append(readKeys, []byte(k))
	}
	fences := make([][]byte, 0, len(t.rowFences))
	for p := range t.rowFences {
		fences = append(fences, []byte(p))
	}
	schemas := make([]kv.TxnSchemaCheck, 0, len(t.rowsWritten))
	for table := range t.rowsWritten {
		seen := t.schemaSeen[table]
		if seen == nil {
			return ErrSchemaUntracked
		}
		schemas = append(schemas, kv.TxnSchemaCheck{Key: seen.catkey, Value: seen.bytes})
	}
	err = t.db.CommitTxn(kv.TxnCommitRequest{
		BeginSeq:      t.snap.Seq,
		Batch:         t.batch,
		WriteKeys:     writeKeys,
		ReadKeys:      readKeys,
		FencePrefixes: fences,
		Schemas:       schemas,
		CheckRange:    len(writeKeys) > 0,
	})
	if errors.Is(err, kv.ErrTxnConflict) {
		return ErrWriteConflict
	}
	if err != nil {
		return err
	}
	t.db.UnregisterTxn(t.id)
	snap := t.snap
	t.db.ReleaseSnapshot(&snap)
	t.state = stateCommitted
	committed = true
	return nil
}

// Rollback 回滚事务。
func (t *Txn) Rollback() {
	if t.state != stateActive {
		return
	}
	t.abortActive()
}

func (t *Txn) findSavepoint(name []byte) int {
	for i, sp := range t.sps {
		if string(sp.name) == string(name) {
			return i
		}
	}
	return -1
}

// Savepoint 建立部分回滚点（重名报错）。
func (t *Txn) Savepoint(name []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if t.findSavepoint(name) >= 0 {
		return ErrDuplicateSavepoint
	}
	t.sps = append(t.sps, &savepoint{
		name:     cloneBytesPresent(name),
		batchLen: len(t.batch.Ops),
		mirror:   cloneMirror(t.mirror),
	})
	return nil
}

// RegisterUnique 登记一个 UNIQUE 前缀占用（fail-fast）。
func (t *Txn) RegisterUnique(prefix []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	if err := t.db.ClaimUnique(prefix, t.id, len(t.batch.Ops)); err != nil {
		if errors.Is(err, kv.ErrUniqueConflict) {
			return kv.ErrUniqueConflict
		}
		return err
	}
	return nil
}

// RollbackTo 回滚到 savepoint（savepoint 保留，可重复回滚）。
func (t *Txn) RollbackTo(name []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	idx := t.findSavepoint(name)
	if idx < 0 {
		return ErrNoSuchSavepoint
	}
	sp := t.sps[idx]
	if len(t.batch.RangeDels)+len(t.batch.RangeKeys)+len(t.batch.LogDatas) > 0 {
		return ErrInternal
	}
	if len(t.batch.Ops) > sp.batchLen {
		t.batch.Ops = t.batch.Ops[:sp.batchLen]
	}
	t.db.TruncateUniquePending(t.id, sp.batchLen)
	t.mirror = cloneMirror(sp.mirror)
	return nil
}

// ReleaseSavepoint 销毁一个 savepoint。
func (t *Txn) ReleaseSavepoint(name []byte) error {
	if err := t.checkActive(); err != nil {
		return err
	}
	idx := t.findSavepoint(name)
	if idx < 0 {
		return ErrNoSuchSavepoint
	}
	t.sps = append(t.sps[:idx], t.sps[idx+1:]...)
	return nil
}
