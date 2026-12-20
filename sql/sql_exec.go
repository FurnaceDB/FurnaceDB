// sql_exec.go 对应 Zig: src/sql/sql_exec.zig
//
// SQL execution engine: catalog/table/index schema encoding, statement
// execution, transaction and savepoint handling, expression evaluation,
// joins, aggregation, ordering/limits, index planning, and vector (IVF)
// index maintenance.
package sql

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/txn"
	"github.com/summer-boythink/furnacedb/vec"
)

// Execution errors. Errors from the kv/txn/vec packages are translated to
// these sentinels where a SQL-level failure is reported; callers test them
// with errors.Is.
var (
	// ErrAlreadyInTransaction reports BEGIN while a transaction is active.
	ErrAlreadyInTransaction = errors.New("sql: already in transaction")
	// ErrNoTransaction reports transaction/savepoint control outside a transaction.
	ErrNoTransaction = errors.New("sql: no transaction")
	// ErrIsQuery reports an attempt to Exec a SELECT or EXPLAIN.
	ErrIsQuery = errors.New("sql: statement is a query")
	// ErrNotAQuery reports an attempt to Query a non-SELECT/EXPLAIN statement.
	ErrNotAQuery = errors.New("sql: statement is not a query")
	// ErrIndexExists reports CREATE INDEX with an already-existing name.
	ErrIndexExists = errors.New("sql: index exists")
	// ErrNoSuchIndex reports DROP INDEX/REINDEX on an unknown index name.
	ErrNoSuchIndex = errors.New("sql: no such index")
	// ErrTableExists reports CREATE TABLE on an already-existing table.
	ErrTableExists = errors.New("sql: table exists")
	// ErrTableNotFound reports a missing table (or a view used where a table is required).
	ErrTableNotFound = errors.New("sql: table not found")
	// ErrNoSuchTable reports an unknown table alias in `t.*`.
	ErrNoSuchTable = errors.New("sql: no such table")
	// ErrBadTableName reports an empty or slash-containing table name.
	ErrBadTableName = errors.New("sql: bad table name")
	// ErrBadIndexName reports an empty or slash-containing vector index name.
	ErrBadIndexName = errors.New("sql: bad index name")
	// ErrReservedName reports CREATE TABLE using the reserved sql_catalog name.
	ErrReservedName = errors.New("sql: reserved name")
	// ErrMultiPrimaryKey reports more than one PRIMARY KEY column.
	ErrMultiPrimaryKey = errors.New("sql: multiple primary keys")
	// ErrNoPrimaryKey reports CREATE TABLE without a PRIMARY KEY.
	ErrNoPrimaryKey = errors.New("sql: no primary key")
	// ErrDuplicateColumn reports repeated column names in a definition or list.
	ErrDuplicateColumn = errors.New("sql: duplicate column")
	// ErrVectorPrimaryKey reports a VECTOR column declared as PRIMARY KEY.
	ErrVectorPrimaryKey = errors.New("sql: vector primary key")
	// ErrVectorDefault reports a non-NULL DEFAULT on a VECTOR column.
	ErrVectorDefault = errors.New("sql: vector default")
	// ErrVectorPlainIndex reports a plain B-tree index on a VECTOR column.
	ErrVectorPlainIndex = errors.New("sql: plain index on vector column")
	// ErrBadVectorIndex reports invalid IVF training parameters.
	ErrBadVectorIndex = errors.New("sql: bad vector index")
	// ErrNotAVectorIndex reports REINDEX on a non-vector index.
	ErrNotAVectorIndex = errors.New("sql: not a vector index")
	// ErrDuplicateKey reports a primary-key or UNIQUE-index collision.
	ErrDuplicateKey = errors.New("sql: duplicate key")
	// ErrColumnCountMismatch reports a VALUES row whose width differs from the target list.
	ErrColumnCountMismatch = errors.New("sql: column count mismatch")
	// ErrNotNullViolation reports NULL in a NOT NULL column.
	ErrNotNullViolation = errors.New("sql: not null violation")
	// ErrDuplicateAlias reports the same table alias bound twice in a FROM clause.
	ErrDuplicateAlias = errors.New("sql: duplicate alias")
	// ErrUnsupportedJoin reports a join involving a read-only catalog view.
	ErrUnsupportedJoin = errors.New("sql: unsupported join")
	// ErrCyclicAlias reports a cycle while substituting a select-list alias.
	ErrCyclicAlias = errors.New("sql: cyclic alias")
	// ErrBadGroupBy reports an invalid GROUP BY ordinal or target.
	ErrBadGroupBy = errors.New("sql: bad group by")
	// ErrNestedAggregate reports an aggregate inside a GROUP BY key.
	ErrNestedAggregate = errors.New("sql: nested aggregate")
	// ErrNotGrouped reports a bare column not present in GROUP BY.
	ErrNotGrouped = errors.New("sql: column not grouped")
	// ErrBadOrderBy reports an invalid ORDER BY ordinal or target.
	ErrBadOrderBy = errors.New("sql: bad order by")
	// ErrBadLimit reports a negative LIMIT or OFFSET.
	ErrBadLimit = errors.New("sql: bad limit")
	// ErrForUpdateUnsupported reports SELECT FOR UPDATE on a shape that cannot lock rows.
	ErrForUpdateUnsupported = errors.New("sql: for update unsupported")
	// ErrUnsupportedInAggregate reports an expression shape not allowed in aggregate output.
	ErrUnsupportedInAggregate = errors.New("sql: unsupported in aggregate")
	// ErrBadSQL reports malformed SQL in any Exec/Query/ExecScript call. It
	// wraps the more specific lexer/parser sentinel (ErrParse, ErrLex, ...).
	ErrBadSQL = errors.New("sql: bad sql")
	// ErrInternalError reports an invariant violation inside execution.
	ErrInternalError = errors.New("sql: internal error")

	// ErrLockConflict reports a row lock or pending UNIQUE contention (NOWAIT).
	ErrLockConflict = kv.ErrLockConflict
	// ErrWriteConflict reports a first-committer-wins or schema conflict at commit.
	ErrWriteConflict = txn.ErrWriteConflict
	// ErrNoSuchSavepoint reports ROLLBACK TO / RELEASE of an unknown savepoint.
	ErrNoSuchSavepoint = txn.ErrNoSuchSavepoint
	// ErrDuplicateSavepoint reports SAVEPOINT with a name already in use.
	ErrDuplicateSavepoint = txn.ErrDuplicateSavepoint
)

// SQL is a statement executor bound to one database handle. It carries the
// optional active transaction and poison state (the first statement error
// inside that transaction).
type SQL struct {
	db     *kv.DB
	txn    *txn.Txn
	txnErr error
}

// New returns a SQL executor for db.
func New(db *kv.DB) *SQL {
	return &SQL{db: db}
}

// NewSQL is an alias for New.
func NewSQL(db *kv.DB) *SQL {
	return New(db)
}

// Deinit rolls back and releases any active transaction and clears state.
func (s *SQL) Deinit() {
	if s.txn != nil {
		s.txn.Deinit()
	}
	s.txn = nil
	s.txnErr = nil
}

// Close releases the executor's active transaction. It mirrors Deinit for
// Go-style resource handling and always returns nil.
func (s *SQL) Close() error {
	s.Deinit()
	return nil
}

// InTransaction reports whether an explicit transaction is active.
func (s *SQL) InTransaction() bool {
	return s.txn != nil
}

// Deinit is a no-op retained for parity with Zig ownership APIs.
func (rs *ResultSet) Deinit() {}

// Close releases the result set (no-op; Go's GC owns the memory).
func (rs *ResultSet) Close() {}

func (s *SQL) beginTxn() error {
	if s.txn != nil {
		return ErrAlreadyInTransaction
	}
	t, err := txn.Begin(s.db)
	if err != nil {
		return translateTxnErr(err)
	}
	s.txn = t
	return nil
}

func (s *SQL) commitTxn() error {
	if s.txn == nil {
		return ErrNoTransaction
	}
	// A poisoned transaction is rolled back and reports its root cause.
	if s.txnErr != nil {
		e := s.txnErr
		t := s.txn
		s.txn = nil
		s.txnErr = nil
		t.Rollback()
		t.Deinit()
		return e
	}
	t := s.txn
	s.txn = nil
	err := t.Commit()
	t.Deinit()
	if err != nil {
		return translateTxnErr(err)
	}
	return nil
}

func (s *SQL) rollbackTxn() error {
	if s.txn == nil {
		return ErrNoTransaction
	}
	t := s.txn
	s.txn = nil
	s.txnErr = nil
	t.Rollback()
	t.Deinit()
	return nil
}

func (s *SQL) poison(err error) {
	if s.txn != nil && s.txnErr == nil {
		s.txnErr = err
	}
}

// recoversTxn reports statements that end or heal a transaction and must
// bypass the poison gate.
func recoversTxn(stmt *Stmt) bool {
	switch stmt.Kind {
	case StmtBegin, StmtCommit, StmtRollback, StmtRollbackTo:
		return true
	default:
		return false
	}
}

// isControlStmt reports statements that never buffer partial state on error;
// their failures must not poison an active transaction.
func isControlStmt(stmt *Stmt) bool {
	switch stmt.Kind {
	case StmtBegin, StmtCommit, StmtRollback, StmtSavepoint, StmtRollbackTo, StmtReleaseSP:
		return true
	default:
		return false
	}
}

func (s *SQL) sGet(key []byte) ([]byte, bool, error) {
	var (
		v   []byte
		err error
	)
	if s.txn != nil {
		v, err = s.txn.Get(key)
	} else {
		v, err = s.db.Get(key)
	}
	if err != nil {
		if errors.Is(err, kv.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, translateTxnErr(err)
	}
	return v, true, nil
}

type kvEntry struct {
	Key   []byte
	Value []byte
}

func (s *SQL) sScan(prefix []byte) ([]kvEntry, error) {
	if s.txn != nil {
		kvs, err := s.txn.ScanPrefix(prefix)
		if err != nil {
			return nil, translateTxnErr(err)
		}
		out := make([]kvEntry, len(kvs))
		for i := range kvs {
			out[i] = kvEntry{Key: kvs[i].Key, Value: kvs[i].Value}
		}
		return out, nil
	}
	it, err := s.db.NewIter(kv.IterOptions{Prefix: prefix})
	if err != nil {
		return nil, err
	}
	defer it.Deinit()
	var out []kvEntry
	it.SeekToFirst()
	for it.Valid() {
		k := append([]byte(nil), it.Key()...)
		v := append([]byte(nil), it.Value()...)
		out = append(out, kvEntry{Key: k, Value: v})
		it.Next()
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// wrapBadSQL classifies a lexer/parser error under ErrBadSQL while keeping
// the underlying sentinel discoverable via errors.Is.
func wrapBadSQL(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrBadSQL) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrBadSQL, err)
}

// Exec parses and executes one DDL/DML or transaction-control statement,
// returning the affected row count. SELECT and EXPLAIN are rejected.
func (s *SQL) Exec(query string) (uint64, error) {
	parsed, err := Parse(query)
	if err != nil {
		return 0, wrapBadSQL(err)
	}
	stmt := &parsed.Stmt
	if stmt.Kind == StmtSelect || stmt.Kind == StmtExplain {
		return 0, ErrIsQuery
	}
	if !recoversTxn(stmt) {
		if s.txnErr != nil {
			return 0, s.txnErr
		}
	}
	n, err := s.execStmt(stmt)
	if err != nil {
		if !isControlStmt(stmt) {
			s.poison(err)
		}
		return 0, err
	}
	return n, nil
}

// Query parses and executes a SELECT or EXPLAIN/EXPLAIN ANALYZE statement.
func (s *SQL) Query(query string) (*ResultSet, error) {
	parsed, err := Parse(query)
	if err != nil {
		return nil, wrapBadSQL(err)
	}
	stmt := &parsed.Stmt
	// Poisoned transactions replay the root error; EXPLAIN stays available.
	if s.txnErr != nil {
		if stmt.Kind == StmtSelect {
			return nil, s.txnErr
		}
	}
	switch stmt.Kind {
	case StmtSelect:
		rs, err := s.execSelect(stmt.Select)
		if err != nil {
			s.poison(err)
			return nil, err
		}
		return rs, nil
	case StmtExplain:
		return s.execExplain(stmt.Explain)
	default:
		return nil, ErrNotAQuery
	}
}

// ExecScript runs semicolon-separated statements, each independently
// autocommit (or inside a transaction opened by the script). SELECT results
// are computed and discarded. It returns the total affected row count.
func (s *SQL) ExecScript(script string) (uint64, error) {
	toks, err := Lex(script)
	if err != nil {
		return 0, wrapBadSQL(err)
	}
	var total uint64
	pos := 0
	for pos < len(toks) && toks[pos].Kind != TokEOF {
		for pos < len(toks) && toks[pos].Kind == TokSemicolon {
			pos++
		}
		if pos < len(toks) && toks[pos].Kind == TokEOF {
			break
		}
		parsed, err := ParseOne(toks, &pos)
		if err != nil {
			return 0, wrapBadSQL(err)
		}
		stmt := &parsed.Stmt
		for pos < len(toks) && toks[pos].Kind == TokSemicolon {
			pos++
		}
		if !recoversTxn(stmt) {
			if s.txnErr != nil {
				return 0, s.txnErr
			}
		}
		if stmt.Kind == StmtSelect {
			rs, err := s.execSelect(stmt.Select)
			if err != nil {
				s.poison(err)
				return 0, err
			}
			_ = rs
		} else if stmt.Kind == StmtExplain {
			rs, err := s.execExplain(stmt.Explain)
			if err != nil {
				return 0, err
			}
			_ = rs
		} else {
			n, err := s.execStmt(stmt)
			if err != nil {
				if !isControlStmt(stmt) {
					s.poison(err)
				}
				return 0, err
			}
			total += n
		}
	}
	return total, nil
}

func (s *SQL) execStmt(stmt *Stmt) (uint64, error) {
	switch stmt.Kind {
	case StmtCreateTable:
		return s.execCreate(stmt.CreateTable)
	case StmtDropTable:
		return s.execDrop(stmt.DropTable.Name, stmt.DropTable.IfExists)
	case StmtInsert:
		return s.execInsert(stmt.Insert)
	case StmtUpdate:
		return s.execUpdate(stmt.Update)
	case StmtDelete:
		return s.execDelete(stmt.Delete)
	case StmtBegin:
		if err := s.beginTxn(); err != nil {
			return 0, err
		}
		return 0, nil
	case StmtCommit:
		if err := s.commitTxn(); err != nil {
			return 0, err
		}
		return 0, nil
	case StmtRollback:
		if err := s.rollbackTxn(); err != nil {
			return 0, err
		}
		return 0, nil
	case StmtSavepoint:
		t := s.txn
		if t == nil {
			return 0, ErrNoTransaction
		}
		if err := t.Savepoint([]byte(stmt.Savepoint)); err != nil {
			return 0, translateTxnErr(err)
		}
		return 0, nil
	case StmtRollbackTo:
		t := s.txn
		if t == nil {
			return 0, ErrNoTransaction
		}
		if err := t.RollbackTo([]byte(stmt.RollbackTo)); err != nil {
			return 0, translateTxnErr(err)
		}
		// Savepoint recovery heals a poisoned transaction.
		s.txnErr = nil
		return 0, nil
	case StmtReleaseSP:
		t := s.txn
		if t == nil {
			return 0, ErrNoTransaction
		}
		if err := t.ReleaseSavepoint([]byte(stmt.ReleaseSP)); err != nil {
			return 0, translateTxnErr(err)
		}
		return 0, nil
	case StmtCreateIndex:
		return s.execCreateIndex(stmt.CreateIndex)
	case StmtCreateVectorIndex:
		return s.execCreateVectorIndex(stmt.CreateVectorIndex)
	case StmtReindex:
		return s.execReindex(stmt.Reindex.Name)
	case StmtDropIndex:
		return s.execDropIndex(stmt.DropIndex.Name, stmt.DropIndex.IfExists)
	case StmtSelect, StmtExplain:
		return 0, ErrIsQuery
	default:
		return 0, ErrIsQuery
	}
}

// translateTxnErr maps transaction-layer errors onto SQL sentinels.
func translateTxnErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, kv.ErrLockConflict), errors.Is(err, kv.ErrUniqueConflict):
		return ErrLockConflict
	case errors.Is(err, txn.ErrWriteConflict):
		return ErrWriteConflict
	case errors.Is(err, txn.ErrNoSuchSavepoint):
		return ErrNoSuchSavepoint
	case errors.Is(err, txn.ErrDuplicateSavepoint):
		return ErrDuplicateSavepoint
	case errors.Is(err, txn.ErrInternal):
		return ErrInternalError
	default:
		return err
	}
}

// sqlVecErr maps vec package errors onto SQL sentinels.
func sqlVecErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, vec.ErrBadVectorIndex) ||
		errors.Is(err, vec.ErrInvalidMetric) ||
		errors.Is(err, vec.ErrInvalidQuant) {
		return ErrBadVectorIndex
	}
	return translateVecErr(err)
}

// sink buffers writes in the active transaction's batch or in a local
// batch applied atomically when the statement finishes.
type sink struct {
	sql   *SQL
	local *kv.Batch
}

func newSink(s *SQL) *sink {
	if s.txn != nil {
		return &sink{sql: s}
	}
	return &sink{sql: s, local: kv.NewBatch()}
}

func (sk *sink) set(k, v []byte) error {
	if sk.sql.txn != nil {
		if err := sk.sql.txn.Set(k, v); err != nil {
			return translateTxnErr(err)
		}
		return nil
	}
	sk.local.Set(k, v)
	return nil
}

func (sk *sink) delete(k []byte) error {
	if sk.sql.txn != nil {
		if err := sk.sql.txn.Delete(k); err != nil {
			return translateTxnErr(err)
		}
		return nil
	}
	sk.local.Delete(k)
	return nil
}

func (sk *sink) apply() error {
	if sk.local != nil && !sk.local.IsEmpty() {
		if err := sk.sql.db.Apply(sk.local); err != nil {
			return err
		}
	}
	return nil
}

// checkUnique enforces UNIQUE semantics against statement-local prefixes,
// snapshot-visible entries and concurrently pending claims, then claims the
// prefix for the active transaction (or verifies no live peer claims it
// outside a transaction).
func (s *SQL) checkUnique(be *BuiltEntry, ignoreKey []byte, seen map[string]struct{}) error {
	pfx := be.Key[:be.PfxLen]
	if _, ok := seen[string(pfx)]; ok {
		return ErrDuplicateKey
	}
	hits, err := s.sScan(pfx)
	if err != nil {
		return err
	}
	for i := range hits {
		if bytes.Equal(hits[i].Key, be.Key) {
			continue
		}
		if ignoreKey != nil && bytes.Equal(hits[i].Key, ignoreKey) {
			continue
		}
		return ErrDuplicateKey
	}
	if s.txn != nil {
		// RegisterUnique both checks pending peers (ignoring our own claims)
		// and claims the prefix, without needing the txn's internal id.
		if err := s.txn.RegisterUnique(pfx); err != nil {
			return translateTxnErr(err)
		}
	} else {
		if err := s.db.CheckUniquePending(pfx, 0); err != nil {
			return translateTxnErr(err)
		}
	}
	seen[string(pfx)] = struct{}{}
	return nil
}

// findIndexTable locates the table owning globally-named index name.
func (s *SQL) findIndexTable(name string) (string, bool, error) {
	kvs, err := s.sScan([]byte(CatalogPfx))
	if err != nil {
		return "", false, err
	}
	pfx := []byte(CatalogPfx)
	for i := range kvs {
		full := kvs[i].Key
		if !bytes.HasPrefix(full, pfx) {
			continue
		}
		tname := string(full[len(pfx):])
		schema, err := DecodeSchema(tname, kvs[i].Value)
		if err != nil {
			return "", false, err
		}
		for j := range schema.Indexes {
			if schema.Indexes[j].Name == name {
				return tname, true, nil
			}
		}
	}
	return "", false, nil
}

func cloneIndexDef(ix *IndexDef) IndexDef {
	out := IndexDef{
		Name:   ix.Name,
		Cols:   append([]string(nil), ix.Cols...),
		Unique: ix.Unique,
	}
	if ix.Vector != nil {
		vd := *ix.Vector
		out.Vector = &vd
	}
	return out
}

func cloneCols(cols []ColSchema) []ColSchema {
	out := make([]ColSchema, len(cols))
	for i := range cols {
		c := cols[i]
		if c.Default != nil {
			d := c.Default.Clone()
			c.Default = &d
		}
		out[i] = c
	}
	return out
}

func cloneTableSchema(schema *TableSchema) *TableSchema {
	out := &TableSchema{
		Name:    schema.Name,
		Cols:    cloneCols(schema.Cols),
		PKIndex: schema.PKIndex,
		Indexes: make([]IndexDef, len(schema.Indexes)),
	}
	for i := range schema.Indexes {
		out.Indexes[i] = cloneIndexDef(&schema.Indexes[i])
	}
	return out
}

// ---- DDL ----

func (s *SQL) execCreate(ct *CreateTable) (uint64, error) {
	if len(ct.Name) == 0 || strings.IndexByte(ct.Name, '/') >= 0 {
		return 0, ErrBadTableName
	}
	if ct.Name == "sql_catalog" {
		return 0, ErrReservedName
	}
	k, err := CatalogKey(ct.Name)
	if err != nil {
		return 0, err
	}
	// Snapshot-aware existence check: tables created or dropped earlier in
	// the active transaction are visible to CREATE TABLE / IF NOT EXISTS.
	if _, exists, err := s.sGet(k); err != nil {
		return 0, err
	} else if exists {
		if ct.IfNotExists {
			return 0, nil
		}
		return 0, ErrTableExists
	}
	cols := make([]ColSchema, 0, len(ct.Cols))
	pkIndex := -1
	for i := range ct.Cols {
		c := &ct.Cols[i]
		if c.PK {
			if pkIndex >= 0 {
				return 0, ErrMultiPrimaryKey
			}
			pkIndex = len(cols)
		}
		if c.CType == ColTypeVector && c.PK {
			return 0, ErrVectorPrimaryKey
		}
		if c.CType == ColTypeVector && c.Default != nil && c.Default.Kind != LiteralNull {
			return 0, ErrVectorDefault
		}
		if c.Default != nil {
			dv := ValueFromLiteral(c.Default)
			if err := checkStorable(c.CType, &dv); err != nil {
				return 0, err
			}
			if dv.IsNull() && c.NotNull {
				return 0, ErrNotNullViolation
			}
		}
		for j := range cols {
			if cols[j].Name == c.Name {
				return 0, ErrDuplicateColumn
			}
		}
		var def *Value
		if c.Default != nil {
			dv := ValueFromLiteral(c.Default)
			def = &dv
		}
		cols = append(cols, ColSchema{
			Name:    c.Name,
			CType:   c.CType,
			VecDims: c.VecDims,
			NotNull: c.NotNull,
			PK:      c.PK,
			Default: def,
		})
	}
	if pkIndex < 0 {
		return 0, ErrNoPrimaryKey
	}
	for i := range cols {
		if cols[i].CType == ColTypeVector && cols[i].PK {
			return 0, ErrVectorPrimaryKey
		}
	}
	schema := &TableSchema{
		Name:    ct.Name,
		Cols:    cols,
		PKIndex: pkIndex,
		Indexes: []IndexDef{},
	}
	enc, err := EncodeSchema(schema)
	if err != nil {
		return 0, err
	}
	sk := newSink(s)
	if err := sk.set(k, enc); err != nil {
		return 0, err
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return 0, nil
}

func (s *SQL) fenceTableRows(table string) error {
	if s.txn == nil {
		return nil
	}
	pfx, err := RowPrefix(table)
	if err != nil {
		return err
	}
	if err := s.txn.FenceRows([]byte(table), pfx); err != nil {
		return translateTxnErr(err)
	}
	return nil
}

func (s *SQL) execDrop(name string, ifExists bool) (uint64, error) {
	schema, err := s.loadSchema(name)
	if err != nil {
		if errors.Is(err, ErrTableNotFound) && ifExists {
			return 0, nil
		}
		return 0, err
	}
	if err := s.fenceTableRows(name); err != nil {
		return 0, err
	}
	sk := newSink(s)
	ck, err := CatalogKey(name)
	if err != nil {
		return 0, err
	}
	if err := sk.delete(ck); err != nil {
		return 0, err
	}
	pfx, err := RowPrefix(name)
	if err != nil {
		return 0, err
	}
	rows, err := s.sScan(pfx)
	if err != nil {
		return 0, err
	}
	var n uint64
	for i := range rows {
		if err := sk.delete(rows[i].Key); err != nil {
			return 0, err
		}
		n++
	}
	if len(schema.Indexes) > 0 {
		xpfx, err := IndexRowPrefix(name)
		if err != nil {
			return 0, err
		}
		xrows, err := s.sScan(xpfx)
		if err != nil {
			return 0, err
		}
		for i := range xrows {
			if err := sk.delete(xrows[i].Key); err != nil {
				return 0, err
			}
		}
		for i := range schema.Indexes {
			ix := &schema.Indexes[i]
			if ix.Vector == nil {
				continue
			}
			vfam := vec.PostingFamily(name, ix.Name)
			vstale, err := s.sScan(vfam)
			if err != nil {
				return 0, err
			}
			for j := range vstale {
				if err := sk.delete(vstale[j].Key); err != nil {
					return 0, err
				}
			}
			ckc := vec.CentroidsKey(name, ix.Name)
			if err := sk.delete(ckc); err != nil {
				return 0, err
			}
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return n, nil
}

func (s *SQL) execCreateIndex(ci *CreateIndex) (uint64, error) {
	if owner, found, err := s.findIndexTable(ci.Name); err != nil {
		return 0, err
	} else if found {
		_ = owner
		if ci.IfNotExists {
			return 0, nil
		}
		return 0, ErrIndexExists
	}
	schema, err := s.loadSchema(ci.Table)
	if err != nil {
		return 0, err
	}
	if err := s.fenceTableRows(ci.Table); err != nil {
		return 0, err
	}
	for _, c := range ci.Cols {
		if _, ok := schema.ColIndex(c); !ok {
			return 0, ErrNoSuchColumn
		}
	}
	for _, c := range ci.Cols {
		ti, _ := schema.ColIndex(c)
		if schema.Cols[ti].CType == ColTypeVector {
			return 0, ErrVectorPlainIndex
		}
	}
	def := IndexDef{
		Name:   ci.Name,
		Cols:   append([]string(nil), ci.Cols...),
		Unique: ci.Unique,
	}
	rows, err := s.scanTable(schema, nil, nil)
	if err != nil {
		return 0, err
	}
	seen := make(map[string]struct{})
	entries := make([]BuiltEntry, 0)
	for i := range rows {
		row, err := scopeRow(&rows[i], len(schema.Cols))
		if err != nil {
			return 0, err
		}
		be, err := BuildIndexEntry(ci.Table, schema, &def, row)
		if err != nil {
			return 0, err
		}
		if be == nil {
			continue
		}
		if def.Unique {
			if err := s.checkUnique(be, nil, seen); err != nil {
				return 0, err
			}
		}
		entries = append(entries, *be)
	}
	newschema := cloneTableSchema(schema)
	newschema.Indexes = append(newschema.Indexes, def)
	ck, err := CatalogKey(schema.Name)
	if err != nil {
		return 0, err
	}
	enc, err := EncodeSchema(newschema)
	if err != nil {
		return 0, err
	}
	sk := newSink(s)
	if err := sk.set(ck, enc); err != nil {
		return 0, err
	}
	for i := range entries {
		if err := sk.set(entries[i].Key, entries[i].RowKey); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return 0, nil
}

func (s *SQL) execCreateVectorIndex(ci *CreateVectorIndex) (uint64, error) {
	if len(ci.Name) == 0 || strings.IndexByte(ci.Name, '/') >= 0 {
		return 0, ErrBadIndexName
	}
	if owner, found, err := s.findIndexTable(ci.Name); err != nil {
		return 0, err
	} else if found {
		_ = owner
		if ci.IfNotExists {
			return 0, nil
		}
		return 0, ErrIndexExists
	}
	schema, err := s.loadSchema(ci.Table)
	if err != nil {
		return 0, err
	}
	ti, ok := schema.ColIndex(ci.Col)
	if !ok {
		return 0, ErrNoSuchColumn
	}
	cs := &schema.Cols[ti]
	if cs.CType != ColTypeVector {
		return 0, ErrTypeMismatch
	}
	if ci.Lists == 0 || ci.Lists > vec.MaxLists {
		return 0, ErrBadVectorIndex
	}
	if ci.NProbe == 0 || ci.NProbe > ci.Lists {
		return 0, ErrBadVectorIndex
	}
	vd := VectorDef{
		Lists:  ci.Lists,
		NProbe: ci.NProbe,
		Metric: ci.Metric,
		Quant:  ci.Quant,
	}
	built, err := s.trainVectorIndex(schema, ci.Name, ci.Col, vd)
	if err != nil {
		return 0, err
	}
	newschema := cloneTableSchema(schema)
	vdCopy := vd
	newschema.Indexes = append(newschema.Indexes, IndexDef{
		Name:   ci.Name,
		Cols:   []string{ci.Col},
		Unique: false,
		Vector: &vdCopy,
	})
	ck, err := CatalogKey(schema.Name)
	if err != nil {
		return 0, err
	}
	enc, err := EncodeSchema(newschema)
	if err != nil {
		return 0, err
	}
	ckc := vec.CentroidsKey(schema.Name, ci.Name)
	sk := newSink(s)
	if err := sk.set(ck, enc); err != nil {
		return 0, err
	}
	if err := sk.set(ckc, built.image); err != nil {
		return 0, err
	}
	for i := range built.postings {
		if err := sk.set(built.postings[i].key, built.postings[i].rowkey); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return 0, nil
}

type vectorPosting struct {
	key    []byte
	rowkey []byte
}

type builtVectorIndex struct {
	image    []byte
	postings []vectorPosting
}

// trainVectorIndex trains IVF centroids over current rows and builds all
// postings for name/col with parameter set vd.
func (s *SQL) trainVectorIndex(schema *TableSchema, name, col string, vd VectorDef) (*builtVectorIndex, error) {
	ti, ok := schema.ColIndex(col)
	if !ok {
		return nil, ErrNoSuchColumn
	}
	cs := &schema.Cols[ti]
	if cs.CType != ColTypeVector {
		return nil, ErrTypeMismatch
	}
	if err := s.fenceTableRows(schema.Name); err != nil {
		return nil, err
	}
	rows, err := s.scanTable(schema, nil, nil)
	if err != nil {
		return nil, err
	}
	vecs := make([][]byte, 0, len(rows))
	for i := range rows {
		row, err := scopeRow(&rows[i], len(schema.Cols))
		if err != nil {
			return nil, err
		}
		v := row[ti]
		if v.Kind == ValueNull {
			continue
		}
		if v.Kind != ValueVec {
			return nil, ErrCorruption
		}
		d, err := vec.Decode(v.Vec)
		if err != nil {
			return nil, sqlVecErr(err)
		}
		if d.Dims != cs.VecDims {
			return nil, ErrCorruption
		}
		vecs = append(vecs, bytes.Clone(v.Vec))
	}
	cents, err := vec.Train(vd.Metric, cs.VecDims, vecs, vd.Lists)
	if err != nil {
		return nil, sqlVecErr(err)
	}
	defTmp := &IndexDef{
		Name:   name,
		Cols:   []string{col},
		Unique: false,
		Vector: &vd,
	}
	image, err := vec.EncodeCentroids(cs.VecDims, cents, vd.Quant)
	if err != nil {
		return nil, sqlVecErr(err)
	}
	// Queries and later maintenance load centroids through the stored image.
	// Assign backfill with those decoded centroids too so SQ8 rounding cannot
	// put a row in a different list at CREATE than at INSERT/UPDATE/DELETE.
	effectiveCents, err := vec.DecodeCentroids(image, cs.VecDims, vd.Lists, vd.Quant)
	if err != nil {
		return nil, sqlVecErr(err)
	}
	postings := make([]vectorPosting, 0, len(rows))
	for i := range rows {
		row, err := scopeRow(&rows[i], len(schema.Cols))
		if err != nil {
			return nil, err
		}
		vp, err := buildVectorPosting(schema, defTmp, effectiveCents, row)
		if err != nil {
			return nil, err
		}
		postings = append(postings, vp)
	}
	return &builtVectorIndex{image: image, postings: postings}, nil
}

func (s *SQL) execReindex(name string) (uint64, error) {
	tname, found, err := s.findIndexTable(name)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, ErrNoSuchIndex
	}
	schema, err := s.loadSchema(tname)
	if err != nil {
		return 0, err
	}
	var vd *VectorDef
	var col string
	var colSet bool
	for i := range schema.Indexes {
		def := &schema.Indexes[i]
		if def.Name != name {
			continue
		}
		v := def.Vector
		if v == nil {
			return 0, ErrNotAVectorIndex
		}
		vd = v
		if len(def.Cols) > 0 {
			col = def.Cols[0]
			colSet = true
		}
	}
	if vd == nil {
		return 0, ErrNoSuchIndex
	}
	if !colSet {
		return 0, ErrCorruption
	}
	built, err := s.trainVectorIndex(schema, name, col, *vd)
	if err != nil {
		return 0, err
	}
	sk := newSink(s)
	vfam := vec.PostingFamily(tname, name)
	stale, err := s.sScan(vfam)
	if err != nil {
		return 0, err
	}
	for i := range stale {
		if err := sk.delete(stale[i].Key); err != nil {
			return 0, err
		}
	}
	ckc := vec.CentroidsKey(tname, name)
	if err := sk.set(ckc, built.image); err != nil {
		return 0, err
	}
	for i := range built.postings {
		if err := sk.set(built.postings[i].key, built.postings[i].rowkey); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return 0, nil
}

func (s *SQL) execDropIndex(name string, ifExists bool) (uint64, error) {
	tname, found, err := s.findIndexTable(name)
	if err != nil {
		return 0, err
	}
	if !found {
		if ifExists {
			return 0, nil
		}
		return 0, ErrNoSuchIndex
	}
	schema, err := s.loadSchema(tname)
	if err != nil {
		return 0, err
	}
	if err := s.fenceTableRows(tname); err != nil {
		return 0, err
	}
	keep := make([]IndexDef, 0, len(schema.Indexes))
	foundDef := false
	droppedVector := false
	for i := range schema.Indexes {
		ix := &schema.Indexes[i]
		if ix.Name == name {
			foundDef = true
			droppedVector = ix.Vector != nil
			continue
		}
		keep = append(keep, cloneIndexDef(ix))
	}
	if !foundDef {
		return 0, ErrNoSuchIndex
	}
	newschema := cloneTableSchema(schema)
	newschema.Indexes = keep
	ck, err := CatalogKey(tname)
	if err != nil {
		return 0, err
	}
	enc, err := EncodeSchema(newschema)
	if err != nil {
		return 0, err
	}
	sk := newSink(s)
	if err := sk.set(ck, enc); err != nil {
		return 0, err
	}
	xpfx := []byte(IndexPfx + tname + "/" + name + "/")
	stale, err := s.sScan(xpfx)
	if err != nil {
		return 0, err
	}
	for i := range stale {
		if err := sk.delete(stale[i].Key); err != nil {
			return 0, err
		}
	}
	if droppedVector {
		vfam := vec.PostingFamily(tname, name)
		vstale, err := s.sScan(vfam)
		if err != nil {
			return 0, err
		}
		for i := range vstale {
			if err := sk.delete(vstale[i].Key); err != nil {
				return 0, err
			}
		}
		ckc := vec.CentroidsKey(tname, name)
		if err := sk.delete(ckc); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return 0, nil
}

// loadSchema reads and decodes a table's catalog schema. In a transaction it
// notes the committed catalog bytes for commit-time schema conflict checks and
// reads through the transaction overlay.
func (s *SQL) loadSchema(table string) (*TableSchema, error) {
	if table == "sql_catalog" || table == "sql_indexes" {
		return nil, ErrTableNotFound
	}
	k, err := CatalogKey(table)
	if err != nil {
		return nil, err
	}
	if s.txn != nil {
		var committed []byte
		v, err := s.db.Get(k)
		if err != nil {
			if !errors.Is(err, kv.ErrNotFound) {
				return nil, err
			}
		} else {
			committed = v
		}
		if err := s.txn.NoteSchema([]byte(table), k, committed); err != nil {
			return nil, translateTxnErr(err)
		}
	}
	v, ok, err := s.sGet(k)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrTableNotFound
	}
	return DecodeSchema(table, v)
}

// ---- DML ----

func (s *SQL) insertTargets(schema *TableSchema, cols []string, hasCols bool) ([]int, error) {
	if hasCols {
		out := make([]int, len(cols))
		for i, c := range cols {
			ti, ok := schema.ColIndex(c)
			if !ok {
				return nil, ErrNoSuchColumn
			}
			out[i] = ti
		}
		for a := 0; a < len(out); a++ {
			for b := a + 1; b < len(out); b++ {
				if out[a] == out[b] {
					return nil, ErrDuplicateColumn
				}
			}
		}
		return out, nil
	}
	out := make([]int, len(schema.Cols))
	for i := range out {
		out[i] = i
	}
	return out, nil
}

func checkStorable(ctype ColType, v *Value) error {
	switch v.Kind {
	case ValueNull:
		return nil
	case ValueInteger:
		if ctype != ColTypeInteger && ctype != ColTypeReal {
			return ErrTypeMismatch
		}
	case ValueReal:
		if ctype != ColTypeReal {
			return ErrTypeMismatch
		}
	case ValueText:
		// Text is also the literal form for vectors; parsing happens in
		// coerceForStore.
		if ctype != ColTypeText && ctype != ColTypeVector {
			return ErrTypeMismatch
		}
	case ValueBlob:
		if ctype != ColTypeBlob {
			return ErrTypeMismatch
		}
	case ValueVec:
		if ctype != ColTypeVector {
			return ErrTypeMismatch
		}
	default:
		return ErrTypeMismatch
	}
	return nil
}

func coerceForStore(cs *ColSchema, v *Value) (Value, error) {
	if err := checkStorable(cs.CType, v); err != nil {
		return Value{}, err
	}
	if v.Kind == ValueReal {
		if math.IsNaN(v.Real) || math.IsInf(v.Real, 0) {
			return Value{}, ErrNonFinite
		}
	}
	if v.Kind == ValueInteger && cs.CType == ColTypeReal {
		return Value{Kind: ValueReal, Real: float64(v.Integer)}, nil
	}
	if cs.CType == ColTypeVector {
		if v.Kind == ValueText {
			dims := cs.VecDims
			enc, err := vec.ParseText(string(v.Text), &dims)
			if err != nil {
				return Value{}, sqlVecErr(err)
			}
			return Value{Kind: ValueVec, Vec: enc}, nil
		}
		if v.Kind == ValueVec {
			d, err := vec.Decode(v.Vec)
			if err != nil {
				return Value{}, sqlVecErr(err)
			}
			if d.Dims != cs.VecDims {
				return Value{}, ErrDimensionMismatch
			}
			return v.Clone(), nil
		}
	}
	return v.Clone(), nil
}

func buildRowFromValues(schema *TableSchema, targets []int, vals []Value) ([]Value, error) {
	if len(targets) != len(vals) {
		return nil, ErrColumnCountMismatch
	}
	row := make([]Value, len(schema.Cols))
	filled := make([]bool, len(schema.Cols))
	for i, ti := range targets {
		if ti < 0 || ti >= len(schema.Cols) {
			return nil, ErrCorruption
		}
		cs := &schema.Cols[ti]
		cv, err := coerceForStore(cs, &vals[i])
		if err != nil {
			return nil, err
		}
		if cv.IsNull() && cs.NotNull {
			return nil, ErrNotNullViolation
		}
		row[ti] = cv
		filled[ti] = true
	}
	for i := range schema.Cols {
		if filled[i] {
			continue
		}
		cs := &schema.Cols[i]
		if cs.Default != nil {
			row[i] = cs.Default.Clone()
			if row[i].IsNull() && cs.NotNull {
				return nil, ErrNotNullViolation
			}
		} else if cs.NotNull {
			return nil, ErrNotNullViolation
		} else {
			row[i] = Value{}
		}
		filled[i] = true
	}
	return row, nil
}

type vecCent struct {
	def   *IndexDef
	cents [][]float32
}

func (s *SQL) loadVectorDefs(schema *TableSchema) ([]vecCent, error) {
	out := make([]vecCent, 0)
	for i := range schema.Indexes {
		def := &schema.Indexes[i]
		if def.Vector == nil {
			continue
		}
		cents, err := s.loadVectorCentroids(schema, def)
		if err != nil {
			return nil, err
		}
		out = append(out, vecCent{def: def, cents: cents})
	}
	return out, nil
}

func (s *SQL) execInsert(ins *Insert) (uint64, error) {
	schema, err := s.loadSchema(ins.Table)
	if err != nil {
		return 0, err
	}
	if s.txn != nil {
		if err := s.txn.NoteRowWrite([]byte(ins.Table)); err != nil {
			return 0, translateTxnErr(err)
		}
	}
	targets, err := s.insertTargets(schema, ins.Cols, ins.Cols != nil)
	if err != nil {
		return 0, err
	}
	rows := make([][]Value, 0)
	if ins.Select != nil {
		rs, err := s.execSelect(ins.Select)
		if err != nil {
			return 0, err
		}
		for i := range rs.Rows {
			srow := rs.Rows[i]
			if len(srow) != len(targets) {
				return 0, ErrColumnCountMismatch
			}
			row, err := buildRowFromValues(schema, targets, srow)
			if err != nil {
				return 0, err
			}
			rows = append(rows, row)
		}
	} else {
		var empty Scope
		for _, vrow := range ins.Rows {
			if len(vrow) != len(targets) {
				return 0, ErrColumnCountMismatch
			}
			evaled := make([]Value, 0, len(vrow))
			for _, e := range vrow {
				v, err := EvalExpr(e, &empty)
				if err != nil {
					return 0, err
				}
				evaled = append(evaled, v)
			}
			row, err := buildRowFromValues(schema, targets, evaled)
			if err != nil {
				return 0, err
			}
			rows = append(rows, row)
		}
	}
	// Primary keys: against the DB (snapshot-aware) and within the statement.
	pks := make([][]byte, 0, len(rows))
	for i := range rows {
		row := rows[i]
		kk, err := RowKey(ins.Table, &row[schema.PKIndex])
		if err != nil {
			return 0, err
		}
		if _, ok, err := s.sGet(kk); err != nil {
			return 0, err
		} else if ok {
			return 0, ErrDuplicateKey
		}
		for j := range pks {
			if bytes.Equal(pks[j], kk) {
				return 0, ErrDuplicateKey
			}
		}
		pks = append(pks, kk)
	}
	// Secondary-index entries and vector postings.
	idxSeen := make(map[string]struct{})
	idxWrites := make([]BuiltEntry, 0)
	vecCents, err := s.loadVectorDefs(schema)
	if err != nil {
		return 0, err
	}
	vecWrites := make([]vectorPosting, 0)
	for i := range rows {
		row := rows[i]
		for j := range schema.Indexes {
			def := &schema.Indexes[j]
			if def.Vector != nil {
				continue
			}
			be, err := BuildIndexEntry(ins.Table, schema, def, row)
			if err != nil {
				return 0, err
			}
			if be == nil {
				continue
			}
			if def.Unique {
				if err := s.checkUnique(be, nil, idxSeen); err != nil {
					return 0, err
				}
			}
			idxWrites = append(idxWrites, *be)
		}
		for j := range vecCents {
			vp, err := buildVectorPosting(schema, vecCents[j].def, vecCents[j].cents, row)
			if err != nil {
				return 0, err
			}
			vecWrites = append(vecWrites, vp)
		}
	}
	sk := newSink(s)
	for i := range rows {
		row := rows[i]
		vb := make([]byte, 0, 16+len(row)*9)
		vb = kv.AppendUvarint(vb, uint64(len(row)))
		for j := range row {
			vb, err = EncodeValue(vb, &row[j])
			if err != nil {
				return 0, err
			}
		}
		if err := sk.set(pks[i], vb); err != nil {
			return 0, err
		}
	}
	for i := range idxWrites {
		if err := sk.set(idxWrites[i].Key, idxWrites[i].RowKey); err != nil {
			return 0, err
		}
	}
	for i := range vecWrites {
		if err := sk.set(vecWrites[i].key, vecWrites[i].rowkey); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return uint64(len(rows)), nil
}

type updateOp struct {
	oldPK  Value
	newPK  Value
	row    []Value
	oldRow []Value
}

func (s *SQL) execUpdate(u *Update) (uint64, error) {
	schema, err := s.loadSchema(u.Table)
	if err != nil {
		return 0, err
	}
	if s.txn != nil {
		if err := s.txn.NoteRowWrite([]byte(u.Table)); err != nil {
			return 0, translateTxnErr(err)
		}
	}
	alias := u.Table
	if u.Alias != nil {
		alias = *u.Alias
	}
	rows, err := s.scanTable(schema, nil, nil)
	if err != nil {
		return 0, err
	}
	setTargets := make([]int, len(u.Sets))
	for i := range u.Sets {
		ti, ok := schema.ColIndex(u.Sets[i].Col)
		if !ok {
			return 0, ErrNoSuchColumn
		}
		setTargets[i] = ti
	}
	ops := make([]updateOp, 0)
	for ri := range rows {
		scope := &rows[ri]
		if alias != u.Table {
			RescopeAlias(scope, alias)
		}
		if u.WhereClause != nil {
			ok, err := EvalWhere(u.WhereClause, scope)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
		}
		if len(scope.Bindings) != len(schema.Cols) {
			return 0, ErrCorruption
		}
		newRow := make([]Value, len(schema.Cols))
		for i := range schema.Cols {
			newRow[i] = scope.Bindings[i].Val.Clone()
		}
		for si := range u.Sets {
			ti := setTargets[si]
			cs := &schema.Cols[ti]
			v, err := EvalExpr(u.Sets[si].E, scope)
			if err != nil {
				return 0, err
			}
			cv, err := coerceForStore(cs, &v)
			if err != nil {
				return 0, err
			}
			if cv.IsNull() && cs.NotNull {
				return 0, ErrNotNullViolation
			}
			newRow[ti] = cv
		}
		oldPK := scope.Bindings[schema.PKIndex].Val.Clone()
		newPK := newRow[schema.PKIndex].Clone()
		oldRow := make([]Value, len(schema.Cols))
		for i := range schema.Cols {
			oldRow[i] = scope.Bindings[i].Val.Clone()
		}
		ops = append(ops, updateOp{
			oldPK:  oldPK,
			newPK:  newPK,
			row:    newRow,
			oldRow: oldRow,
		})
	}
	if len(ops) == 0 {
		return 0, nil
	}
	idxSeen := make(map[string]struct{})
	idxDels := make([]BuiltEntry, 0)
	idxSets := make([]BuiltEntry, 0)
	vecCents, err := s.loadVectorDefs(schema)
	if err != nil {
		return 0, err
	}
	vecDels := make([]vectorPosting, 0)
	vecSets := make([]vectorPosting, 0)
	for oi := range ops {
		op := &ops[oi]
		for di := range schema.Indexes {
			def := &schema.Indexes[di]
			if def.Vector != nil {
				continue
			}
			obe, err := BuildIndexEntry(u.Table, schema, def, op.oldRow)
			if err != nil {
				return 0, err
			}
			nbe, err := BuildIndexEntry(u.Table, schema, def, op.row)
			if err != nil {
				return 0, err
			}
			if obe != nil && nbe != nil && bytes.Equal(obe.Key, nbe.Key) {
				continue
			}
			if nbe != nil {
				if def.Unique {
					var ignore []byte
					if obe != nil {
						ignore = obe.Key
					}
					if err := s.checkUnique(nbe, ignore, idxSeen); err != nil {
						return 0, err
					}
				}
				idxSets = append(idxSets, *nbe)
			}
			if obe != nil {
				idxDels = append(idxDels, *obe)
			}
		}
		for vi := range vecCents {
			opOld, err := buildVectorPosting(schema, vecCents[vi].def, vecCents[vi].cents, op.oldRow)
			if err != nil {
				return 0, err
			}
			opNew, err := buildVectorPosting(schema, vecCents[vi].def, vecCents[vi].cents, op.row)
			if err != nil {
				return 0, err
			}
			if bytes.Equal(opOld.key, opNew.key) {
				continue
			}
			vecSets = append(vecSets, opNew)
			vecDels = append(vecDels, opOld)
		}
	}
	sk := newSink(s)
	for oi := range ops {
		op := &ops[oi]
		oldK, err := RowKey(u.Table, &op.oldPK)
		if err != nil {
			return 0, err
		}
		newK, err := RowKey(u.Table, &op.newPK)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(oldK, newK) {
			if _, ok, err := s.sGet(newK); err != nil {
				return 0, err
			} else if ok {
				return 0, ErrDuplicateKey
			}
			for oj := range ops {
				if oj == oi {
					continue
				}
				op2 := &ops[oj]
				k2, err := RowKey(u.Table, &op2.newPK)
				if err != nil {
					return 0, err
				}
				if bytes.Equal(newK, k2) {
					return 0, ErrDuplicateKey
				}
				s2, err := RowKey(u.Table, &op2.oldPK)
				if err != nil {
					return 0, err
				}
				if bytes.Equal(newK, s2) {
					return 0, ErrDuplicateKey
				}
			}
			if err := sk.delete(oldK); err != nil {
				return 0, err
			}
		}
		vb := make([]byte, 0, 16+len(op.row)*9)
		vb = kv.AppendUvarint(vb, uint64(len(op.row)))
		for j := range op.row {
			vb, err = EncodeValue(vb, &op.row[j])
			if err != nil {
				return 0, err
			}
		}
		if err := sk.set(newK, vb); err != nil {
			return 0, err
		}
	}
	for i := range idxDels {
		if err := sk.delete(idxDels[i].Key); err != nil {
			return 0, err
		}
	}
	for i := range idxSets {
		if err := sk.set(idxSets[i].Key, idxSets[i].RowKey); err != nil {
			return 0, err
		}
	}
	for i := range vecDels {
		if err := sk.delete(vecDels[i].key); err != nil {
			return 0, err
		}
	}
	for i := range vecSets {
		if err := sk.set(vecSets[i].key, vecSets[i].rowkey); err != nil {
			return 0, err
		}
	}
	if err := sk.apply(); err != nil {
		return 0, err
	}
	return uint64(len(ops)), nil
}

func (s *SQL) execDelete(d *Delete) (uint64, error) {
	schema, err := s.loadSchema(d.Table)
	if err != nil {
		return 0, err
	}
	if s.txn != nil {
		if err := s.txn.NoteRowWrite([]byte(d.Table)); err != nil {
			return 0, translateTxnErr(err)
		}
	}
	alias := d.Table
	if d.Alias != nil {
		alias = *d.Alias
	}
	rows, err := s.scanTable(schema, nil, nil)
	if err != nil {
		return 0, err
	}
	sk := newSink(s)
	vecCents, err := s.loadVectorDefs(schema)
	if err != nil {
		return 0, err
	}
	var n uint64
	for ri := range rows {
		scope := &rows[ri]
		if alias != d.Table {
			RescopeAlias(scope, alias)
		}
		if d.WhereClause != nil {
			ok, err := EvalWhere(d.WhereClause, scope)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
		}
		if schema.PKIndex < 0 || schema.PKIndex >= len(scope.Bindings) {
			return 0, ErrCorruption
		}
		pk := scope.Bindings[schema.PKIndex].Val.Clone()
		kk, err := RowKey(d.Table, &pk)
		if err != nil {
			return 0, err
		}
		if err := sk.delete(kk); err != nil {
			return 0, err
		}
		if len(schema.Indexes) > 0 {
			if len(scope.Bindings) != len(schema.Cols) {
				return 0, ErrCorruption
			}
			tmp := make([]Value, len(schema.Cols))
			for bi := range scope.Bindings {
				tmp[bi] = scope.Bindings[bi].Val
			}
			for di := range schema.Indexes {
				def := &schema.Indexes[di]
				if def.Vector != nil {
					continue
				}
				be, err := BuildIndexEntry(d.Table, schema, def, tmp)
				if err != nil {
					return 0, err
				}
				if be != nil {
					if err := sk.delete(be.Key); err != nil {
						return 0, err
					}
				}
			}
			for vi := range vecCents {
				vp, err := buildVectorPosting(schema, vecCents[vi].def, vecCents[vi].cents, tmp)
				if err != nil {
					return 0, err
				}
				if err := sk.delete(vp.key); err != nil {
					return 0, err
				}
			}
		}
		n++
	}
	if n > 0 {
		if err := sk.apply(); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// ---- SELECT ----

type boundTable struct {
	alias    string
	schema   *TableSchema
	viewCols []string
	rows     []Scope
}

type indexUse struct {
	defIndex int
	nprefix  int
	prefix   []Value
}

type vectorUse struct {
	defIndex int
	query    []byte
}

type fromCol struct {
	table string
	name  string
}

type expItem struct {
	e       *Expr
	alias   *string
	fromCol *fromCol
}

type workRow struct {
	scope Scope
	vals  []Value
	order []Value
}

type orderKey struct {
	isOutput  bool
	output    int
	scopeExpr *Expr
}

type orderCtx struct {
	keys  []orderKey
	descs []bool
}

type workOut struct {
	names      []string
	rows       []workRow
	agg        bool
	orderKeys  []orderKey
	orderDescs []bool
}

type aliasDef struct {
	name        string
	passthrough *fromCol
	expr        *Expr
}

var catalogViewCols = []string{"name", "sql"}

var indexesViewCols = []string{
	"name", "tbl", "is_unique", "cols", "kind",
	"vmetric", "vlists", "vnprobe", "vquant",
}

func (s *SQL) execSelect(sel *Select) (*ResultSet, error) {
	tables := make([]boundTable, 0, len(sel.From))
	for ti := range sel.From {
		tr := &sel.From[ti]
		seekOK := len(sel.From) == 1 && ti == 0 && len(tr.Joins) == 0
		var where *Expr
		var vsel *Select
		if seekOK {
			where = sel.WhereClause
			vsel = sel
		}
		if err := s.bindTable(tr, &tables, where, vsel); err != nil {
			return nil, err
		}
	}
	rows, err := s.buildRows(sel, &tables)
	if err != nil {
		return nil, err
	}
	out, err := s.project(sel, &tables, rows)
	if err != nil {
		return nil, err
	}
	return s.finish(sel, out)
}

func (s *SQL) bindTable(tr *TableRef, tables *[]boundTable, whereClause *Expr, vsel *Select) error {
	newAlias := tr.Table
	if tr.Alias != nil {
		newAlias = *tr.Alias
	}
	for i := range *tables {
		if (*tables)[i].alias == newAlias {
			return ErrDuplicateAlias
		}
	}
	if tr.Table == "sql_catalog" {
		if len(tr.Joins) > 0 {
			return ErrUnsupportedJoin
		}
		rows, err := s.catalogRows(newAlias)
		if err != nil {
			return err
		}
		*tables = append(*tables, boundTable{
			alias:    newAlias,
			viewCols: catalogViewCols,
			rows:     rows,
		})
		return nil
	}
	if tr.Table == "sql_indexes" {
		if len(tr.Joins) > 0 {
			return ErrUnsupportedJoin
		}
		rows, err := s.indexViewRows(newAlias)
		if err != nil {
			return err
		}
		*tables = append(*tables, boundTable{
			alias:    newAlias,
			viewCols: indexesViewCols,
			rows:     rows,
		})
		return nil
	}
	schema, err := s.loadSchema(tr.Table)
	if err != nil {
		return err
	}
	var use *indexUse
	if whereClause != nil {
		alias := tr.Table
		if tr.Alias != nil {
			alias = *tr.Alias
		}
		use, err = s.planTableUse(schema, alias, whereClause)
		if err != nil {
			return err
		}
	}
	var vuse *vectorUse
	if use == nil && vsel != nil {
		alias := tr.Table
		if tr.Alias != nil {
			alias = *tr.Alias
		}
		vuse, err = s.planVectorUse(schema, alias, vsel)
		if err != nil {
			return err
		}
	}
	rows, err := s.scanTable(schema, use, vuse)
	if err != nil {
		return err
	}
	for ri := range rows {
		for bi := range rows[ri].Bindings {
			rows[ri].Bindings[bi].Table = newAlias
		}
	}
	for ji := range tr.Joins {
		j := &tr.Joins[ji]
		jalias := j.Table
		if j.Alias != nil {
			jalias = *j.Alias
		}
		if jalias == newAlias {
			return ErrDuplicateAlias
		}
		for i := range *tables {
			if (*tables)[i].alias == jalias {
				return ErrDuplicateAlias
			}
		}
		if j.Table == "sql_catalog" || j.Table == "sql_indexes" {
			return ErrUnsupportedJoin
		}
		jschema, err := s.loadSchema(j.Table)
		if err != nil {
			return err
		}
		jrows, err := s.scanTable(jschema, nil, nil)
		if err != nil {
			return err
		}
		for ri := range jrows {
			for bi := range jrows[ri].Bindings {
				jrows[ri].Bindings[bi].Table = jalias
			}
		}
		combined := make([]Scope, 0)
		for li := range rows {
			for ri := range jrows {
				m := MergeScopes(&rows[li], &jrows[ri])
				ok, err := EvalWhere(j.On, &m)
				if err != nil {
					return err
				}
				if ok {
					combined = append(combined, m)
				}
			}
		}
		rows = combined
	}
	*tables = append(*tables, boundTable{
		alias:  newAlias,
		schema: schema,
		rows:   rows,
	})
	return nil
}

func appendTextBinding(bindings *[]Binding, table, col string, text string) {
	*bindings = append(*bindings, Binding{
		Table: table,
		Col:   col,
		Val:   Value{Kind: ValueText, Text: []byte(text)},
	})
}

func appendIntBinding(bindings *[]Binding, table, col string, v int64) {
	*bindings = append(*bindings, Binding{
		Table: table,
		Col:   col,
		Val:   Value{Kind: ValueInteger, Integer: v},
	})
}

func appendNullBinding(bindings *[]Binding, table, col string) {
	*bindings = append(*bindings, Binding{
		Table: table,
		Col:   col,
		Val:   Value{},
	})
}

func (s *SQL) catalogRows(alias string) ([]Scope, error) {
	kvs, err := s.sScan([]byte(CatalogPfx))
	if err != nil {
		return nil, err
	}
	pfx := []byte(CatalogPfx)
	out := make([]Scope, 0, len(kvs))
	for i := range kvs {
		full := kvs[i].Key
		if !bytes.HasPrefix(full, pfx) {
			continue
		}
		tname := string(full[len(pfx):])
		schema, err := DecodeSchema(tname, kvs[i].Value)
		if err != nil {
			continue
		}
		sqlText, err := renderCreate(schema)
		if err != nil {
			return nil, err
		}
		blist := make([]Binding, 0, 2)
		appendTextBinding(&blist, alias, "name", tname)
		appendTextBinding(&blist, alias, "sql", sqlText)
		out = append(out, Scope{Bindings: blist})
	}
	return out, nil
}

func (s *SQL) indexViewRows(alias string) ([]Scope, error) {
	kvs, err := s.sScan([]byte(CatalogPfx))
	if err != nil {
		return nil, err
	}
	pfx := []byte(CatalogPfx)
	out := make([]Scope, 0)
	for i := range kvs {
		full := kvs[i].Key
		if !bytes.HasPrefix(full, pfx) {
			continue
		}
		tname := string(full[len(pfx):])
		schema, err := DecodeSchema(tname, kvs[i].Value)
		if err != nil {
			continue
		}
		for ix := range schema.Indexes {
			idx := &schema.Indexes[ix]
			colcsv := strings.Join(idx.Cols, ",")
			blist := make([]Binding, 0, 9)
			appendTextBinding(&blist, alias, "name", idx.Name)
			appendTextBinding(&blist, alias, "tbl", tname)
			var unique int64
			if idx.Unique {
				unique = 1
			}
			appendIntBinding(&blist, alias, "is_unique", unique)
			appendTextBinding(&blist, alias, "cols", colcsv)
			if idx.Vector != nil {
				vd := idx.Vector
				appendTextBinding(&blist, alias, "kind", "ivf")
				appendTextBinding(&blist, alias, "vmetric", vd.Metric.Name())
				appendIntBinding(&blist, alias, "vlists", int64(vd.Lists))
				appendIntBinding(&blist, alias, "vnprobe", int64(vd.NProbe))
				appendTextBinding(&blist, alias, "vquant", vd.Quant.Name())
			} else {
				appendTextBinding(&blist, alias, "kind", "btree")
				appendNullBinding(&blist, alias, "vmetric")
				appendNullBinding(&blist, alias, "vlists")
				appendNullBinding(&blist, alias, "vnprobe")
				appendNullBinding(&blist, alias, "vquant")
			}
			out = append(out, Scope{Bindings: blist})
		}
	}
	return out, nil
}

func (s *SQL) execExplain(ex *Explain) (*ResultSet, error) {
	sel := ex.Sel
	lines := make([]string, 0)
	var actualRows int
	var actualUs int64
	var vecScans0, vecCand0 uint64
	if ex.Analyze {
		m0 := s.db.GetMetrics()
		vecScans0 = m0.VecIndexScans
		vecCand0 = m0.VecCandidates
		start := time.Now()
		rs, err := s.execSelect(sel)
		if err != nil {
			return nil, err
		}
		elapsed := time.Since(start)
		if elapsed < 0 {
			elapsed = 0
		}
		actualRows = len(rs.Rows)
		actualUs = elapsed.Microseconds()
	}
	if len(sel.From) == 0 {
		lines = append(lines, "Result")
	}
	for ti := range sel.From {
		tr := &sel.From[ti]
		alias := tr.Table
		if tr.Alias != nil {
			alias = *tr.Alias
		}
		seekOK := len(sel.From) == 1 && len(tr.Joins) == 0 &&
			tr.Table != "sql_catalog" && tr.Table != "sql_indexes"
		if seekOK {
			schema, err := s.loadSchema(tr.Table)
			if err != nil {
				return nil, err
			}
			use, err := s.planTableUse(schema, alias, sel.WhereClause)
			if err != nil {
				return nil, err
			}
			if use != nil {
				def := &schema.Indexes[use.defIndex]
				var b strings.Builder
				b.WriteString("Index Seek ")
				b.WriteString(def.Name)
				b.WriteString(" ON ")
				b.WriteString(alias)
				b.WriteString(" (")
				for i := 0; i < use.nprefix; i++ {
					if i > 0 {
						b.WriteString(", ")
					}
					b.WriteString(def.Cols[i])
				}
				b.WriteString(")")
				lines = append(lines, b.String())
			} else {
				vu, err := s.planVectorUse(schema, alias, sel)
				if err != nil {
					return nil, err
				}
				if vu != nil {
					def := &schema.Indexes[vu.defIndex]
					vd := def.Vector
					var b strings.Builder
					b.WriteString("Vector IVF ")
					b.WriteString(def.Name)
					b.WriteString(" ON ")
					b.WriteString(alias)
					fmt.Fprintf(&b, " (%s, metric %s, nprobe %d/%d",
						def.Cols[0], vd.Metric.Name(), vd.NProbe, vd.Lists)
					if vd.Quant != vec.QuantNone {
						b.WriteString(", quant ")
						b.WriteString(vd.Quant.Name())
					}
					b.WriteString(")")
					lines = append(lines, b.String())
				} else {
					lines = append(lines, "Seq Scan on "+alias)
				}
			}
		} else {
			lines = append(lines, "Seq Scan on "+alias)
		}
		for ji := range tr.Joins {
			j := &tr.Joins[ji]
			ja := j.Table
			if j.Alias != nil {
				ja = *j.Alias
			}
			lines = append(lines, "  Nested Loop Join "+ja)
		}
	}
	if ex.Analyze {
		lines = append(lines, fmt.Sprintf("Execution: %d rows in %dus", actualRows, actualUs))
		m1 := s.db.GetMetrics()
		if m1.VecIndexScans > vecScans0 {
			lines = append(lines, fmt.Sprintf("Vector: %d candidates in %d scans",
				m1.VecCandidates-vecCand0, m1.VecIndexScans-vecScans0))
		}
	}
	cols := []Column{{Name: "plan", OType: OutTypeText}}
	rows := make([][]Value, len(lines))
	for i, line := range lines {
		rows[i] = []Value{{Kind: ValueText, Text: []byte(line)}}
	}
	return &ResultSet{Cols: cols, Rows: rows}, nil
}

func (s *SQL) buildRows(sel *Select, tables *[]boundTable) ([]Scope, error) {
	out := []Scope{{}}
	for ti := range *tables {
		t := &(*tables)[ti]
		next := make([]Scope, 0)
		for bi := range out {
			for ri := range t.rows {
				next = append(next, MergeScopes(&out[bi], &t.rows[ri]))
			}
		}
		out = next
	}
	if sel.WhereClause != nil {
		kept := make([]Scope, 0, len(out))
		for i := range out {
			ok, err := EvalWhere(sel.WhereClause, &out[i])
			if err != nil {
				return nil, err
			}
			if ok {
				kept = append(kept, out[i])
			}
		}
		out = kept
	}
	return out, nil
}

func (s *SQL) project(sel *Select, tables *[]boundTable, rows []Scope) (*workOut, error) {
	var sample *Scope
	if len(rows) > 0 {
		sample = &rows[0]
	}
	exp := make([]expItem, 0, len(sel.Items))
	for i := range sel.Items {
		item := &sel.Items[i]
		switch item.Kind {
		case SelectItemStar:
			if err := expandStar(&exp, tables, sample, nil); err != nil {
				return nil, err
			}
		case SelectItemTableStar:
			tname := item.TableStar
			if err := expandStar(&exp, tables, sample, &tname); err != nil {
				return nil, err
			}
		case SelectItemExpr:
			exp = append(exp, expItem{e: item.E, alias: item.Alias})
		}
	}
	outNames := make([]string, len(exp))
	for i := range exp {
		e := &exp[i]
		switch {
		case e.alias != nil:
			outNames[i] = *e.alias
		case e.fromCol != nil:
			outNames[i] = e.fromCol.name
		case e.e != nil && e.e.Kind == ExprKindColumn:
			outNames[i] = e.e.Column.Name
		default:
			outNames[i] = "?column?"
		}
	}
	aliases := make([]aliasDef, 0)
	for i := range exp {
		e := &exp[i]
		if e.alias == nil {
			continue
		}
		if e.fromCol != nil {
			aliases = append(aliases, aliasDef{name: outNames[i], passthrough: e.fromCol})
		} else {
			aliases = append(aliases, aliasDef{name: outNames[i], expr: e.e})
		}
	}
	gkeys := make([]*Expr, len(sel.GroupBy))
	for i, gk := range sel.GroupBy {
		ne, err := substExpr(gk, aliases)
		if err != nil {
			return nil, err
		}
		gkeys[i] = ne
	}
	var having *Expr
	if sel.Having != nil {
		ne, err := substExpr(sel.Having, aliases)
		if err != nil {
			return nil, err
		}
		having = ne
	}
	obExprs := make([]*Expr, 0, len(sel.OrderBy))
	obDescs := make([]bool, 0, len(sel.OrderBy))
	for i := range sel.OrderBy {
		ob := &sel.OrderBy[i]
		ne, err := substExpr(ob.E, aliases)
		if err != nil {
			return nil, err
		}
		obExprs = append(obExprs, ne)
		obDescs = append(obDescs, ob.Desc)
	}
	// GROUP BY and HAVING enter the grouping pipeline even without a
	// select-list aggregate: a grouped query without aggregates yields one
	// row per group (and HAVING filters groups).
	needAgg := len(sel.GroupBy) > 0 || having != nil
	if !needAgg {
		for i := range exp {
			if exp[i].e != nil && exprHasAgg(exp[i].e) {
				needAgg = true
			}
		}
	}
	type lockTarget struct {
		table string
		pk    int
	}
	var lock *lockTarget
	if sel.ForUpdate {
		if s.txn == nil {
			return nil, ErrNoTransaction
		}
		if sel.Distinct {
			return nil, ErrForUpdateUnsupported
		}
		if len(*tables) != 1 {
			return nil, ErrForUpdateUnsupported
		}
		if len(sel.From) != 1 || len(sel.From[0].Joins) > 0 {
			return nil, ErrForUpdateUnsupported
		}
		bt := &(*tables)[0]
		if bt.schema == nil {
			return nil, ErrForUpdateUnsupported
		}
		if needAgg {
			return nil, ErrForUpdateUnsupported
		}
		lock = &lockTarget{table: bt.schema.Name, pk: bt.schema.PKIndex}
	}
	if !needAgg {
		wrows := make([]workRow, 0, len(rows))
		for ri := range rows {
			scope := &rows[ri]
			if lock != nil {
				t := s.txn
				if lock.pk < 0 || lock.pk >= len(scope.Bindings) || t == nil {
					return nil, ErrCorruption
				}
				kk, err := RowKey(lock.table, &scope.Bindings[lock.pk].Val)
				if err != nil {
					return nil, err
				}
				if err := t.Lock(kk); err != nil {
					return nil, translateTxnErr(err)
				}
			}
			vals := make([]Value, len(exp))
			for ei := range exp {
				e := &exp[ei]
				if e.fromCol != nil {
					tbl := e.fromCol.table
					v, err := ResolveCol(scope, &tbl, e.fromCol.name)
					if err != nil {
						return nil, err
					}
					vals[ei] = v
				} else {
					v, err := EvalExpr(e.e, scope)
					if err != nil {
						return nil, err
					}
					vals[ei] = v
				}
			}
			wrows = append(wrows, workRow{scope: scope.Clone(), vals: vals})
		}
		keys, descs, err := resolveOrderKeys(obExprs, obDescs, outNames, exp, false)
		if err != nil {
			return nil, err
		}
		return &workOut{
			names:      outNames,
			rows:       wrows,
			agg:        false,
			orderKeys:  keys,
			orderDescs: descs,
		}, nil
	}
	aggOut, err := s.aggregate(exp, outNames, gkeys, having, rows)
	if err != nil {
		return nil, err
	}
	keys, descs, err := resolveOrderKeys(obExprs, obDescs, aggOut.names, exp, true)
	if err != nil {
		return nil, err
	}
	aggOut.agg = true
	aggOut.orderKeys = keys
	aggOut.orderDescs = descs
	return aggOut, nil
}

func resolveOrderKeys(obExprs []*Expr, obDescs []bool, names []string, exp []expItem, aggMode bool) ([]orderKey, []bool, error) {
	keys := make([]orderKey, 0, len(obExprs))
	descs := make([]bool, 0, len(obDescs))
	for i, ob := range obExprs {
		desc := obDescs[i]
		if ob.Kind == ExprKindLiteral && ob.Literal.Kind == LiteralInteger {
			ord := ob.Literal.Integer
			if ord < 1 || ord > int64(len(names)) {
				return nil, nil, ErrBadOrderBy
			}
			keys = append(keys, orderKey{isOutput: true, output: int(ord - 1)})
			descs = append(descs, desc)
			continue
		}
		matched := -1
		if ob.Kind == ExprKindColumn && ob.Column.Table == nil {
			for ni, n := range names {
				if n == ob.Column.Name {
					matched = ni
					break
				}
			}
		}
		if matched < 0 {
			for ei := range exp {
				e := &exp[ei]
				if e.e != nil {
					if exprEql(ob, e.e) {
						matched = ei
						break
					}
				} else if e.fromCol != nil {
					if ob.Kind == ExprKindColumn &&
						ob.Column.Name == e.fromCol.name &&
						(ob.Column.Table == nil || *ob.Column.Table == e.fromCol.table) {
						matched = ei
						break
					}
				}
			}
		}
		if matched >= 0 {
			keys = append(keys, orderKey{isOutput: true, output: matched})
			descs = append(descs, desc)
			continue
		}
		if aggMode {
			return nil, nil, ErrBadOrderBy
		}
		if exprHasAgg(ob) {
			return nil, nil, ErrBadOrderBy
		}
		if ob.Kind == ExprKindStar || ob.Kind == ExprKindTableStar {
			return nil, nil, ErrBadOrderBy
		}
		keys = append(keys, orderKey{isOutput: false, scopeExpr: ob})
		descs = append(descs, desc)
	}
	return keys, descs, nil
}

func (s *SQL) finish(sel *Select, out *workOut) (*ResultSet, error) {
	if sel.Distinct {
		seen := make(map[string]struct{})
		kept := make([]workRow, 0, len(out.rows))
		for i := range out.rows {
			w := out.rows[i]
			enc := make([]byte, 0)
			for j := range w.vals {
				enc = w.vals[j].Hash(enc)
			}
			key := string(enc)
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			kept = append(kept, w)
		}
		out.rows = kept
	}
	if len(out.orderKeys) > 0 {
		for i := range out.rows {
			w := &out.rows[i]
			order := make([]Value, len(out.orderKeys))
			for ki := range out.orderKeys {
				k := &out.orderKeys[ki]
				if k.isOutput {
					order[ki] = w.vals[k.output].Clone()
				} else {
					v, err := EvalExpr(k.scopeExpr, &w.scope)
					if err != nil {
						return nil, err
					}
					order[ki] = v
				}
			}
			w.order = order
		}
		ctx := orderCtx{keys: out.orderKeys, descs: out.orderDescs}
		wOffset := int64(0)
		if sel.Offset != nil {
			wOffset = *sel.Offset
		}
		wEnd := len(out.rows)
		if wOffset >= 0 {
			st := wOffset
			if st >= int64(len(out.rows)) {
				wEnd = len(out.rows)
			} else if sel.Limit != nil {
				if *sel.Limit < 0 {
					wEnd = len(out.rows)
				} else {
					rem := int64(len(out.rows)) - st
					if *sel.Limit > rem {
						wEnd = len(out.rows)
					} else {
						wEnd = int(st + *sel.Limit)
					}
				}
			} else {
				wEnd = len(out.rows)
			}
		}
		if wEnd > 0 && wEnd <= len(out.rows)/4 {
			topKSelect(out.rows, ctx, wEnd)
		} else {
			sort.SliceStable(out.rows, func(a, b int) bool {
				return ctx.lessThan(&out.rows[a], &out.rows[b])
			})
		}
		for i := range out.rows {
			out.rows[i].order = nil
		}
	}
	offset := int64(0)
	if sel.Offset != nil {
		offset = *sel.Offset
	}
	if offset < 0 {
		return nil, ErrBadLimit
	}
	if sel.Limit != nil && *sel.Limit < 0 {
		return nil, ErrBadLimit
	}
	start := len(out.rows)
	if offset < int64(len(out.rows)) {
		start = int(offset)
	}
	end := len(out.rows)
	if sel.Limit != nil {
		rem := int64(end - start)
		if *sel.Limit < rem {
			end = start + int(*sel.Limit)
		}
	}
	cols := make([]Column, len(out.names))
	for i, name := range out.names {
		cols[i] = Column{Name: name, OType: OutTypeNull}
	}
	frows := make([][]Value, 0, end-start)
	for i := start; i < end; i++ {
		frows = append(frows, out.rows[i].vals)
	}
	if len(frows) > 0 {
		for ci := range cols {
			var ot OutType
			hasOT := false
			mixed := false
			for ri := range frows {
				t := outTypeOf(&frows[ri][ci])
				if !hasOT {
					ot = t
					hasOT = true
				} else if t != OutTypeNull && ot != t {
					if ot == OutTypeNull {
						ot = t
					} else {
						mixed = true
					}
				}
			}
			if mixed {
				cols[ci].OType = OutTypeMixed
			} else if hasOT {
				cols[ci].OType = ot
			} else {
				cols[ci].OType = OutTypeNull
			}
		}
	}
	return &ResultSet{Cols: cols, Rows: frows}, nil
}

func outTypeOf(v *Value) OutType {
	switch v.Kind {
	case ValueNull:
		return OutTypeNull
	case ValueInteger:
		return OutTypeInteger
	case ValueReal:
		return OutTypeReal
	case ValueText:
		return OutTypeText
	case ValueBlob:
		return OutTypeBlob
	case ValueVec:
		return OutTypeVec
	default:
		return OutTypeNull
	}
}

func (ctx orderCtx) lessThan(a, b *workRow) bool {
	for i := range ctx.keys {
		c := CompareValues(&a.order[i], &b.order[i])
		if c == 0 {
			continue
		}
		if ctx.descs[i] {
			return c > 0
		}
		return c < 0
	}
	return false
}

func (ctx orderCtx) lessIdx(rows []workRow, a, b int) bool {
	ra := &rows[a]
	rb := &rows[b]
	for i := range ctx.keys {
		c := CompareValues(&ra.order[i], &rb.order[i])
		if c == 0 {
			continue
		}
		if ctx.descs[i] {
			return c > 0
		}
		return c < 0
	}
	return a < b
}

func topKSelect(rows []workRow, ctx orderCtx, k int) {
	n := len(rows)
	if k <= 0 || k >= n {
		return
	}
	heap := make([]int, k)
	for i := range heap {
		heap[i] = i
	}
	for i := k / 2; i > 0; {
		i--
		siftDownIdx(ctx, rows, heap, i)
	}
	for j := k; j < n; j++ {
		if ctx.lessIdx(rows, j, heap[0]) {
			heap[0] = j
			siftDownIdx(ctx, rows, heap, 0)
		}
	}
	sort.Slice(heap, func(a, b int) bool {
		return ctx.lessIdx(rows, heap[a], heap[b])
	})
	taken := make([]bool, n)
	for _, si := range heap {
		taken[si] = true
	}
	tmp := make([]workRow, n)
	pos := 0
	for _, si := range heap {
		tmp[pos] = rows[si]
		pos++
	}
	for si := range rows {
		if !taken[si] {
			tmp[pos] = rows[si]
			pos++
		}
	}
	copy(rows, tmp)
}

func siftDownIdx(ctx orderCtx, rows []workRow, heap []int, root int) {
	i := root
	for {
		l := 2*i + 1
		r := l + 1
		worst := i
		if l < len(heap) && ctx.lessIdx(rows, heap[worst], heap[l]) {
			worst = l
		}
		if r < len(heap) && ctx.lessIdx(rows, heap[worst], heap[r]) {
			worst = r
		}
		if worst == i {
			break
		}
		heap[i], heap[worst] = heap[worst], heap[i]
		i = worst
	}
}

// ---- star expansion, aliases, expressions ----

func expandStar(exp *[]expItem, tables *[]boundTable, sample *Scope, onlyTable *string) error {
	if sample != nil {
		for bi := range sample.Bindings {
			bd := &sample.Bindings[bi]
			if onlyTable != nil && bd.Table != *onlyTable {
				continue
			}
			*exp = append(*exp, expItem{
				fromCol: &fromCol{table: bd.Table, name: bd.Col},
			})
		}
		if onlyTable != nil {
			found := false
			for bi := range sample.Bindings {
				if sample.Bindings[bi].Table == *onlyTable {
					found = true
					break
				}
			}
			if !found {
				return ErrNoSuchTable
			}
		}
		return nil
	}
	any := false
	for ti := range *tables {
		t := &(*tables)[ti]
		if onlyTable != nil && t.alias != *onlyTable {
			continue
		}
		if t.schema != nil {
			for ci := range t.schema.Cols {
				*exp = append(*exp, expItem{
					fromCol: &fromCol{table: t.alias, name: t.schema.Cols[ci].Name},
				})
				any = true
			}
		} else {
			cols := t.viewCols
			if cols == nil {
				cols = catalogViewCols
			}
			for _, cn := range cols {
				*exp = append(*exp, expItem{
					fromCol: &fromCol{table: t.alias, name: cn},
				})
				any = true
			}
		}
	}
	if onlyTable != nil && !any {
		return ErrNoSuchTable
	}
	return nil
}

func findAlias(aliases []aliasDef, name string) *aliasDef {
	for i := range aliases {
		if aliases[i].name == name {
			return &aliases[i]
		}
	}
	return nil
}

func substExpr(e *Expr, aliases []aliasDef) (*Expr, error) {
	var stack []string
	return substInner(e, aliases, &stack)
}

func substInner(e *Expr, aliases []aliasDef, stack *[]string) (*Expr, error) {
	switch e.Kind {
	case ExprKindColumn:
		c := &e.Column
		if c.Table != nil {
			return e, nil
		}
		def := findAlias(aliases, c.Name)
		if def == nil {
			return e, nil
		}
		for _, s := range *stack {
			if s == c.Name {
				return nil, ErrCyclicAlias
			}
		}
		*stack = append(*stack, c.Name)
		var out *Expr
		var err error
		if def.passthrough != nil {
			tbl := def.passthrough.table
			out = &Expr{
				Kind: ExprKindColumn,
				Column: ColumnRef{
					Table: &tbl,
					Name:  def.passthrough.name,
				},
			}
		} else {
			out, err = substInner(def.expr, aliases, stack)
		}
		*stack = (*stack)[:len(*stack)-1]
		if err != nil {
			return nil, err
		}
		return out, nil
	case ExprKindUnary:
		u := e.Unary
		ne, err := substInner(u.E, aliases, stack)
		if err != nil {
			return nil, err
		}
		if ne == u.E {
			return e, nil
		}
		return &Expr{Kind: ExprKindUnary, Unary: &UnaryExpr{Op: u.Op, E: ne}}, nil
	case ExprKindBinary:
		b := e.Binary
		nl, err := substInner(b.L, aliases, stack)
		if err != nil {
			return nil, err
		}
		nr, err := substInner(b.R, aliases, stack)
		if err != nil {
			return nil, err
		}
		if nl == b.L && nr == b.R {
			return e, nil
		}
		return &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: b.Op, L: nl, R: nr}}, nil
	case ExprKindBetween:
		bw := e.Between
		ne, err := substInner(bw.E, aliases, stack)
		if err != nil {
			return nil, err
		}
		nlo, err := substInner(bw.Lo, aliases, stack)
		if err != nil {
			return nil, err
		}
		nhi, err := substInner(bw.Hi, aliases, stack)
		if err != nil {
			return nil, err
		}
		if ne == bw.E && nlo == bw.Lo && nhi == bw.Hi {
			return e, nil
		}
		return &Expr{Kind: ExprKindBetween, Between: &BetweenExpr{
			E: ne, Lo: nlo, Hi: nhi, Not: bw.Not,
		}}, nil
	case ExprKindInList:
		il := e.InList
		ne, err := substInner(il.E, aliases, stack)
		if err != nil {
			return nil, err
		}
		changed := ne != il.E
		nl := make([]*Expr, len(il.List))
		for i, x := range il.List {
			nx, err := substInner(x, aliases, stack)
			if err != nil {
				return nil, err
			}
			nl[i] = nx
			if nx != x {
				changed = true
			}
		}
		if !changed {
			return e, nil
		}
		return &Expr{Kind: ExprKindInList, InList: &InListExpr{
			E: ne, List: nl, Not: il.Not,
		}}, nil
	case ExprKindFunc:
		f := e.Func
		changed := false
		nl := make([]*Expr, len(f.Args))
		for i, x := range f.Args {
			nx, err := substInner(x, aliases, stack)
			if err != nil {
				return nil, err
			}
			nl[i] = nx
			if nx != x {
				changed = true
			}
		}
		if !changed {
			return e, nil
		}
		return &Expr{Kind: ExprKindFunc, Func: &FuncCall{Name: f.Name, Args: nl}}, nil
	case ExprKindAgg:
		a := e.Agg
		if a.Arg == nil {
			return e, nil
		}
		na, err := substInner(a.Arg, aliases, stack)
		if err != nil {
			return nil, err
		}
		if na == a.Arg {
			return e, nil
		}
		return &Expr{Kind: ExprKindAgg, Agg: &AggExpr{
			Func: a.Func, Arg: na, Star: a.Star,
		}}, nil
	case ExprKindIsNull:
		nx, err := substInner(e.IsNull, aliases, stack)
		if err != nil {
			return nil, err
		}
		if nx == e.IsNull {
			return e, nil
		}
		return &Expr{Kind: ExprKindIsNull, IsNull: nx}, nil
	case ExprKindIsNotNull:
		nx, err := substInner(e.IsNotNull, aliases, stack)
		if err != nil {
			return nil, err
		}
		if nx == e.IsNotNull {
			return e, nil
		}
		return &Expr{Kind: ExprKindIsNotNull, IsNotNull: nx}, nil
	default:
		return e, nil
	}
}

func exprHasAgg(e *Expr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprKindAgg:
		return true
	case ExprKindUnary:
		return exprHasAgg(e.Unary.E)
	case ExprKindBinary:
		return exprHasAgg(e.Binary.L) || exprHasAgg(e.Binary.R)
	case ExprKindBetween:
		bw := e.Between
		return exprHasAgg(bw.E) || exprHasAgg(bw.Lo) || exprHasAgg(bw.Hi)
	case ExprKindInList:
		il := e.InList
		if exprHasAgg(il.E) {
			return true
		}
		for _, x := range il.List {
			if exprHasAgg(x) {
				return true
			}
		}
		return false
	case ExprKindFunc:
		for _, x := range e.Func.Args {
			if exprHasAgg(x) {
				return true
			}
		}
		return false
	case ExprKindIsNull:
		return exprHasAgg(e.IsNull)
	case ExprKindIsNotNull:
		return exprHasAgg(e.IsNotNull)
	default:
		return false
	}
}

func exprEql(a, b *Expr) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case ExprKindLiteral:
		x := &a.Literal
		y := &b.Literal
		if x.Kind != y.Kind {
			return false
		}
		switch x.Kind {
		case LiteralNull:
			return true
		case LiteralInteger:
			return x.Integer == y.Integer
		case LiteralReal:
			return x.Real == y.Real
		case LiteralText:
			return x.Text == y.Text
		case LiteralBlob:
			return bytes.Equal(x.Blob, y.Blob)
		default:
			return false
		}
	case ExprKindColumn:
		x := &a.Column
		y := &b.Column
		if (x.Table == nil) != (y.Table == nil) {
			return false
		}
		if x.Table != nil && *x.Table != *y.Table {
			return false
		}
		return x.Name == y.Name
	case ExprKindStar:
		return true
	case ExprKindTableStar:
		return a.TableStar == b.TableStar
	case ExprKindUnary:
		x, y := a.Unary, b.Unary
		return x.Op == y.Op && exprEql(x.E, y.E)
	case ExprKindBinary:
		x, y := a.Binary, b.Binary
		return x.Op == y.Op && exprEql(x.L, y.L) && exprEql(x.R, y.R)
	case ExprKindIsNull:
		return exprEql(a.IsNull, b.IsNull)
	case ExprKindIsNotNull:
		return exprEql(a.IsNotNull, b.IsNotNull)
	case ExprKindBetween:
		x, y := a.Between, b.Between
		return x.Not == y.Not && exprEql(x.E, y.E) &&
			exprEql(x.Lo, y.Lo) && exprEql(x.Hi, y.Hi)
	case ExprKindInList:
		x, y := a.InList, b.InList
		if x.Not != y.Not || len(x.List) != len(y.List) {
			return false
		}
		if !exprEql(x.E, y.E) {
			return false
		}
		for i := range x.List {
			if !exprEql(x.List[i], y.List[i]) {
				return false
			}
		}
		return true
	case ExprKindFunc:
		x, y := a.Func, b.Func
		if !asciiEqualFold(x.Name, y.Name) {
			return false
		}
		if len(x.Args) != len(y.Args) {
			return false
		}
		for i := range x.Args {
			if !exprEql(x.Args[i], y.Args[i]) {
				return false
			}
		}
		return true
	case ExprKindAgg:
		x, y := a.Agg, b.Agg
		if x.Func != y.Func || x.Star != y.Star {
			return false
		}
		if (x.Arg == nil) != (y.Arg == nil) {
			return false
		}
		if x.Arg != nil {
			return exprEql(x.Arg, y.Arg)
		}
		return true
	default:
		return false
	}
}

// ---- aggregation ----

type aggState struct {
	count     uint64
	rows      uint64
	sum       float64
	hasMinMax bool
	min       Value
	max       Value
}

type group struct {
	keys    []Value
	members []*Scope
	states  []aggState
}

func collectAggs(e *Expr, out *[]*Expr) {
	if e == nil {
		return
	}
	switch e.Kind {
	case ExprKindAgg:
		*out = append(*out, e)
	case ExprKindUnary:
		collectAggs(e.Unary.E, out)
	case ExprKindBinary:
		collectAggs(e.Binary.L, out)
		collectAggs(e.Binary.R, out)
	case ExprKindBetween:
		bw := e.Between
		collectAggs(bw.E, out)
		collectAggs(bw.Lo, out)
		collectAggs(bw.Hi, out)
	case ExprKindInList:
		il := e.InList
		collectAggs(il.E, out)
		for _, x := range il.List {
			collectAggs(x, out)
		}
	case ExprKindFunc:
		for _, x := range e.Func.Args {
			collectAggs(x, out)
		}
	case ExprKindIsNull:
		collectAggs(e.IsNull, out)
	case ExprKindIsNotNull:
		collectAggs(e.IsNotNull, out)
	}
}

func groupKeyIndex(e *Expr, gkeys []*Expr) int {
	for i := range gkeys {
		if exprEql(e, gkeys[i]) {
			return i
		}
	}
	return -1
}

func requireGroupedExpr(e *Expr, gkeys []*Expr) error {
	if e == nil {
		return ErrNotGrouped
	}
	switch e.Kind {
	case ExprKindAgg:
		return nil
	case ExprKindColumn:
		if groupKeyIndex(e, gkeys) < 0 {
			return ErrNotGrouped
		}
		return nil
	case ExprKindLiteral:
		return nil
	case ExprKindUnary:
		return requireGroupedExpr(e.Unary.E, gkeys)
	case ExprKindBinary:
		if err := requireGroupedExpr(e.Binary.L, gkeys); err != nil {
			return err
		}
		return requireGroupedExpr(e.Binary.R, gkeys)
	case ExprKindBetween:
		bw := e.Between
		if err := requireGroupedExpr(bw.E, gkeys); err != nil {
			return err
		}
		if err := requireGroupedExpr(bw.Lo, gkeys); err != nil {
			return err
		}
		return requireGroupedExpr(bw.Hi, gkeys)
	case ExprKindInList:
		il := e.InList
		if err := requireGroupedExpr(il.E, gkeys); err != nil {
			return err
		}
		for _, x := range il.List {
			if err := requireGroupedExpr(x, gkeys); err != nil {
				return err
			}
		}
		return nil
	case ExprKindFunc:
		for _, x := range e.Func.Args {
			if err := requireGroupedExpr(x, gkeys); err != nil {
				return err
			}
		}
		return nil
	case ExprKindIsNull:
		return requireGroupedExpr(e.IsNull, gkeys)
	case ExprKindIsNotNull:
		return requireGroupedExpr(e.IsNotNull, gkeys)
	default:
		return ErrNotGrouped
	}
}

func (s *SQL) aggregate(exp []expItem, names []string, gkeys []*Expr, having *Expr, rows []Scope) (*workOut, error) {
	aggItems := make([]*Expr, 0)
	for i := range exp {
		if exp[i].e != nil {
			collectAggs(exp[i].e, &aggItems)
		}
	}
	if having != nil {
		collectAggs(having, &aggItems)
	}
	keys := make([]*Expr, 0, len(gkeys))
	for _, gk := range gkeys {
		if gk.Kind == ExprKindLiteral && gk.Literal.Kind == LiteralInteger {
			ord := gk.Literal.Integer
			if ord < 1 || ord > int64(len(exp)) {
				return nil, ErrBadGroupBy
			}
			tgt := exp[ord-1].e
			if tgt == nil {
				return nil, ErrBadGroupBy
			}
			if exprHasAgg(tgt) {
				return nil, ErrBadGroupBy
			}
			keys = append(keys, tgt)
		} else {
			if exprHasAgg(gk) {
				return nil, ErrNestedAggregate
			}
			keys = append(keys, gk)
		}
	}
	for i := range exp {
		e := &exp[i]
		if e.fromCol != nil {
			tbl := e.fromCol.table
			tmp := &Expr{
				Kind:   ExprKindColumn,
				Column: ColumnRef{Table: &tbl, Name: e.fromCol.name},
			}
			if err := requireGroupedExpr(tmp, keys); err != nil {
				return nil, err
			}
		} else if e.e != nil {
			if err := requireGroupedExpr(e.e, keys); err != nil {
				return nil, err
			}
		}
	}
	groups := make([]*group, 0)
	gindex := make(map[string]int)
	for ri := range rows {
		scope := &rows[ri]
		kv := make([]Value, 0, len(keys))
		for _, gk := range keys {
			v, err := EvalExpr(gk, scope)
			if err != nil {
				return nil, err
			}
			kv = append(kv, v)
		}
		enc := make([]byte, 0)
		for j := range kv {
			enc = kv[j].Hash(enc)
		}
		key := string(enc)
		gi, exists := gindex[key]
		if !exists {
			owned := make([]Value, len(kv))
			for j := range kv {
				owned[j] = kv[j].Clone()
			}
			states := make([]aggState, len(aggItems))
			gr := &group{keys: owned, states: states}
			gi = len(groups)
			groups = append(groups, gr)
			gindex[key] = gi
		}
		groups[gi].members = append(groups[gi].members, scope)
	}
	if len(groups) == 0 && len(keys) == 0 && len(aggItems) > 0 {
		states := make([]aggState, len(aggItems))
		groups = append(groups, &group{keys: []Value{}, states: states})
	}
	for gi := range groups {
		gr := groups[gi]
		for ai := range aggItems {
			if err := accumAgg(aggItems[ai].Agg, &gr.states[ai], gr.members); err != nil {
				return nil, err
			}
		}
	}
	wrows := make([]workRow, 0, len(groups))
	for gi := range groups {
		gr := groups[gi]
		vals := make([]Value, len(exp))
		for ei := range exp {
			e := &exp[ei]
			if e.fromCol != nil {
				tbl := e.fromCol.table
				tmp := &Expr{
					Kind:   ExprKindColumn,
					Column: ColumnRef{Table: &tbl, Name: e.fromCol.name},
				}
				keyi := groupKeyIndex(tmp, keys)
				if keyi < 0 {
					return nil, ErrNotGrouped
				}
				vals[ei] = gr.keys[keyi].Clone()
			} else {
				v, err := evalGroupExpr(e.e, gr, keys, aggItems)
				if err != nil {
					return nil, err
				}
				vals[ei] = v
			}
		}
		if having != nil {
			hv, err := evalGroupExpr(having, gr, keys, aggItems)
			if err != nil {
				return nil, err
			}
			b, err := ToBool(&hv)
			if err != nil {
				return nil, err
			}
			if b == nil || !*b {
				continue
			}
		}
		wrows = append(wrows, workRow{
			scope: Scope{Bindings: []Binding{}},
			vals:  vals,
		})
	}
	return &workOut{names: names, rows: wrows, agg: true}, nil
}

func accumAgg(a *AggExpr, st *aggState, members []*Scope) error {
	if a.Star {
		st.rows += uint64(len(members))
		return nil
	}
	for _, scope := range members {
		v, err := EvalExpr(a.Arg, scope)
		if err != nil {
			return err
		}
		if v.Kind == ValueNull {
			continue
		}
		st.count++
		switch a.Func {
		case AggCount:
		case AggSum, AggAvg:
			var f float64
			switch v.Kind {
			case ValueInteger:
				f = float64(v.Integer)
			case ValueReal:
				f = v.Real
			default:
				return ErrTypeMismatch
			}
			st.sum += f
		case AggMin:
			if !st.hasMinMax || CompareValues(&v, &st.min) < 0 {
				st.min = v
			}
			st.hasMinMax = true
		case AggMax:
			if !st.hasMinMax || CompareValues(&v, &st.max) > 0 {
				st.max = v
			}
			st.hasMinMax = true
		}
	}
	return nil
}

func aggResult(a *AggExpr, st *aggState) (Value, error) {
	switch a.Func {
	case AggCount:
		if a.Star {
			return Value{Kind: ValueInteger, Integer: int64(st.rows)}, nil
		}
		return Value{Kind: ValueInteger, Integer: int64(st.count)}, nil
	case AggSum:
		if st.count == 0 {
			return Value{}, nil
		}
		return Value{Kind: ValueReal, Real: st.sum}, nil
	case AggAvg:
		if st.count == 0 {
			return Value{}, nil
		}
		return Value{Kind: ValueReal, Real: st.sum / float64(st.count)}, nil
	case AggMin:
		if !st.hasMinMax {
			return Value{}, nil
		}
		return st.min.Clone(), nil
	case AggMax:
		if !st.hasMinMax {
			return Value{}, nil
		}
		return st.max.Clone(), nil
	default:
		return Value{}, ErrInternalError
	}
}

func evalGroupExpr(e *Expr, gr *group, gkeys []*Expr, aggItems []*Expr) (Value, error) {
	if e == nil {
		return Value{}, ErrUnsupportedInAggregate
	}
	switch e.Kind {
	case ExprKindAgg:
		for i := range aggItems {
			if aggItems[i] == e {
				return aggResult(e.Agg, &gr.states[i])
			}
		}
		return Value{}, ErrInternalError
	case ExprKindColumn:
		gi := groupKeyIndex(e, gkeys)
		if gi < 0 {
			return Value{}, ErrNotGrouped
		}
		return gr.keys[gi].Clone(), nil
	case ExprKindLiteral:
		return ValueFromLiteral(&e.Literal), nil
	case ExprKindUnary:
		u := e.Unary
		v, err := evalGroupExpr(u.E, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		switch u.Op {
		case UnOpNot:
			b, err := ToBool(&v)
			if err != nil {
				return Value{}, err
			}
			if b == nil {
				return Value{}, nil
			}
			if *b {
				return Value{Kind: ValueInteger, Integer: 0}, nil
			}
			return Value{Kind: ValueInteger, Integer: 1}, nil
		case UnOpNeg:
			switch v.Kind {
			case ValueInteger:
				if v.Integer == math.MinInt64 {
					return Value{}, ErrOverflow
				}
				return Value{Kind: ValueInteger, Integer: -v.Integer}, nil
			case ValueReal:
				return Value{Kind: ValueReal, Real: -v.Real}, nil
			case ValueNull:
				return Value{}, nil
			default:
				return Value{}, ErrTypeMismatch
			}
		default:
			return Value{}, ErrUnsupportedOperator
		}
	case ExprKindBinary:
		b := e.Binary
		if b.Op == BinOpAnd || b.Op == BinOpOr {
			lv, err := evalGroupExpr(b.L, gr, gkeys, aggItems)
			if err != nil {
				return Value{}, err
			}
			rv, err := evalGroupExpr(b.R, gr, gkeys, aggItems)
			if err != nil {
				return Value{}, err
			}
			lb, err := ToBool(&lv)
			if err != nil {
				return Value{}, err
			}
			rb, err := ToBool(&rv)
			if err != nil {
				return Value{}, err
			}
			var out *bool
			if b.Op == BinOpAnd {
				out = And3(lb, rb)
			} else {
				out = Or3(lb, rb)
			}
			if out == nil {
				return Value{}, nil
			}
			if *out {
				return Value{Kind: ValueInteger, Integer: 1}, nil
			}
			return Value{Kind: ValueInteger, Integer: 0}, nil
		}
		lv, err := evalGroupExpr(b.L, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		rv, err := evalGroupExpr(b.R, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		switch b.Op {
		case BinOpAdd, BinOpSub, BinOpMul, BinOpDiv, BinOpMod:
			return EvalArith(b.Op, &lv, &rv)
		case BinOpConcat:
			if lv.Kind == ValueNull || rv.Kind == ValueNull {
				return Value{}, nil
			}
			if lv.Kind != ValueText || rv.Kind != ValueText {
				return Value{}, ErrTypeMismatch
			}
			out := make([]byte, 0, len(lv.Text)+len(rv.Text))
			out = append(out, lv.Text...)
			out = append(out, rv.Text...)
			return Value{Kind: ValueText, Text: out}, nil
		case BinOpEq, BinOpNeq, BinOpLt, BinOpLte, BinOpGt, BinOpGte:
			r, err := CmpValues(&lv, &rv, b.Op)
			if err != nil {
				return Value{}, err
			}
			if r == nil {
				return Value{}, nil
			}
			if *r {
				return Value{Kind: ValueInteger, Integer: 1}, nil
			}
			return Value{Kind: ValueInteger, Integer: 0}, nil
		case BinOpLike, BinOpNotLike:
			if lv.Kind == ValueNull || rv.Kind == ValueNull {
				return Value{}, nil
			}
			if lv.Kind != ValueText || rv.Kind != ValueText {
				return Value{}, ErrTypeMismatch
			}
			m := LikeMatch(lv.Text, rv.Text)
			res := m
			if b.Op == BinOpNotLike {
				res = !m
			}
			if res {
				return Value{Kind: ValueInteger, Integer: 1}, nil
			}
			return Value{Kind: ValueInteger, Integer: 0}, nil
		default:
			return Value{}, ErrUnsupportedOperator
		}
	case ExprKindIsNull:
		v, err := evalGroupExpr(e.IsNull, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		if v.Kind == ValueNull {
			return Value{Kind: ValueInteger, Integer: 1}, nil
		}
		return Value{Kind: ValueInteger, Integer: 0}, nil
	case ExprKindIsNotNull:
		v, err := evalGroupExpr(e.IsNotNull, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		if v.Kind == ValueNull {
			return Value{Kind: ValueInteger, Integer: 0}, nil
		}
		return Value{Kind: ValueInteger, Integer: 1}, nil
	case ExprKindBetween:
		bw := e.Between
		v, err := evalGroupExpr(bw.E, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		lo, err := evalGroupExpr(bw.Lo, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		hi, err := evalGroupExpr(bw.Hi, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		ge, err := CmpValues(&v, &lo, BinOpGte)
		if err != nil {
			return Value{}, err
		}
		le, err := CmpValues(&v, &hi, BinOpLte)
		if err != nil {
			return Value{}, err
		}
		r := And3(ge, le)
		if r == nil {
			return Value{}, nil
		}
		if *r != bw.Not {
			return Value{Kind: ValueInteger, Integer: 1}, nil
		}
		return Value{Kind: ValueInteger, Integer: 0}, nil
	case ExprKindInList:
		il := e.InList
		v, err := evalGroupExpr(il.E, gr, gkeys, aggItems)
		if err != nil {
			return Value{}, err
		}
		nullSeen := v.Kind == ValueNull
		for _, item := range il.List {
			iv, err := evalGroupExpr(item, gr, gkeys, aggItems)
			if err != nil {
				return Value{}, err
			}
			if iv.Kind == ValueNull {
				nullSeen = true
				continue
			}
			if v.Kind == ValueNull {
				continue
			}
			eq, err := CmpValues(&v, &iv, BinOpEq)
			if err != nil {
				return Value{}, err
			}
			if eq != nil && *eq {
				if il.Not {
					return Value{Kind: ValueInteger, Integer: 0}, nil
				}
				return Value{Kind: ValueInteger, Integer: 1}, nil
			}
		}
		if nullSeen {
			return Value{}, nil
		}
		if il.Not {
			return Value{Kind: ValueInteger, Integer: 1}, nil
		}
		return Value{Kind: ValueInteger, Integer: 0}, nil
	case ExprKindFunc:
		f := e.Func
		evaled := make([]Value, 0, len(f.Args))
		for _, a := range f.Args {
			v, err := evalGroupExpr(a, gr, gkeys, aggItems)
			if err != nil {
				return Value{}, err
			}
			evaled = append(evaled, v)
		}
		return EvalScalarFunc(f.Name, evaled)
	default:
		return Value{}, ErrUnsupportedInAggregate
	}
}

// ---- planning ----

func conjuncts(e *Expr, out *[]*Expr) {
	if e.Kind == ExprKindBinary && e.Binary.Op == BinOpAnd {
		conjuncts(e.Binary.L, out)
		conjuncts(e.Binary.R, out)
		return
	}
	*out = append(*out, e)
}

// normalizeSeekValue converts an equality constant to the value kind stored
// in col (int<->real numeric equivalence) so index seeks cannot miss rows or
// silently hide strict type errors. The bool reports whether a seek is safe.
func normalizeSeekValue(schema *TableSchema, col string, v *Value) (Value, bool) {
	ci, ok := schema.ColIndex(col)
	if !ok {
		return Value{}, false
	}
	switch schema.Cols[ci].CType {
	case ColTypeInteger:
		switch v.Kind {
		case ValueInteger:
			return *v, true
		case ValueReal:
			x := v.Real
			if math.IsNaN(x) || math.IsInf(x, 0) || x != math.Trunc(x) {
				return Value{}, false
			}
			// Only exact integer comparisons in the range where float64
			// represents every integer and CmpValues cannot equate or
			// separate neighboring int64 values unexpectedly.
			const exactLimit = 9007199254740992.0 // 2^53
			if x <= -exactLimit || x >= exactLimit {
				return Value{}, false
			}
			return Value{Kind: ValueInteger, Integer: int64(x)}, true
		default:
			return Value{}, false
		}
	case ColTypeReal:
		switch v.Kind {
		case ValueReal:
			if math.IsNaN(v.Real) || math.IsInf(v.Real, 0) {
				return Value{}, false
			}
			x := v.Real
			if x == 0 {
				x = 0
			}
			return Value{Kind: ValueReal, Real: x}, true
		case ValueInteger:
			return Value{Kind: ValueReal, Real: float64(v.Integer)}, true
		default:
			return Value{}, false
		}
	case ColTypeText:
		if v.Kind == ValueText {
			return *v, true
		}
		return Value{}, false
	case ColTypeBlob:
		if v.Kind == ValueBlob {
			return *v, true
		}
		return Value{}, false
	default:
		return Value{}, false
	}
}

func (s *SQL) planTableUse(schema *TableSchema, alias string, whereClause *Expr) (*indexUse, error) {
	if whereClause == nil {
		return nil, nil
	}
	if len(schema.Indexes) == 0 {
		return nil, nil
	}
	list := make([]*Expr, 0)
	conjuncts(whereClause, &list)
	eq := make(map[string]Value)
	blocked := make(map[string]bool)
	var empty Scope
	for _, c := range list {
		if c.Kind != ExprKindBinary || c.Binary.Op != BinOpEq {
			continue
		}
		sides := [2]*Expr{c.Binary.L, c.Binary.R}
		for si := 0; si < 2; si++ {
			side := sides[si]
			if side.Kind != ExprKindColumn {
				continue
			}
			cref := &side.Column
			if cref.Table != nil && *cref.Table != alias {
				continue
			}
			if blocked[cref.Name] {
				continue
			}
			other := sides[1-si]
			v, err := EvalExpr(other, &empty)
			if err != nil {
				continue
			}
			if v.Kind == ValueNull {
				continue
			}
			norm, ok := normalizeSeekValue(schema, cref.Name, &v)
			if !ok {
				// A non-seekable/type-mismatched predicate forces the
				// sequential path so its error is not hidden by an empty seek.
				blocked[cref.Name] = true
				delete(eq, cref.Name)
				continue
			}
			if _, exists := eq[cref.Name]; exists {
				continue
			}
			eq[cref.Name] = norm
		}
	}
	bestDef := -1
	bestK := 0
	for di := range schema.Indexes {
		def := &schema.Indexes[di]
		// Vector indexes store postings under their own keyspace and have no
		// ordered entries for equality seeks.
		if def.Vector != nil {
			continue
		}
		k := 0
		for k < len(def.Cols) {
			if _, ok := eq[def.Cols[k]]; !ok {
				break
			}
			k++
		}
		if k > bestK {
			bestK = k
			bestDef = di
		}
	}
	if bestDef < 0 {
		return nil, nil
	}
	def := &schema.Indexes[bestDef]
	prefix := make([]Value, 0, bestK)
	for i := 0; i < bestK; i++ {
		v := eq[def.Cols[i]]
		prefix = append(prefix, v.Clone())
	}
	return &indexUse{defIndex: bestDef, nprefix: bestK, prefix: prefix}, nil
}

func (s *SQL) planVectorUse(schema *TableSchema, alias string, sel *Select) (*vectorUse, error) {
	if len(sel.From) != 1 {
		return nil, nil
	}
	if sel.Distinct || len(sel.GroupBy) > 0 || sel.Having != nil || sel.ForUpdate {
		return nil, nil
	}
	if len(sel.OrderBy) == 0 {
		return nil, nil
	}
	if sel.Limit == nil {
		return nil, nil
	}
	if *sel.Limit < 0 {
		return nil, nil
	}
	ob := &sel.OrderBy[0]
	if ob.Desc {
		return nil, nil
	}
	if ob.E.Kind != ExprKindFunc {
		return nil, nil
	}
	f := ob.E.Func
	metric, ok := VecDistanceFunc(f.Name)
	if !ok {
		return nil, nil
	}
	if len(f.Args) != 2 {
		return nil, nil
	}
	var empty Scope
	colName := ""
	hasCol := false
	for _, a := range f.Args {
		if a.Kind == ExprKindColumn {
			if a.Column.Table != nil && *a.Column.Table != alias {
				return nil, nil
			}
			if hasCol {
				return nil, nil
			}
			colName = a.Column.Name
			hasCol = true
		}
	}
	if !hasCol {
		return nil, nil
	}
	ci, ok := schema.ColIndex(colName)
	if !ok {
		return nil, nil
	}
	if schema.Cols[ci].CType != ColTypeVector {
		return nil, nil
	}
	var probe []byte
	for _, a := range f.Args {
		if a.Kind == ExprKindColumn {
			continue
		}
		cv, err := EvalExpr(a, &empty)
		if err != nil {
			return nil, nil
		}
		if cv.Kind != ValueText {
			return nil, nil
		}
		dims := schema.Cols[ci].VecDims
		enc, err := vec.ParseText(string(cv.Text), &dims)
		if err != nil {
			return nil, nil
		}
		probe = enc
	}
	if probe == nil {
		return nil, nil
	}
	for di := range schema.Indexes {
		def := &schema.Indexes[di]
		vd := def.Vector
		if vd == nil {
			continue
		}
		if vd.Metric != metric {
			continue
		}
		if len(def.Cols) != 1 {
			continue
		}
		dci, ok := schema.ColIndex(def.Cols[0])
		if !ok || dci != ci {
			continue
		}
		return &vectorUse{defIndex: di, query: probe}, nil
	}
	return nil, nil
}

// ---- scanning, rows, render ----

func decodeScope(schema *TableSchema, raw []byte) (Scope, error) {
	pos := 0
	n, err := readUvarint(raw, &pos)
	if err != nil {
		return Scope{}, err
	}
	if n != uint64(len(schema.Cols)) {
		return Scope{}, ErrCorruption
	}
	bindings := make([]Binding, int(n))
	for i := 0; i < int(n); i++ {
		v, err := DecodeValue(raw, &pos)
		if err != nil {
			return Scope{}, err
		}
		bindings[i] = Binding{
			Table: schema.Name,
			Col:   schema.Cols[i].Name,
			Val:   v,
		}
	}
	return Scope{Bindings: bindings}, nil
}

func scopeRow(scope *Scope, ncols int) ([]Value, error) {
	if len(scope.Bindings) != ncols {
		return nil, ErrCorruption
	}
	row := make([]Value, ncols)
	for i := range row {
		row[i] = scope.Bindings[i].Val.Clone()
	}
	return row, nil
}

func (s *SQL) scanTable(schema *TableSchema, use *indexUse, vuse *vectorUse) ([]Scope, error) {
	out := make([]Scope, 0)
	if use != nil {
		if use.defIndex < 0 || use.defIndex >= len(schema.Indexes) {
			return nil, ErrCorruption
		}
		def := &schema.Indexes[use.defIndex]
		pfx, err := IndexPrefix(schema.Name, def, use.prefix)
		if err != nil {
			return nil, err
		}
		hits, err := s.sScan(pfx)
		if err != nil {
			return nil, err
		}
		for i := range hits {
			row, ok, err := s.sGet(hits[i].Value)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, ErrCorruption
			}
			sc, err := decodeScope(schema, row)
			if err != nil {
				return nil, err
			}
			out = append(out, sc)
		}
		if len(out) == 0 {
			// No rows matched the seek. Run the sequential scan instead so
			// residual WHERE predicates (type errors, divide-by-zero, ...)
			// are still evaluated rather than hidden by an empty index path.
			return s.scanTable(schema, nil, nil)
		}
		return out, nil
	}
	if vuse != nil {
		if vuse.defIndex < 0 || vuse.defIndex >= len(schema.Indexes) {
			return nil, ErrCorruption
		}
		def := &schema.Indexes[vuse.defIndex]
		vd := def.Vector
		if vd == nil {
			return nil, ErrCorruption
		}
		cents, err := s.loadVectorCentroids(schema, def)
		if err != nil {
			return nil, err
		}
		qd, err := vec.Decode(vuse.query)
		if err != nil {
			return nil, sqlVecErr(err)
		}
		qrow := make([]float32, int(qd.Dims))
		for i := range qrow {
			qrow[i] = qd.At(i)
		}
		lists, err := vec.NearestLists(vd.Metric, cents, qrow, vd.NProbe)
		if err != nil {
			return nil, sqlVecErr(err)
		}
		nullPfx := vec.PostingPrefix(schema.Name, def.Name, vec.NullList)
		nullHits, err := s.sScan(nullPfx)
		if err != nil {
			return nil, err
		}
		for i := range nullHits {
			row, ok, err := s.sGet(nullHits[i].Value)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, ErrCorruption
			}
			sc, err := decodeScope(schema, row)
			if err != nil {
				return nil, err
			}
			out = append(out, sc)
		}
		for _, li := range lists {
			pfx := vec.PostingPrefix(schema.Name, def.Name, li)
			hits, err := s.sScan(pfx)
			if err != nil {
				return nil, err
			}
			for i := range hits {
				row, ok, err := s.sGet(hits[i].Value)
				if err != nil {
					return nil, err
				}
				if !ok {
					return nil, ErrCorruption
				}
				sc, err := decodeScope(schema, row)
				if err != nil {
					return nil, err
				}
				out = append(out, sc)
			}
		}
		s.db.NoteVectorScan(len(out))
		return out, nil
	}
	pfx, err := RowPrefix(schema.Name)
	if err != nil {
		return nil, err
	}
	kvs, err := s.sScan(pfx)
	if err != nil {
		return nil, err
	}
	for i := range kvs {
		sc, err := decodeScope(schema, kvs[i].Value)
		if err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, nil
}

func (s *SQL) loadVectorCentroids(schema *TableSchema, def *IndexDef) ([][]float32, error) {
	vd := def.Vector
	if vd == nil || len(def.Cols) == 0 {
		return nil, ErrCorruption
	}
	ci, ok := schema.ColIndex(def.Cols[0])
	if !ok {
		return nil, ErrCorruption
	}
	dims := schema.Cols[ci].VecDims
	ck := vec.CentroidsKey(schema.Name, def.Name)
	if s.txn != nil {
		if err := s.txn.NoteReadKey(ck); err != nil {
			return nil, translateTxnErr(err)
		}
	}
	raw, ok, err := s.sGet(ck)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrCorruption
	}
	cents, err := vec.DecodeCentroids(raw, dims, vd.Lists, vd.Quant)
	if err != nil {
		return nil, sqlVecErr(err)
	}
	return cents, nil
}

func buildVectorPosting(schema *TableSchema, def *IndexDef, centroids [][]float32, row []Value) (vectorPosting, error) {
	vd := def.Vector
	if vd == nil || len(def.Cols) == 0 {
		return vectorPosting{}, ErrCorruption
	}
	ci, ok := schema.ColIndex(def.Cols[0])
	if !ok {
		return vectorPosting{}, ErrCorruption
	}
	if schema.PKIndex < 0 || schema.PKIndex >= len(row) || ci >= len(row) {
		return vectorPosting{}, ErrCorruption
	}
	v := row[ci]
	if v.Kind != ValueNull && v.Kind != ValueVec {
		return vectorPosting{}, ErrCorruption
	}
	pkenc, err := EncodeOrdered(nil, &row[schema.PKIndex])
	if err != nil {
		return vectorPosting{}, err
	}
	rowkey, err := RowKey(schema.Name, &row[schema.PKIndex])
	if err != nil {
		return vectorPosting{}, err
	}
	if v.Kind == ValueNull {
		key := vec.PostingKey(schema.Name, def.Name, vec.NullList, pkenc)
		return vectorPosting{key: key, rowkey: rowkey}, nil
	}
	d, err := vec.Decode(v.Vec)
	if err != nil {
		return vectorPosting{}, sqlVecErr(err)
	}
	if d.Dims != schema.Cols[ci].VecDims {
		return vectorPosting{}, ErrDimensionMismatch
	}
	frow := make([]float32, int(d.Dims))
	for i := range frow {
		frow[i] = d.At(i)
	}
	list, err := vec.Assign(vd.Metric, centroids, frow)
	if err != nil {
		return vectorPosting{}, sqlVecErr(err)
	}
	key := vec.PostingKey(schema.Name, def.Name, list, pkenc)
	return vectorPosting{key: key, rowkey: rowkey}, nil
}

func renderLiteral(v *Value) (string, error) {
	switch v.Kind {
	case ValueNull:
		return "NULL", nil
	case ValueInteger:
		return strconv.FormatInt(v.Integer, 10), nil
	case ValueReal:
		return strconv.FormatFloat(v.Real, 'f', -1, 64), nil
	case ValueText:
		var b strings.Builder
		b.WriteByte('\'')
		for _, c := range v.Text {
			if c == '\'' {
				b.WriteByte('\'')
			}
			b.WriteByte(c)
		}
		b.WriteByte('\'')
		return b.String(), nil
	case ValueBlob:
		const hexDigits = "0123456789ABCDEF"
		var b strings.Builder
		b.WriteString("X'")
		for _, c := range v.Blob {
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0xF])
		}
		b.WriteByte('\'')
		return b.String(), nil
	case ValueVec:
		rendered, err := RenderVec(v.Vec)
		if err != nil {
			return "", err
		}
		return "'" + string(rendered) + "'", nil
	default:
		return "", ErrCorruption
	}
}

func renderCreate(schema *TableSchema) (string, error) {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(schema.Name)
	b.WriteString(" (")
	for i := range schema.Cols {
		if i > 0 {
			b.WriteString(", ")
		}
		c := &schema.Cols[i]
		b.WriteString(c.Name)
		b.WriteByte(' ')
		switch c.CType {
		case ColTypeInteger:
			b.WriteString("INTEGER")
		case ColTypeReal:
			b.WriteString("REAL")
		case ColTypeText:
			b.WriteString("TEXT")
		case ColTypeBlob:
			b.WriteString("BLOB")
		case ColTypeVector:
			b.WriteString("VECTOR")
		}
		if c.CType == ColTypeVector {
			b.WriteByte('(')
			b.WriteString(strconv.FormatUint(uint64(c.VecDims), 10))
			b.WriteByte(')')
		}
		if c.PK {
			b.WriteString(" PRIMARY KEY")
		}
		if c.NotNull && !c.PK {
			b.WriteString(" NOT NULL")
		}
		if c.Default != nil {
			b.WriteString(" DEFAULT ")
			lit, err := renderLiteral(c.Default)
			if err != nil {
				return "", err
			}
			b.WriteString(lit)
		}
	}
	b.WriteByte(')')
	return b.String(), nil
}
