package sql

import (
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/summer-boythink/furnacedb/vec"
)

// Parse errors.
var (
	// ErrParse is the base class for all parser errors.
	ErrParse = errors.New("sql: parse error")
	// ErrUnexpectedToken reports a token that does not fit the grammar.
	ErrUnexpectedToken = fmt.Errorf("%w: unexpected token", ErrParse)
	// ErrUnexpectedEof reports input ending where a token was required.
	ErrUnexpectedEof = fmt.Errorf("%w: unexpected eof", ErrParse)
	// ErrBadLiteral reports an out-of-range or malformed literal in a
	// grammatically valid position.
	ErrBadLiteral = fmt.Errorf("%w: bad literal", ErrParse)
	// ErrEmptyStatement reports an empty statement (or only semicolons).
	ErrEmptyStatement = fmt.Errorf("%w: empty statement", ErrParse)
)

// ColType is the declared storage type of a table column (synonyms are
// folded at parse time).
type ColType uint8

// Column storage types.
const (
	ColTypeInteger ColType = iota + 1
	ColTypeReal
	ColTypeText
	ColTypeBlob
	ColTypeVector
)

// LiteralKind identifies which field of a Literal is populated.
type LiteralKind uint8

// Literal variants.
const (
	LiteralNull LiteralKind = iota
	LiteralInteger
	LiteralReal
	LiteralText
	LiteralBlob
)

// Literal is a SQL literal value: NULL, integer, real, text or blob.
type Literal struct {
	Kind    LiteralKind
	Integer int64
	Real    float64
	Text    string
	Blob    []byte
}

// ColDef is one column definition in CREATE TABLE.
type ColDef struct {
	Name    string
	CType   ColType
	VecDims uint16 // >0 iff CType == ColTypeVector
	NotNull bool
	PK      bool
	Default *Literal
}

// BinOp identifies a binary expression operator.
type BinOp uint8

// Binary operators.
const (
	BinOpAdd BinOp = iota + 1
	BinOpSub
	BinOpMul
	BinOpDiv
	BinOpMod
	BinOpConcat
	BinOpEq
	BinOpNeq
	BinOpLt
	BinOpLte
	BinOpGt
	BinOpGte
	BinOpAnd
	BinOpOr
	BinOpLike
	BinOpNotLike
)

// UnOp identifies a unary expression operator.
type UnOp uint8

// Unary operators.
const (
	UnOpNeg UnOp = iota + 1
	UnOpNot
)

// AggFunc identifies an aggregate function.
type AggFunc uint8

// Aggregate functions.
const (
	AggCount AggFunc = iota + 1
	AggSum
	AggMin
	AggMax
	AggAvg
)

// ExprKind identifies the active variant of an Expr.
type ExprKind uint8

// Expression variants.
const (
	ExprKindLiteral ExprKind = iota + 1
	ExprKindColumn
	ExprKindStar
	ExprKindTableStar
	ExprKindUnary
	ExprKindBinary
	ExprKindIsNull
	ExprKindIsNotNull
	ExprKindBetween
	ExprKindInList
	ExprKindFunc
	ExprKindAgg
)

// Expr is an expression node. ExprKind selects which field is populated.
type Expr struct {
	Kind ExprKind

	Literal   Literal
	Column    ColumnRef
	TableStar string
	Unary     *UnaryExpr
	Binary    *BinaryExpr
	IsNull    *Expr
	IsNotNull *Expr
	Between   *BetweenExpr
	InList    *InListExpr
	Func      *FuncCall
	Agg       *AggExpr
}

// UnaryExpr is a unary operation over E.
type UnaryExpr struct {
	Op UnOp
	E  *Expr
}

// BinaryExpr is a binary operation over L and R.
type BinaryExpr struct {
	Op BinOp
	L  *Expr
	R  *Expr
}

// BetweenExpr is `E [NOT] BETWEEN Lo AND Hi`.
type BetweenExpr struct {
	E   *Expr
	Lo  *Expr
	Hi  *Expr
	Not bool
}

// InListExpr is `E [NOT] IN (List...)`.
type InListExpr struct {
	E    *Expr
	List []*Expr
	Not  bool
}

// FuncCall is a scalar function call.
type FuncCall struct {
	Name string
	Args []*Expr
}

// AggExpr is an aggregate call: COUNT(*) has Arg == nil and Star == true;
// all other aggregates carry exactly one Arg.
type AggExpr struct {
	Func AggFunc
	Arg  *Expr
	Star bool
}

// ColumnRef is a possibly-qualified column reference.
type ColumnRef struct {
	Table *string
	Name  string
}

// SelectItemKind identifies the active variant of a SelectItem.
type SelectItemKind uint8

// Select-item variants.
const (
	SelectItemStar SelectItemKind = iota + 1
	SelectItemTableStar
	SelectItemExpr
)

// SelectItem is one item in a SELECT list.
type SelectItem struct {
	Kind      SelectItemKind
	TableStar string // SelectItemTableStar
	E         *Expr  // SelectItemExpr
	Alias     *string
}

// Join is `[INNER] JOIN Table [AS alias] ON On`.
type Join struct {
	Table string
	Alias *string
	On    *Expr
}

// TableRef is a FROM entry with its chained joins.
type TableRef struct {
	Table string
	Alias *string
	Joins []Join
}

// OrderItem is one ORDER BY key.
type OrderItem struct {
	E    *Expr
	Desc bool
}

// Select is a full SELECT statement (also the source of INSERT..SELECT).
type Select struct {
	Distinct    bool
	Items       []SelectItem
	From        []TableRef
	WhereClause *Expr
	GroupBy     []*Expr
	Having      *Expr
	OrderBy     []OrderItem
	Limit       *int64
	Offset      *int64
	ForUpdate   bool
}

// CreateTable is `CREATE TABLE [IF NOT EXISTS] Name (Cols...)`.
type CreateTable struct {
	Name        string
	Cols        []ColDef
	IfNotExists bool
}

// Insert is `INSERT INTO Table [(Cols)] VALUES ... | SELECT ...`. Cols is
// nil when no column list was written; non-nil (possibly empty) when a
// parenthesized list was present. Select is nil for VALUES forms.
type Insert struct {
	Table  string
	Cols   []string
	Rows   [][]*Expr
	Select *Select
}

// SetClause is one `Col = E` assignment in UPDATE.
type SetClause struct {
	Col string
	E   *Expr
}

// Update is `UPDATE Table [[AS] Alias] SET Sets... [WHERE WhereClause]`.
type Update struct {
	Table       string
	Alias       *string
	Sets        []SetClause
	WhereClause *Expr
}

// Delete is `DELETE FROM Table [[AS] Alias] [WHERE WhereClause]`.
type Delete struct {
	Table       string
	Alias       *string
	WhereClause *Expr
}

// DropTable is `DROP TABLE [IF EXISTS] Name`.
type DropTable struct {
	Name     string
	IfExists bool
}

// CreateIndex is `CREATE [UNIQUE] INDEX [IF NOT EXISTS] Name ON Table (Cols)`.
type CreateIndex struct {
	Unique      bool
	Name        string
	Table       string
	Cols        []string
	IfNotExists bool
}

// DropIndex is `DROP INDEX [IF EXISTS] Name`.
type DropIndex struct {
	Name     string
	IfExists bool
}

// Explain is an EXPLAIN target: a planned SELECT plus whether to execute it
// (ANALYZE).
type Explain struct {
	Sel     *Select
	Analyze bool
}

// CreateVectorIndex is an IVF vector index definition (single vector column;
// never unique).
type CreateVectorIndex struct {
	Name        string
	Table       string
	Col         string
	Lists       uint32
	NProbe      uint32
	Metric      vec.Metric
	Quant       vec.Quant
	IfNotExists bool
}

// Reindex is the target of a REINDEX statement.
type Reindex struct {
	Name string
}

// StmtKind identifies the active variant of a Stmt.
type StmtKind uint8

// Statement variants.
const (
	StmtCreateTable StmtKind = iota + 1
	StmtDropTable
	StmtBegin
	StmtCommit
	StmtRollback
	StmtSavepoint
	StmtRollbackTo
	StmtReleaseSP
	StmtCreateIndex
	StmtDropIndex
	StmtCreateVectorIndex
	StmtReindex
	StmtExplain
	StmtInsert
	StmtUpdate
	StmtDelete
	StmtSelect
)

// Stmt is one parsed SQL statement. StmtKind selects the populated field.
type Stmt struct {
	Kind StmtKind

	CreateTable       *CreateTable
	DropTable         *DropTable
	Savepoint         string
	RollbackTo        string
	ReleaseSP         string
	CreateIndex       *CreateIndex
	DropIndex         *DropIndex
	CreateVectorIndex *CreateVectorIndex
	Reindex           *Reindex
	Explain           *Explain
	Insert            *Insert
	Update            *Update
	Delete            *Delete
	Select            *Select
}

// Parsed is one parsed statement.
type Parsed struct {
	Stmt Stmt
}

type parser struct {
	toks []Token
	pos  int
}

func (p *parser) peek() Token {
	if p.pos >= len(p.toks) {
		return Token{Kind: TokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) next() Token {
	t := p.peek()
	if t.Kind != TokEOF {
		p.pos++
	}
	return t
}

func (p *parser) at(k TokenKind) bool { return p.peek().Kind == k }

func (p *parser) eat(k TokenKind) bool {
	if p.at(k) {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expect(k TokenKind) (Token, error) {
	if p.peek().Kind == TokEOF {
		return Token{}, ErrUnexpectedEof
	}
	if p.peek().Kind != k {
		return Token{}, ErrUnexpectedToken
	}
	return p.next(), nil
}

func (p *parser) parseIdent() (string, error) {
	t, err := p.expect(TokIdent)
	if err != nil {
		return "", err
	}
	return t.Span, nil
}

func (p *parser) parseOptAlias() (*string, error) {
	if p.eat(TokKwAs) {
		name, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		return &name, nil
	}
	if p.at(TokIdent) {
		s := p.next().Span
		return &s, nil
	}
	return nil, nil
}

// Parse parses one statement from sql. One trailing semicolon is allowed;
// nothing may follow it. Empty input returns ErrEmptyStatement.
func Parse(sql string) (*Parsed, error) {
	toks, err := Lex(sql)
	if err != nil {
		return nil, err
	}
	p := parser{toks: toks}
	if p.at(TokEOF) || p.at(TokSemicolon) {
		return nil, ErrEmptyStatement
	}
	stmt, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	_ = p.eat(TokSemicolon)
	if !p.at(TokEOF) {
		return nil, ErrUnexpectedToken
	}
	return &Parsed{Stmt: stmt}, nil
}

// ParseOne parses one statement from a token stream (produced by Lex),
// leaving trailing tokens in place and advancing *pos. It returns
// ErrEmptyStatement when the next token is EOF.
func ParseOne(toks []Token, pos *int) (*Parsed, error) {
	p := parser{toks: toks, pos: *pos}
	if p.at(TokEOF) {
		return nil, ErrEmptyStatement
	}
	stmt, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	*pos = p.pos
	return &Parsed{Stmt: stmt}, nil
}

func (p *parser) parseStmt() (Stmt, error) {
	t := p.peek()
	switch t.Kind {
	case TokKwCreate:
		// CREATE [UNIQUE] INDEX ... vs CREATE TABLE ...
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwUnique {
			_ = p.next()
			_ = p.next()
			ci, err := p.parseCreateIndex(true)
			if err != nil {
				return Stmt{}, err
			}
			return Stmt{Kind: StmtCreateIndex, CreateIndex: ci}, nil
		}
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwIndex {
			_ = p.next()
			ci, err := p.parseCreateIndex(false)
			if err != nil {
				return Stmt{}, err
			}
			return Stmt{Kind: StmtCreateIndex, CreateIndex: ci}, nil
		}
		// CREATE VECTOR INDEX ... (both contextual idents, no keywords).
		if p.pos+2 < len(p.toks) &&
			p.toks[p.pos+1].Kind == TokIdent && !p.toks[p.pos+1].Quoted &&
			asciiEqualFold(p.toks[p.pos+1].Span, "vector") &&
			p.toks[p.pos+2].Kind == TokKwIndex {
			_ = p.next()
			cvi, err := p.parseCreateVectorIndex()
			if err != nil {
				return Stmt{}, err
			}
			return Stmt{Kind: StmtCreateVectorIndex, CreateVectorIndex: cvi}, nil
		}
		ct, err := p.parseCreateTable()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtCreateTable, CreateTable: ct}, nil
	case TokKwDrop:
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwIndex {
			di, err := p.parseDropIndex()
			if err != nil {
				return Stmt{}, err
			}
			return Stmt{Kind: StmtDropIndex, DropIndex: di}, nil
		}
		dt, err := p.parseDropTable()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtDropTable, DropTable: dt}, nil
	case TokKwInsert:
		ins, err := p.parseInsert()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtInsert, Insert: ins}, nil
	case TokKwUpdate:
		u, err := p.parseUpdate()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtUpdate, Update: u}, nil
	case TokKwDelete:
		d, err := p.parseDelete()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtDelete, Delete: d}, nil
	case TokKwBegin:
		_ = p.next()
		_ = p.eat(TokKwTransaction)
		return Stmt{Kind: StmtBegin}, nil
	case TokKwCommit:
		_ = p.next()
		_ = p.eat(TokKwTransaction)
		return Stmt{Kind: StmtCommit}, nil
	case TokKwRollback:
		_ = p.next()
		if p.peek().Kind == TokIdent && asciiEqualFold(p.peek().Span, "to") {
			_ = p.next()
			name, err := p.parseIdent()
			if err != nil {
				return Stmt{}, err
			}
			return Stmt{Kind: StmtRollbackTo, RollbackTo: name}, nil
		}
		_ = p.eat(TokKwTransaction)
		return Stmt{Kind: StmtRollback}, nil
	case TokKwSavepoint:
		_ = p.next()
		name, err := p.parseIdent()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtSavepoint, Savepoint: name}, nil
	case TokKwExplain:
		_ = p.next()
		// Optional contextual ANALYZE (not a keyword).
		analyze := false
		if p.peek().Kind == TokIdent && !p.peek().Quoted && asciiEqualFold(p.peek().Span, "analyze") {
			_ = p.next()
			analyze = true
		}
		sel, err := p.parseSelect()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtExplain, Explain: &Explain{Sel: sel, Analyze: analyze}}, nil
	case TokKwRelease:
		_ = p.next()
		// Optional SAVEPOINT keyword (Postgres-compatible).
		if p.peek().Kind == TokKwSavepoint {
			_ = p.next()
		}
		name, err := p.parseIdent()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtReleaseSP, ReleaseSP: name}, nil
	case TokKwSelect, TokLParen:
		sel, err := p.parseSelect()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtSelect, Select: sel}, nil
	case TokIdent:
		// REINDEX is a contextual keyword (plain ident): `REINDEX INDEX name`.
		if !asciiEqualFold(t.Span, "reindex") {
			return Stmt{}, ErrUnexpectedToken
		}
		_ = p.next()
		r, err := p.parseReindex()
		if err != nil {
			return Stmt{}, err
		}
		return Stmt{Kind: StmtReindex, Reindex: r}, nil
	default:
		return Stmt{}, ErrUnexpectedToken
	}
}

// ParsedColType is a parsed column type plus vector dimensions (0 unless
// vector).
type ParsedColType struct {
	CType   ColType
	VecDims uint16
}

func (p *parser) parseColType() (ParsedColType, error) {
	t, err := p.expect(TokIdent)
	if err != nil {
		return ParsedColType{}, err
	}
	switch {
	case asciiEqualFold(t.Span, "integer"), asciiEqualFold(t.Span, "int"):
		return ParsedColType{CType: ColTypeInteger}, nil
	case asciiEqualFold(t.Span, "real"), asciiEqualFold(t.Span, "float"), asciiEqualFold(t.Span, "double"):
		return ParsedColType{CType: ColTypeReal}, nil
	case asciiEqualFold(t.Span, "text"), asciiEqualFold(t.Span, "varchar"), asciiEqualFold(t.Span, "char"), asciiEqualFold(t.Span, "string"):
		return ParsedColType{CType: ColTypeText}, nil
	case asciiEqualFold(t.Span, "blob"):
		return ParsedColType{CType: ColTypeBlob}, nil
	case asciiEqualFold(t.Span, "vector"):
		// VECTOR(n): dimensions are mandatory and range-checked here so a
		// bare VECTOR or VECTOR(0) fails at parse time, loudly.
		if _, err := p.expect(TokLParen); err != nil {
			return ParsedColType{}, err
		}
		dt, err := p.expect(TokInteger)
		if err != nil {
			return ParsedColType{}, err
		}
		dims, err := strconv.ParseUint(dt.Span, 10, 32)
		if err != nil {
			return ParsedColType{}, ErrBadLiteral
		}
		if _, err := p.expect(TokRParen); err != nil {
			return ParsedColType{}, err
		}
		if dims == 0 || dims > uint64(vecMaxDims()) {
			return ParsedColType{}, ErrBadLiteral
		}
		return ParsedColType{CType: ColTypeVector, VecDims: uint16(dims)}, nil
	default:
		return ParsedColType{}, ErrUnexpectedToken
	}
}

func (p *parser) parseLiteral() (Literal, error) {
	t := p.next()
	switch t.Kind {
	case TokKwNull:
		return Literal{Kind: LiteralNull}, nil
	case TokInteger:
		v, err := strconv.ParseInt(t.Span, 10, 64)
		if err != nil {
			return Literal{}, ErrBadLiteral
		}
		return Literal{Kind: LiteralInteger, Integer: v}, nil
	case TokReal:
		v, err := strconv.ParseFloat(t.Span, 64)
		if err != nil {
			return Literal{}, ErrBadLiteral
		}
		return Literal{Kind: LiteralReal, Real: v}, nil
	case TokText:
		return Literal{Kind: LiteralText, Text: UnescapeText(t.Span)}, nil
	case TokBlob:
		b, err := DecodeBlob(t.Span)
		if err != nil {
			return Literal{}, err
		}
		return Literal{Kind: LiteralBlob, Blob: b}, nil
	default:
		return Literal{}, ErrUnexpectedToken
	}
}

func isLiteralStart(k TokenKind) bool {
	return k == TokKwNull || k == TokInteger || k == TokReal || k == TokText || k == TokBlob
}

func (p *parser) parseCreateIndex(unique bool) (*CreateIndex, error) {
	// CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (cols).
	// (Dispatcher already consumed CREATE [+ UNIQUE].)
	if _, err := p.expect(TokKwIndex); err != nil {
		return nil, err
	}
	ine := false
	if p.peek().Kind == TokIdent && !p.peek().Quoted && asciiEqualFold(p.peek().Span, "if") {
		_ = p.next()
		if _, err := p.expect(TokKwNot); err != nil {
			return nil, err
		}
		ex, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(ex.Span, "exists") {
			return nil, ErrUnexpectedToken
		}
		ine = true
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	// ON is a keyword (JOIN ... ON); accept it directly.
	if !p.eat(TokKwOn) {
		on, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(on.Span, "on") {
			return nil, ErrUnexpectedToken
		}
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	cols := make([]string, 0, 2)
	for {
		c, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		cols = append(cols, c)
		if !p.eat(TokComma) {
			break
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	if len(cols) == 0 || len(cols) > 32 {
		return nil, ErrUnexpectedToken
	}
	// Duplicate columns rejected (ambiguous prefix semantics).
	for a := 0; a < len(cols); a++ {
		for b := a + 1; b < len(cols); b++ {
			if cols[a] == cols[b] {
				return nil, ErrUnexpectedToken
			}
		}
	}
	return &CreateIndex{
		Unique:      unique,
		Name:        name,
		Table:       table,
		Cols:        cols,
		IfNotExists: ine,
	}, nil
}

// eatWord eats a contextual (unquoted ident) keyword case-insensitively.
func (p *parser) eatWord(word string) bool {
	t := p.peek()
	if t.Kind != TokIdent || t.Quoted {
		return false
	}
	if !asciiEqualFold(t.Span, word) {
		return false
	}
	_ = p.next()
	return true
}

func (p *parser) parseCreateVectorIndex() (*CreateVectorIndex, error) {
	// CREATE VECTOR INDEX [IF NOT EXISTS] name ON table (col)
	//   [LISTS n] [METRIC name] [NPROBE k] [QUANTIZE name]
	// (Dispatcher already consumed CREATE; VECTOR/INDEX are contextual.)
	if !p.eatWord("vector") {
		return nil, ErrUnexpectedToken
	}
	if _, err := p.expect(TokKwIndex); err != nil {
		return nil, err
	}
	ine := false
	if p.eatWord("if") {
		if _, err := p.expect(TokKwNot); err != nil {
			return nil, err
		}
		ex, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(ex.Span, "exists") {
			return nil, ErrUnexpectedToken
		}
		ine = true
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if !p.eat(TokKwOn) {
		on, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(on.Span, "on") {
			return nil, ErrUnexpectedToken
		}
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	col, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	// Single vector column only (multi-column similarity is out of scope).
	lists := uint32(8)
	var nprobe *uint32
	metric := defaultVecMetric()
	quant := defaultVecQuant()
	seenLists := false
	seenMetric := false
	seenNProbe := false
	seenQuant := false
	for {
		if p.eatWord("lists") {
			if seenLists {
				return nil, ErrUnexpectedToken
			}
			seenLists = true
			t, err := p.expect(TokInteger)
			if err != nil {
				return nil, err
			}
			n, err := strconv.ParseUint(t.Span, 10, 32)
			if err != nil {
				return nil, ErrBadLiteral
			}
			if n == 0 || n > uint64(vecMaxLists()) {
				return nil, ErrBadLiteral
			}
			lists = uint32(n)
		} else if p.eatWord("metric") {
			if seenMetric {
				return nil, ErrUnexpectedToken
			}
			seenMetric = true
			t, err := p.expect(TokIdent)
			if err != nil {
				return nil, err
			}
			m, ok := parseVecMetric(t.Span)
			if !ok {
				return nil, ErrBadLiteral
			}
			metric = m
		} else if p.eatWord("nprobe") {
			if seenNProbe {
				return nil, ErrUnexpectedToken
			}
			seenNProbe = true
			t, err := p.expect(TokInteger)
			if err != nil {
				return nil, err
			}
			n, err := strconv.ParseUint(t.Span, 10, 32)
			if err != nil {
				return nil, ErrBadLiteral
			}
			v := uint32(n)
			nprobe = &v
		} else if p.eatWord("quantize") {
			if seenQuant {
				return nil, ErrUnexpectedToken
			}
			seenQuant = true
			t, err := p.expect(TokIdent)
			if err != nil {
				return nil, err
			}
			q, ok := parseVecQuant(t.Span)
			if !ok {
				return nil, ErrBadLiteral
			}
			quant = q
		} else {
			break
		}
	}
	np := min(lists, 4)
	if nprobe != nil {
		np = *nprobe
	}
	if np == 0 || np > lists {
		return nil, ErrBadLiteral
	}
	return &CreateVectorIndex{
		Name:        name,
		Table:       table,
		Col:         col,
		Lists:       lists,
		NProbe:      np,
		Metric:      metric,
		Quant:       quant,
		IfNotExists: ine,
	}, nil
}

func (p *parser) parseReindex() (*Reindex, error) {
	// REINDEX INDEX name (INDEX is the real keyword here).
	if _, err := p.expect(TokKwIndex); err != nil {
		return nil, err
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	return &Reindex{Name: name}, nil
}

func (p *parser) parseDropIndex() (*DropIndex, error) {
	if _, err := p.expect(TokKwDrop); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwIndex); err != nil {
		return nil, err
	}
	ie := false
	if p.peek().Kind == TokIdent && !p.peek().Quoted && asciiEqualFold(p.peek().Span, "if") {
		_ = p.next()
		ex, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(ex.Span, "exists") {
			return nil, ErrUnexpectedToken
		}
		ie = true
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	return &DropIndex{Name: name, IfExists: ie}, nil
}

func (p *parser) parseCreateTable() (*CreateTable, error) {
	if _, err := p.expect(TokKwCreate); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwTable); err != nil {
		return nil, err
	}
	// Optional IF NOT EXISTS (EXISTS lexes as a plain ident; quoted "if"
	// stays a table name).
	ine := false
	if p.peek().Kind == TokIdent && !p.peek().Quoted && asciiEqualFold(p.peek().Span, "if") {
		_ = p.next()
		if _, err := p.expect(TokKwNot); err != nil {
			return nil, err
		}
		ex, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(ex.Span, "exists") {
			return nil, ErrUnexpectedToken
		}
		ine = true
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	cols := make([]ColDef, 0, 4)
	var tablePK *string
	first := true
	for !p.eat(TokRParen) {
		if !first {
			if _, err := p.expect(TokComma); err != nil {
				return nil, err
			}
		}
		first = false
		if p.at(TokKwPrimary) {
			// Table-level PRIMARY KEY (col).
			_ = p.next()
			if _, err := p.expect(TokKwKey); err != nil {
				return nil, err
			}
			if _, err := p.expect(TokLParen); err != nil {
				return nil, err
			}
			if tablePK != nil {
				return nil, ErrUnexpectedToken
			}
			pkName, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			tablePK = &pkName
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			continue
		}
		cname, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		ctype, err := p.parseColType()
		if err != nil {
			return nil, err
		}
		notNull := false
		pk := false
		var def *Literal
		for {
			if p.eat(TokKwPrimary) {
				if _, err := p.expect(TokKwKey); err != nil {
					return nil, err
				}
				pk = true
				notNull = true
			} else if p.eat(TokKwNot) {
				if _, err := p.expect(TokKwNull); err != nil {
					return nil, err
				}
				notNull = true
			} else if p.at(TokKwNull) {
				_ = p.next() // explicit NULL = nullable, the default
			} else if p.eat(TokKwDefault) {
				if !isLiteralStart(p.peek().Kind) {
					return nil, ErrUnexpectedToken
				}
				// Unary minus on numeric defaults: -5.
				if p.at(TokMinus) {
					_ = p.next()
					lt := p.next()
					if lt.Kind == TokInteger {
						v, err := strconv.ParseInt(lt.Span, 10, 64)
						if err != nil || v == math.MinInt64 {
							return nil, ErrBadLiteral
						}
						lit := Literal{Kind: LiteralInteger, Integer: -v}
						def = &lit
					} else if lt.Kind == TokReal {
						v, err := strconv.ParseFloat(lt.Span, 64)
						if err != nil {
							return nil, ErrBadLiteral
						}
						lit := Literal{Kind: LiteralReal, Real: -v}
						def = &lit
					} else {
						return nil, ErrUnexpectedToken
					}
				} else {
					lit, err := p.parseLiteral()
					if err != nil {
						return nil, err
					}
					def = &lit
				}
			} else {
				break
			}
		}
		cols = append(cols, ColDef{
			Name:    cname,
			CType:   ctype.CType,
			VecDims: ctype.VecDims,
			NotNull: notNull,
			PK:      pk,
			Default: def,
		})
	}
	// Fold table-level PK into the column.
	if tablePK != nil {
		found := false
		for i := range cols {
			if cols[i].Name == *tablePK {
				if cols[i].PK {
					return nil, ErrUnexpectedToken // dual PK
				}
				cols[i].PK = true
				cols[i].NotNull = true
				found = true
			}
		}
		if !found {
			return nil, ErrUnexpectedToken
		}
	}
	if len(cols) == 0 {
		return nil, ErrUnexpectedToken
	}
	return &CreateTable{Name: name, Cols: cols, IfNotExists: ine}, nil
}

func (p *parser) parseDropTable() (*DropTable, error) {
	if _, err := p.expect(TokKwDrop); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwTable); err != nil {
		return nil, err
	}
	ie := false
	if p.peek().Kind == TokIdent && !p.peek().Quoted && asciiEqualFold(p.peek().Span, "if") {
		_ = p.next()
		// EXISTS is not a keyword, so accept ident "exists" here.
		t, err := p.expect(TokIdent)
		if err != nil {
			return nil, err
		}
		if !asciiEqualFold(t.Span, "exists") {
			return nil, ErrUnexpectedToken
		}
		ie = true
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	return &DropTable{Name: name, IfExists: ie}, nil
}

func (p *parser) parseInsert() (*Insert, error) {
	if _, err := p.expect(TokKwInsert); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwInto); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	var cols []string
	if p.eat(TokLParen) {
		list := make([]string, 0, 2)
		if !p.at(TokRParen) {
			for {
				c, err := p.parseIdent()
				if err != nil {
					return nil, err
				}
				list = append(list, c)
				if !p.eat(TokComma) {
					break
				}
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		cols = list
	}
	// INSERT..SELECT or VALUES.
	if p.at(TokKwSelect) {
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		return &Insert{Table: table, Cols: cols, Rows: [][]*Expr{}, Select: sel}, nil
	}
	if _, err := p.expect(TokKwValues); err != nil {
		return nil, err
	}
	rows := make([][]*Expr, 0, 2)
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		vals := make([]*Expr, 0, 4)
		if !p.at(TokRParen) {
			for {
				e, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				vals = append(vals, e)
				if !p.eat(TokComma) {
					break
				}
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		rows = append(rows, vals)
		if !p.eat(TokComma) {
			break
		}
	}
	return &Insert{Table: table, Cols: cols, Rows: rows, Select: nil}, nil
}

func (p *parser) parseUpdate() (*Update, error) {
	if _, err := p.expect(TokKwUpdate); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	alias, err := p.parseOptAlias()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwSet); err != nil {
		return nil, err
	}
	sets := make([]SetClause, 0, 2)
	for {
		col, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokEq); err != nil {
			return nil, err
		}
		e, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		sets = append(sets, SetClause{Col: col, E: e})
		if !p.eat(TokComma) {
			break
		}
	}
	if len(sets) == 0 {
		return nil, ErrUnexpectedToken
	}
	var where *Expr
	if p.eat(TokKwWhere) {
		where, err = p.parseOr()
		if err != nil {
			return nil, err
		}
	}
	return &Update{Table: table, Alias: alias, Sets: sets, WhereClause: where}, nil
}

func (p *parser) parseDelete() (*Delete, error) {
	if _, err := p.expect(TokKwDelete); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokKwFrom); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	alias, err := p.parseOptAlias()
	if err != nil {
		return nil, err
	}
	var where *Expr
	if p.eat(TokKwWhere) {
		where, err = p.parseOr()
		if err != nil {
			return nil, err
		}
	}
	return &Delete{Table: table, Alias: alias, WhereClause: where}, nil
}

func (p *parser) parseSelect() (*Select, error) {
	if _, err := p.expect(TokKwSelect); err != nil {
		return nil, err
	}
	distinct := p.eat(TokKwDistinct)
	items := make([]SelectItem, 0, 3)
	for {
		if p.eat(TokStar) {
			items = append(items, SelectItem{Kind: SelectItemStar})
		} else if p.at(TokIdent) && p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokDot {
			// Could be t.* or t.col: ident DOT (star|ident).
			tname := p.next().Span
			if _, err := p.expect(TokDot); err != nil {
				return nil, err
			}
			if p.eat(TokStar) {
				items = append(items, SelectItem{Kind: SelectItemTableStar, TableStar: tname})
			} else {
				cname, err := p.parseIdent()
				if err != nil {
					return nil, err
				}
				cref := &Expr{Kind: ExprKindColumn, Column: ColumnRef{Table: &tname, Name: cname}}
				alias, err := p.parseOptAlias()
				if err != nil {
					return nil, err
				}
				items = append(items, SelectItem{Kind: SelectItemExpr, E: cref, Alias: alias})
			}
		} else {
			e, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			alias, err := p.parseOptAlias()
			if err != nil {
				return nil, err
			}
			items = append(items, SelectItem{Kind: SelectItemExpr, E: e, Alias: alias})
		}
		if !p.eat(TokComma) {
			break
		}
	}
	if len(items) == 0 {
		return nil, ErrUnexpectedToken
	}
	from := make([]TableRef, 0, 1)
	if p.eat(TokKwFrom) {
		for {
			tr, err := p.parseTableRef()
			if err != nil {
				return nil, err
			}
			from = append(from, tr)
			if !p.eat(TokComma) {
				break
			}
		}
	}
	var where *Expr
	if p.eat(TokKwWhere) {
		var err error
		where, err = p.parseOr()
		if err != nil {
			return nil, err
		}
	}
	groupBy := []*Expr{}
	if p.eat(TokKwGroup) {
		if _, err := p.expect(TokKwBy); err != nil {
			return nil, err
		}
		gb := make([]*Expr, 0, 2)
		for {
			e, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			gb = append(gb, e)
			if !p.eat(TokComma) {
				break
			}
		}
		groupBy = gb
	}
	var having *Expr
	if p.eat(TokKwHaving) {
		var err error
		having, err = p.parseOr()
		if err != nil {
			return nil, err
		}
	}
	orderBy := []OrderItem{}
	if p.eat(TokKwOrder) {
		if _, err := p.expect(TokKwBy); err != nil {
			return nil, err
		}
		ob := make([]OrderItem, 0, 2)
		for {
			e, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.eat(TokKwDesc) {
				desc = true
			} else {
				_ = p.eat(TokKwAsc)
			}
			ob = append(ob, OrderItem{E: e, Desc: desc})
			if !p.eat(TokComma) {
				break
			}
		}
		orderBy = ob
	}
	var limit, offset *int64
	if p.eat(TokKwLimit) {
		l, err := p.parseLimitInt()
		if err != nil {
			return nil, err
		}
		limit = &l
		if p.eat(TokComma) {
			// MySQL form: LIMIT offset, count.
			offset = limit
			l2, err := p.parseLimitInt()
			if err != nil {
				return nil, err
			}
			limit = &l2
		} else if p.eat(TokKwOffset) {
			o, err := p.parseLimitInt()
			if err != nil {
				return nil, err
			}
			offset = &o
		}
	} else if p.eat(TokKwOffset) {
		o, err := p.parseLimitInt()
		if err != nil {
			return nil, err
		}
		offset = &o
	}
	forUpdate := false
	if p.eat(TokKwFor) {
		if _, err := p.expect(TokKwUpdate); err != nil {
			return nil, err
		}
		forUpdate = true
	}
	return &Select{
		Distinct:    distinct,
		Items:       items,
		From:        from,
		WhereClause: where,
		GroupBy:     groupBy,
		Having:      having,
		OrderBy:     orderBy,
		Limit:       limit,
		Offset:      offset,
		ForUpdate:   forUpdate,
	}, nil
}

func (p *parser) parseLimitInt() (int64, error) {
	neg := false
	if p.eat(TokMinus) {
		neg = true
	}
	t, err := p.expect(TokInteger)
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseInt(t.Span, 10, 64)
	if err != nil {
		return 0, ErrBadLiteral
	}
	if neg {
		if v == math.MinInt64 {
			return 0, ErrBadLiteral
		}
		return -v, nil
	}
	return v, nil
}

func (p *parser) parseTableRef() (TableRef, error) {
	table, err := p.parseIdent()
	if err != nil {
		return TableRef{}, err
	}
	alias, err := p.parseOptAlias()
	if err != nil {
		return TableRef{}, err
	}
	joins := make([]Join, 0, 1)
	for {
		_ = p.eat(TokKwInner) // optional INNER
		if !p.eat(TokKwJoin) {
			break
		}
		jt, err := p.parseIdent()
		if err != nil {
			return TableRef{}, err
		}
		ja, err := p.parseOptAlias()
		if err != nil {
			return TableRef{}, err
		}
		if _, err := p.expect(TokKwOn); err != nil {
			return TableRef{}, err
		}
		on, err := p.parseOr()
		if err != nil {
			return TableRef{}, err
		}
		joins = append(joins, Join{Table: jt, Alias: ja, On: on})
	}
	return TableRef{Table: table, Alias: alias, Joins: joins}, nil
}

// ---- expression precedence chain ----
// or -> and -> NOT -> predicate -> concat -> add -> mul -> unary -> primary

func (p *parser) parseOr() (*Expr, error) {
	l, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.eat(TokKwOr) {
		r, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpOr, L: l, R: r}}
	}
	return l, nil
}

func (p *parser) parseAnd() (*Expr, error) {
	l, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.eat(TokKwAnd) {
		r, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpAnd, L: l, R: r}}
	}
	return l, nil
}

func (p *parser) parseNot() (*Expr, error) {
	if p.eat(TokKwNot) {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &Expr{Kind: ExprKindUnary, Unary: &UnaryExpr{Op: UnOpNot, E: e}}, nil
	}
	return p.parsePredicate()
}

func (p *parser) parsePredicate() (*Expr, error) {
	l, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	for {
		if p.eat(TokEq) {
			r, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpEq, L: l, R: r}}
		} else if p.eat(TokNeq) {
			r, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpNeq, L: l, R: r}}
		} else if p.eat(TokLt) {
			// `< =` spaced pair (the lexer usually folds `<=` already).
			if p.eat(TokEq) {
				r, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpLte, L: l, R: r}}
			} else {
				r, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpLt, L: l, R: r}}
			}
		} else if p.eat(TokLte) {
			r, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpLte, L: l, R: r}}
		} else if p.eat(TokGt) {
			if p.eat(TokEq) {
				r, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpGte, L: l, R: r}}
			} else {
				r, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpGt, L: l, R: r}}
			}
		} else if p.eat(TokGte) {
			r, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpGte, L: l, R: r}}
		} else if p.eat(TokKwIs) {
			not := p.eat(TokKwNot)
			// IS [NOT] NULL only (no IS TRUE/FALSE/DISTINCT FROM).
			if _, err := p.expect(TokKwNull); err != nil {
				return nil, err
			}
			if not {
				l = &Expr{Kind: ExprKindIsNotNull, IsNotNull: l}
			} else {
				l = &Expr{Kind: ExprKindIsNull, IsNull: l}
			}
		} else if p.at(TokKwLike) || (p.at(TokKwNot) && p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwLike) {
			not := false
			if p.eat(TokKwNot) {
				not = true
			}
			if _, err := p.expect(TokKwLike); err != nil {
				return nil, err
			}
			pat, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			op := BinOpLike
			if not {
				op = BinOpNotLike
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: op, L: l, R: pat}}
		} else if p.at(TokKwBetween) || (p.at(TokKwNot) && p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwBetween) {
			not := false
			if p.eat(TokKwNot) {
				not = true
			}
			if _, err := p.expect(TokKwBetween); err != nil {
				return nil, err
			}
			lo, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokKwAnd); err != nil {
				return nil, err
			}
			hi, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBetween, Between: &BetweenExpr{E: l, Lo: lo, Hi: hi, Not: not}}
		} else if p.at(TokKwIn) || (p.at(TokKwNot) && p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokKwIn) {
			not := false
			if p.eat(TokKwNot) {
				not = true
			}
			if _, err := p.expect(TokKwIn); err != nil {
				return nil, err
			}
			if _, err := p.expect(TokLParen); err != nil {
				return nil, err
			}
			list := make([]*Expr, 0, 2)
			if !p.at(TokRParen) {
				for {
					e, err := p.parseConcat()
					if err != nil {
						return nil, err
					}
					list = append(list, e)
					if !p.eat(TokComma) {
						break
					}
				}
			}
			if _, err := p.expect(TokRParen); err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindInList, InList: &InListExpr{E: l, List: list, Not: not}}
		} else {
			break
		}
	}
	return l, nil
}

func (p *parser) parseConcat() (*Expr, error) {
	l, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	for p.eat(TokConcat) {
		r, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpConcat, L: l, R: r}}
	}
	return l, nil
}

func (p *parser) parseAdd() (*Expr, error) {
	l, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for {
		if p.eat(TokPlus) {
			r, err := p.parseMul()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpAdd, L: l, R: r}}
		} else if p.eat(TokMinus) {
			r, err := p.parseMul()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpSub, L: l, R: r}}
		} else {
			break
		}
	}
	return l, nil
}

func (p *parser) parseMul() (*Expr, error) {
	l, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		if p.eat(TokStar) {
			r, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpMul, L: l, R: r}}
		} else if p.eat(TokSlash) {
			r, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpDiv, L: l, R: r}}
		} else if p.eat(TokPercent) {
			r, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			l = &Expr{Kind: ExprKindBinary, Binary: &BinaryExpr{Op: BinOpMod, L: l, R: r}}
		} else {
			break
		}
	}
	return l, nil
}

func (p *parser) parseUnary() (*Expr, error) {
	if p.eat(TokMinus) {
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &Expr{Kind: ExprKindUnary, Unary: &UnaryExpr{Op: UnOpNeg, E: e}}, nil
	}
	if p.eat(TokPlus) {
		return p.parseUnary()
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (*Expr, error) {
	t := p.peek()
	switch t.Kind {
	case TokKwNull, TokInteger, TokReal, TokText, TokBlob:
		lit, err := p.parseLiteral()
		if err != nil {
			return nil, err
		}
		return &Expr{Kind: ExprKindLiteral, Literal: lit}, nil
	case TokLParen:
		_ = p.next()
		e, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return e, nil
	case TokStar:
		_ = p.next()
		return &Expr{Kind: ExprKindStar}, nil
	case TokIdent:
		// Function call, aggregate, or column ref.
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].Kind == TokLParen {
			return p.parseCall()
		}
		name := p.next().Span
		if p.eat(TokDot) {
			if p.at(TokStar) {
				_ = p.next()
				return &Expr{Kind: ExprKindTableStar, TableStar: name}, nil
			}
			col, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			return &Expr{Kind: ExprKindColumn, Column: ColumnRef{Table: &name, Name: col}}, nil
		}
		return &Expr{Kind: ExprKindColumn, Column: ColumnRef{Table: nil, Name: name}}, nil
	default:
		return nil, ErrUnexpectedToken
	}
}

func aggName(name string) (AggFunc, bool) {
	switch {
	case asciiEqualFold(name, "count"):
		return AggCount, true
	case asciiEqualFold(name, "sum"):
		return AggSum, true
	case asciiEqualFold(name, "min"):
		return AggMin, true
	case asciiEqualFold(name, "max"):
		return AggMax, true
	case asciiEqualFold(name, "avg"):
		return AggAvg, true
	}
	return 0, false
}

func (p *parser) parseCall() (*Expr, error) {
	name := p.next().Span
	if _, err := p.expect(TokLParen); err != nil {
		return nil, err
	}
	// COUNT(*) special form.
	if f, isAgg := aggName(name); isAgg && p.eat(TokStar) {
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if f != AggCount {
			return nil, ErrUnexpectedToken // only COUNT(*)
		}
		return &Expr{Kind: ExprKindAgg, Agg: &AggExpr{Func: AggCount, Arg: nil, Star: true}}, nil
	}
	args := make([]*Expr, 0, 2)
	if !p.at(TokRParen) {
		for {
			a, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			args = append(args, a)
			if !p.eat(TokComma) {
				break
			}
		}
	}
	if _, err := p.expect(TokRParen); err != nil {
		return nil, err
	}
	if f, isAgg := aggName(name); isAgg {
		if len(args) != 1 {
			return nil, ErrUnexpectedToken
		}
		return &Expr{Kind: ExprKindAgg, Agg: &AggExpr{Func: f, Arg: args[0], Star: false}}, nil
	}
	return &Expr{Kind: ExprKindFunc, Func: &FuncCall{Name: name, Args: args}}, nil
}
