package sql

import (
	"bytes"
	"errors"
	"math"

	"github.com/summer-boythink/furnacedb/vec"
)

// Expression evaluation errors.
var (
	// ErrDivisionByZero reports integer/real division or modulo by zero.
	ErrDivisionByZero = errors.New("sql: division by zero")
	// ErrNumericOverflow reports the INT64_MIN / -1 integer div/mod overflow.
	ErrNumericOverflow = errors.New("sql: numeric overflow")
	// ErrOverflow reports checked integer arithmetic overflow (add/sub/mul,
	// negation).
	ErrOverflow = errors.New("sql: overflow")
	// ErrUnsupportedOperator reports an operator not valid in this context.
	ErrUnsupportedOperator = errors.New("sql: unsupported operator")
	// ErrArityMismatch reports a scalar function called with the wrong
	// number of arguments.
	ErrArityMismatch = errors.New("sql: arity mismatch")
	// ErrUnknownFunction reports an unknown scalar function name.
	ErrUnknownFunction = errors.New("sql: unknown function")
	// ErrUnexpectedStar reports `*` or `t.*` evaluated as a scalar expression.
	ErrUnexpectedStar = errors.New("sql: unexpected star")
	// ErrUnexpectedAggregate reports an aggregate call where a scalar
	// expression is required.
	ErrUnexpectedAggregate = errors.New("sql: unexpected aggregate")
)

func boolPtr(b bool) *bool { return &b }

// EvalWhere evaluates a WHERE predicate: NULL is unknown (false).
func EvalWhere(e *Expr, scope *Scope) (bool, error) {
	v, err := EvalExpr(e, scope)
	if err != nil {
		return false, err
	}
	b, err := ToBool(&v)
	if err != nil {
		return false, err
	}
	if b == nil {
		return false, nil
	}
	return *b, nil
}

// ToBool is the WHERE truthiness rule: NULL is unknown (nil); integers and
// reals are true when non-zero. Text/blob/vec conditions are rejected.
func ToBool(v *Value) (*bool, error) {
	switch v.Kind {
	case ValueNull:
		return nil, nil
	case ValueInteger:
		return boolPtr(v.Integer != 0), nil
	case ValueReal:
		return boolPtr(v.Real != 0), nil
	case ValueText, ValueBlob, ValueVec:
		return nil, ErrTypeMismatch
	default:
		return nil, ErrTypeMismatch
	}
}

// EvalExpr evaluates an expression against a row scope.
func EvalExpr(e *Expr, scope *Scope) (Value, error) {
	if e == nil {
		return Value{}, ErrTypeMismatch
	}
	switch e.Kind {
	case ExprKindLiteral:
		return ValueFromLiteral(&e.Literal), nil
	case ExprKindColumn:
		return ResolveCol(scope, e.Column.Table, e.Column.Name)
	case ExprKindStar, ExprKindTableStar:
		return Value{}, ErrUnexpectedStar
	case ExprKindUnary:
		u := e.Unary
		v, err := EvalExpr(u.E, scope)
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
		return EvalBinary(b.Op, b.L, b.R, scope)
	case ExprKindIsNull:
		v, err := EvalExpr(e.IsNull, scope)
		if err != nil {
			return Value{}, err
		}
		if v.Kind == ValueNull {
			return Value{Kind: ValueInteger, Integer: 1}, nil
		}
		return Value{Kind: ValueInteger, Integer: 0}, nil
	case ExprKindIsNotNull:
		v, err := EvalExpr(e.IsNotNull, scope)
		if err != nil {
			return Value{}, err
		}
		if v.Kind == ValueNull {
			return Value{Kind: ValueInteger, Integer: 0}, nil
		}
		return Value{Kind: ValueInteger, Integer: 1}, nil
	case ExprKindBetween:
		bw := e.Between
		v, err := EvalExpr(bw.E, scope)
		if err != nil {
			return Value{}, err
		}
		lo, err := EvalExpr(bw.Lo, scope)
		if err != nil {
			return Value{}, err
		}
		hi, err := EvalExpr(bw.Hi, scope)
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
		return EvalIn(il.E, il.List, il.Not, scope)
	case ExprKindFunc:
		f := e.Func
		return EvalFunc(f.Name, f.Args, scope)
	case ExprKindAgg:
		return Value{}, ErrUnexpectedAggregate
	default:
		return Value{}, ErrTypeMismatch
	}
}

// And3 is Kleene three-valued AND: nil represents UNKNOWN.
func And3(a, b *bool) *bool {
	if a != nil && !*a {
		return boolPtr(false)
	}
	if b != nil && !*b {
		return boolPtr(false)
	}
	if a == nil || b == nil {
		return nil
	}
	return boolPtr(true)
}

// Or3 is Kleene three-valued OR: nil represents UNKNOWN.
func Or3(a, b *bool) *bool {
	if a != nil && *a {
		return boolPtr(true)
	}
	if b != nil && *b {
		return boolPtr(true)
	}
	if a == nil || b == nil {
		return nil
	}
	return boolPtr(false)
}

// EvalBinary evaluates a binary operator. Both operands are pure, so both
// are evaluated before combining; errors from either surface
// deterministically.
func EvalBinary(op BinOp, l, r *Expr, scope *Scope) (Value, error) {
	if op == BinOpAnd || op == BinOpOr {
		lv, err := EvalExpr(l, scope)
		if err != nil {
			return Value{}, err
		}
		rv, err := EvalExpr(r, scope)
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
		if op == BinOpAnd {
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
	lv, err := EvalExpr(l, scope)
	if err != nil {
		return Value{}, err
	}
	rv, err := EvalExpr(r, scope)
	if err != nil {
		return Value{}, err
	}
	switch op {
	case BinOpAdd, BinOpSub, BinOpMul, BinOpDiv, BinOpMod:
		return EvalArith(op, &lv, &rv)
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
		b, err := CmpValues(&lv, &rv, op)
		if err != nil {
			return Value{}, err
		}
		if b == nil {
			return Value{}, nil
		}
		if *b {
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
		if op == BinOpNotLike {
			res = !m
		}
		if res {
			return Value{Kind: ValueInteger, Integer: 1}, nil
		}
		return Value{Kind: ValueInteger, Integer: 0}, nil
	default:
		return Value{}, ErrUnsupportedOperator
	}
}

// CmpValues is comparison with three-valued result: NULL in returns nil.
// int/real mix numerically; identical types compare natively; anything else
// is ErrTypeMismatch.
func CmpValues(a, b *Value, op BinOp) (*bool, error) {
	if a.Kind == ValueNull || b.Kind == ValueNull {
		return nil, nil
	}
	var ord int
	switch {
	case a.Kind == ValueInteger && b.Kind == ValueInteger:
		if a.Integer < b.Integer {
			ord = -1
		} else if a.Integer > b.Integer {
			ord = 1
		}
	case (a.Kind == ValueInteger || a.Kind == ValueReal) &&
		(b.Kind == ValueInteger || b.Kind == ValueReal):
		x := a.Real
		if a.Kind == ValueInteger {
			x = float64(a.Integer)
		}
		y := b.Real
		if b.Kind == ValueInteger {
			y = float64(b.Integer)
		}
		// Matches Zig std.math.order: unordered (NaN) compares equal.
		if x < y {
			ord = -1
		} else if x > y {
			ord = 1
		}
	case a.Kind == ValueText && b.Kind == ValueText:
		ord = bytes.Compare(a.Text, b.Text)
	case a.Kind == ValueBlob && b.Kind == ValueBlob:
		ord = bytes.Compare(a.Blob, b.Blob)
	default:
		return nil, ErrTypeMismatch
	}
	switch op {
	case BinOpEq:
		return boolPtr(ord == 0), nil
	case BinOpNeq:
		return boolPtr(ord != 0), nil
	case BinOpLt:
		return boolPtr(ord < 0), nil
	case BinOpLte:
		return boolPtr(ord <= 0), nil
	case BinOpGt:
		return boolPtr(ord > 0), nil
	case BinOpGte:
		return boolPtr(ord >= 0), nil
	default:
		return nil, ErrUnsupportedOperator
	}
}

// CompareValues is the ORDER BY / DISTINCT total order: NULL sorts first
// on ASC (SQLite convention; DESC reverses at the sort site). Cross-type
// compares by TypeRank; same-type vec compares bytewise.
func CompareValues(a, b *Value) int {
	if a.Kind == ValueNull && b.Kind == ValueNull {
		return 0
	}
	if a.Kind == ValueNull {
		return -1
	}
	if b.Kind == ValueNull {
		return 1
	}
	if a.Kind == ValueInteger && b.Kind == ValueInteger {
		if a.Integer < b.Integer {
			return -1
		}
		if a.Integer > b.Integer {
			return 1
		}
		return 0
	}
	if (a.Kind == ValueInteger || a.Kind == ValueReal) &&
		(b.Kind == ValueInteger || b.Kind == ValueReal) {
		x := a.Real
		if a.Kind == ValueInteger {
			x = float64(a.Integer)
		}
		y := b.Real
		if b.Kind == ValueInteger {
			y = float64(b.Integer)
		}
		if x < y {
			return -1
		}
		if x > y {
			return 1
		}
		return 0
	}
	if a.Kind == ValueText && b.Kind == ValueText {
		return bytes.Compare(a.Text, b.Text)
	}
	if a.Kind == ValueBlob && b.Kind == ValueBlob {
		return bytes.Compare(a.Blob, b.Blob)
	}
	if a.Kind == ValueVec && b.Kind == ValueVec {
		return bytes.Compare(a.Vec, b.Vec)
	}
	ra, rb := TypeRank(a), TypeRank(b)
	if ra < rb {
		return -1
	}
	if ra > rb {
		return 1
	}
	return 0
}

// TypeRank orders value types for cross-type total ordering.
func TypeRank(v *Value) uint8 {
	switch v.Kind {
	case ValueNull:
		return 0
	case ValueInteger, ValueReal:
		return 1
	case ValueText:
		return 2
	case ValueBlob:
		return 3
	case ValueVec:
		return 4
	default:
		return 5
	}
}

func intResult(x int64) Value { return Value{Kind: ValueInteger, Integer: x} }

func realResult(x float64) Value { return Value{Kind: ValueReal, Real: x} }

// EvalArith evaluates + - * / % with checked i64 arithmetic and float64
// promotion when either operand is REAL.
func EvalArith(op BinOp, a, b *Value) (Value, error) {
	if a.Kind == ValueNull || b.Kind == ValueNull {
		return Value{}, nil
	}
	if a.Kind != ValueReal && b.Kind != ValueReal {
		if a.Kind != ValueInteger || b.Kind != ValueInteger {
			return Value{}, ErrTypeMismatch
		}
		x, y := a.Integer, b.Integer
		switch op {
		case BinOpAdd:
			if (y > 0 && x > math.MaxInt64-y) || (y < 0 && x < math.MinInt64-y) {
				return Value{}, ErrOverflow
			}
			return intResult(x + y), nil
		case BinOpSub:
			if (y < 0 && x > math.MaxInt64+y) || (y > 0 && x < math.MinInt64+y) {
				return Value{}, ErrOverflow
			}
			return intResult(x - y), nil
		case BinOpMul:
			if x == 0 || y == 0 {
				return intResult(0), nil
			}
			if (x == math.MinInt64 && y == -1) || (y == math.MinInt64 && x == -1) {
				return Value{}, ErrOverflow
			}
			z := x * y
			if z/y != x {
				return Value{}, ErrOverflow
			}
			return intResult(z), nil
		case BinOpDiv:
			if y == 0 {
				return Value{}, ErrDivisionByZero
			}
			if x == math.MinInt64 && y == -1 {
				return Value{}, ErrNumericOverflow
			}
			return intResult(x / y), nil
		case BinOpMod:
			if y == 0 {
				return Value{}, ErrDivisionByZero
			}
			if x == math.MinInt64 && y == -1 {
				return Value{}, ErrNumericOverflow
			}
			// Zig @mod: floored modulo with the sign of the divisor.
			r := x % y
			if r != 0 && (r < 0) != (y < 0) {
				r += y
			}
			return intResult(r), nil
		default:
			return Value{}, ErrUnsupportedOperator
		}
	}
	var x, y float64
	switch a.Kind {
	case ValueInteger:
		x = float64(a.Integer)
	case ValueReal:
		x = a.Real
	default:
		return Value{}, ErrTypeMismatch
	}
	switch b.Kind {
	case ValueInteger:
		y = float64(b.Integer)
	case ValueReal:
		y = b.Real
	default:
		return Value{}, ErrTypeMismatch
	}
	switch op {
	case BinOpAdd:
		return realResult(x + y), nil
	case BinOpSub:
		return realResult(x - y), nil
	case BinOpMul:
		return realResult(x * y), nil
	case BinOpDiv:
		if y == 0 {
			return Value{}, ErrDivisionByZero
		}
		return realResult(x / y), nil
	case BinOpMod:
		return Value{}, ErrTypeMismatch
	default:
		return Value{}, ErrUnsupportedOperator
	}
}

// LikeMatch matches SQL LIKE: `%` matches any run of bytes, `_` matches one
// byte. There is no ESCAPE clause.
func LikeMatch(s, pat []byte) bool {
	si, pi := 0, 0
	star := -1
	match := 0
	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '_' || pat[pi] == s[si]) {
			si++
			pi++
		} else if pi < len(pat) && pat[pi] == '%' {
			star = pi
			match = si
			pi++
		} else if star >= 0 {
			pi = star + 1
			match++
			si = match
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

// EvalIn evaluates `e [NOT] IN (list...)` with three-valued logic.
func EvalIn(e *Expr, list []*Expr, not bool, scope *Scope) (Value, error) {
	v, err := EvalExpr(e, scope)
	if err != nil {
		return Value{}, err
	}
	nullSeen := v.Kind == ValueNull
	for _, item := range list {
		iv, err := EvalExpr(item, scope)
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
			if not {
				return intResult(0), nil
			}
			return intResult(1), nil
		}
	}
	// No definite match: NULL if any unknown participated, else the
	// opposite verdict.
	if nullSeen {
		return Value{}, nil
	}
	if not {
		return intResult(1), nil
	}
	return intResult(0), nil
}

// EvalFunc evaluates a scalar function call's arguments left-to-right and
// dispatches on the function name.
func EvalFunc(name string, args []*Expr, scope *Scope) (Value, error) {
	items := make([]Value, 0, len(args))
	for _, a := range args {
		v, err := EvalExpr(a, scope)
		if err != nil {
			return Value{}, err
		}
		items = append(items, v)
	}
	return EvalScalarFunc(name, items)
}

// EvalScalarFunc applies a pure scalar function to evaluated arguments
// (shared by row and group evaluation).
func EvalScalarFunc(name string, items []Value) (Value, error) {
	if asciiEqualFold(name, "coalesce") {
		if len(items) == 0 {
			return Value{}, ErrArityMismatch
		}
		for i := range items {
			if items[i].Kind != ValueNull {
				return items[i].Clone(), nil
			}
		}
		return Value{}, nil
	}
	if asciiEqualFold(name, "length") {
		if len(items) != 1 {
			return Value{}, ErrArityMismatch
		}
		switch items[0].Kind {
		case ValueNull:
			return Value{}, nil
		case ValueText:
			return intResult(int64(len(items[0].Text))), nil
		case ValueBlob:
			return intResult(int64(len(items[0].Blob))), nil
		default:
			return Value{}, ErrTypeMismatch
		}
	}
	if asciiEqualFold(name, "upper") || asciiEqualFold(name, "lower") {
		if len(items) != 1 {
			return Value{}, ErrArityMismatch
		}
		if items[0].Kind == ValueNull {
			return Value{}, nil
		}
		if items[0].Kind != ValueText {
			return Value{}, ErrTypeMismatch
		}
		lower := asciiEqualFold(name, "lower")
		out := bytes.Clone(items[0].Text)
		for i, c := range out {
			if lower {
				if c >= 'A' && c <= 'Z' {
					out[i] = c + ('a' - 'A')
				}
			} else if c >= 'a' && c <= 'z' {
				out[i] = c - ('a' - 'A')
			}
		}
		return Value{Kind: ValueText, Text: out}, nil
	}
	if asciiEqualFold(name, "abs") {
		if len(items) != 1 {
			return Value{}, ErrArityMismatch
		}
		switch items[0].Kind {
		case ValueNull:
			return Value{}, nil
		case ValueInteger:
			x := items[0].Integer
			if x < 0 {
				if x == math.MinInt64 {
					return Value{}, ErrOverflow
				}
				return intResult(-x), nil
			}
			return intResult(x), nil
		case ValueReal:
			return realResult(math.Abs(items[0].Real)), nil
		default:
			return Value{}, ErrTypeMismatch
		}
	}
	// Vector distances: l2_distance / cosine_distance / inner_product.
	// Operands are vec values or '[..]' text literals; NULL propagates; dim
	// mismatch, garbage bytes and zero-norm cosine all fail loudly. All
	// three are distances (smaller = closer), so ORDER BY ASC is uniform.
	if metric, ok := VecDistanceFunc(name); ok {
		if len(items) != 2 {
			return Value{}, ErrArityMismatch
		}
		if items[0].Kind == ValueNull || items[1].Kind == ValueNull {
			return Value{}, nil
		}
		a, err := VecOperand(&items[0], nil)
		if err != nil {
			return Value{}, err
		}
		ad, err := vec.Decode(a)
		if err != nil {
			return Value{}, translateVecErr(err)
		}
		b, err := VecOperand(&items[1], &ad.Dims)
		if err != nil {
			return Value{}, err
		}
		d, err := metric.Distance(a, b)
		if err != nil {
			return Value{}, translateVecErr(err)
		}
		if metric == vecMetricL2() {
			return realResult(math.Sqrt(d)), nil
		}
		return realResult(d), nil
	}
	return Value{}, ErrUnknownFunction
}

// VecDistanceFunc maps a function name to its vector metric, reporting
// false when the name is unrelated.
func VecDistanceFunc(name string) (vec.Metric, bool) {
	switch {
	case asciiEqualFold(name, "l2_distance"), asciiEqualFold(name, "l2sq_distance"):
		return vecMetricL2(), true
	case asciiEqualFold(name, "cosine_distance"):
		return vecMetricCosine(), true
	case asciiEqualFold(name, "inner_product"), asciiEqualFold(name, "dot_product"):
		return vecMetricIP(), true
	}
	return vec.Metric(0), false
}

// VecOperand coerces one distance operand to canonical bytes: vec values
// pass through (re-validated), text is parsed (dimensions checked against
// the peer when known), anything else is ErrTypeMismatch.
func VecOperand(v *Value, expectDims *uint16) ([]byte, error) {
	switch v.Kind {
	case ValueVec:
		d, err := vec.Decode(v.Vec)
		if err != nil {
			return nil, translateVecErr(err)
		}
		if expectDims != nil && d.Dims != *expectDims {
			return nil, ErrDimensionMismatch
		}
		return bytes.Clone(v.Vec), nil
	case ValueText:
		out, err := vec.ParseText(string(v.Text), expectDims)
		if err != nil {
			return nil, translateVecErr(err)
		}
		return out, nil
	default:
		return nil, ErrTypeMismatch
	}
}

// ValueFromLiteral converts an AST literal to a runtime Value.
func ValueFromLiteral(lit *Literal) Value {
	switch lit.Kind {
	case LiteralNull:
		return Value{}
	case LiteralInteger:
		return Value{Kind: ValueInteger, Integer: lit.Integer}
	case LiteralReal:
		return Value{Kind: ValueReal, Real: lit.Real}
	case LiteralText:
		return Value{Kind: ValueText, Text: []byte(lit.Text)}
	case LiteralBlob:
		return Value{Kind: ValueBlob, Blob: bytes.Clone(lit.Blob)}
	default:
		return Value{}
	}
}
