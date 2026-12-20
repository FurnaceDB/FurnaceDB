package sql

import "errors"

// Scope errors returned by ResolveCol.
var (
	// ErrNoSuchColumn reports an unknown or qualified-mismatched column.
	ErrNoSuchColumn = errors.New("sql: no such column")
	// ErrAmbiguousColumn reports an unqualified column matching multiple bindings.
	ErrAmbiguousColumn = errors.New("sql: ambiguous column")
)

// Binding associates one qualified column name with its evaluated value.
type Binding struct {
	Table string
	Col   string
	Val   Value
}

// Scope is the row-scope model: an ordered list of table/column bindings.
type Scope struct {
	Bindings []Binding
}

// Clone returns a deep copy of the scope (values and their byte payloads are
// copied so mutation cannot alias).
func (s *Scope) Clone() Scope {
	out := Scope{Bindings: make([]Binding, len(s.Bindings))}
	for i, b := range s.Bindings {
		out.Bindings[i] = Binding{
			Table: b.Table,
			Col:   b.Col,
			Val:   b.Val.Clone(),
		}
	}
	return out
}

// RescopeAlias retags every binding in a single-table scope to alias
// (UPDATE/DELETE ... AS).
func RescopeAlias(scope *Scope, alias string) {
	for i := range scope.Bindings {
		scope.Bindings[i].Table = alias
	}
}

// MergeScopes concatenates two scopes in order, cloning every binding.
func MergeScopes(a *Scope, b *Scope) Scope {
	out := Scope{Bindings: make([]Binding, 0, len(a.Bindings)+len(b.Bindings))}
	for _, bd := range a.Bindings {
		out.Bindings = append(out.Bindings, Binding{Table: bd.Table, Col: bd.Col, Val: bd.Val.Clone()})
	}
	for _, bd := range b.Bindings {
		out.Bindings = append(out.Bindings, Binding{Table: bd.Table, Col: bd.Col, Val: bd.Val.Clone()})
	}
	return out
}

// ResolveCol resolves table.name (table optional) in a scope. Qualified
// mismatches and unknown names return ErrNoSuchColumn; unqualified
// ambiguity returns ErrAmbiguousColumn. The returned value is cloned.
func ResolveCol(scope *Scope, table *string, name string) (Value, error) {
	found := -1
	for i := range scope.Bindings {
		b := &scope.Bindings[i]
		if table != nil {
			if b.Table != *table {
				continue
			}
			if b.Col != name {
				continue
			}
			return b.Val.Clone(), nil
		}
		if b.Col != name {
			continue
		}
		if found >= 0 {
			return Value{}, ErrAmbiguousColumn
		}
		found = i
	}
	if found < 0 {
		return Value{}, ErrNoSuchColumn
	}
	return scope.Bindings[found].Val.Clone(), nil
}
