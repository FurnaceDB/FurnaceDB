// blockprop.go 对应 Zig: src/kv/blockprop.zig
package kv

import "bytes"

// TableProperties 是用于 Filter 决策的单表聚合属性。
type TableProperties struct {
	NumEntries   int
	DataBytes    uint64
	SmallestUser []byte
	LargestUser  []byte
}

// Collector 观察建表时的 KV，产出属性 blob（Pebble block-property 风格）。
type Collector struct {
	Ctx    any
	NameFn func() string
	AddFn  func(ctx any, key, value []byte) error
	Finish func(ctx any) ([]byte, error)
	Reset  func(ctx any)
}

// Name 返回收集器名称。
func (c *Collector) Name() string { return c.NameFn() }

// Filter 是表级属性过滤器：返回 true 表示该表可能包含相关键。
type Filter struct {
	Name  string
	Match func(props *TableProperties) bool
}

// Intersects 返回该表是否可能含相关键（fail-open）。
func (f *Filter) Intersects(props *TableProperties) bool {
	return f.Match(props)
}

// PrefixFilter 仅凭 [smallest,largest] 与前缀区间是否重叠进行整表粗筛。
type PrefixFilter struct {
	Prefix []byte
}

// Filter 构造对应前缀过滤器。
func (pf *PrefixFilter) Filter() *Filter {
	return &Filter{
		Name: "test.PrefixFilter",
		Match: func(props *TableProperties) bool {
			lo := props.SmallestUser
			hi := props.LargestUser
			if lo == nil || hi == nil {
				return true
			}
			if bytes.Compare(hi, pf.Prefix) < 0 {
				return false
			}
			if bytes.HasPrefix(lo, pf.Prefix) {
				return true
			}
			if bytes.HasPrefix(hi, pf.Prefix) {
				return true
			}
			// lo < prefix <= hi（跨越前缀区间）=> 可能包含
			if bytes.Compare(lo, pf.Prefix) < 0 {
				return true
			}
			return false
		},
	}
}
