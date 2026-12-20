// comparer.go 对应 Zig: src/kv/comparer.zig
package kv

import "bytes"

// Comparer 是可插拔的键排序与前缀提取策略（Pebble Comparer 的 Go 版）。
type Comparer struct {
	Name    string
	Compare func(a, b []byte) int
	Split   func(key []byte) int
	Prefix  func(key []byte) []byte
	// Separator/Successor 为 future/扩展预留，可 nil。
	Separator func(a, b []byte) ([]byte, error)
	Successor func(key []byte) ([]byte, error)
}

// Equal 判断两键在该比较器下是否相等。
func (c *Comparer) Equal(a, b []byte) bool { return c.Compare(a, b) == 0 }

// Less 判断 a 是否严格小于 b。
func (c *Comparer) Less(a, b []byte) bool { return c.Compare(a, b) < 0 }

func bytewiseCompare(a, b []byte) int { return bytes.Compare(a, b) }
func fullSplit(key []byte) int        { return len(key) }
func fullPrefix(key []byte) []byte    { return key }

// DefaultComparer 是默认字节序比较器。
var DefaultComparer = &Comparer{
	Name:    "leveldb.BytewiseComparator",
	Compare: bytewiseCompare,
	Split:   fullSplit,
	Prefix:  fullPrefix,
}

// Fixed4Comparer 是 4 字节固定前缀比较器示例。
var Fixed4Comparer = &Comparer{
	Name:    "test.Fixed4Prefix",
	Compare: bytewiseCompare,
	Split: func(key []byte) int {
		if len(key) < 4 {
			return len(key)
		}
		return 4
	},
	Prefix: func(key []byte) []byte {
		if len(key) < 4 {
			return key
		}
		return key[:4]
	},
}

// ResolveComparer 按名称解析比较器；未知名称 fail-open 到默认比较器。
func ResolveComparer(name string) *Comparer {
	if c := TryResolveComparer(name); c != nil {
		return c
	}
	return DefaultComparer
}

// TryResolveComparer 严格按名称查找，未知返回 nil。
func TryResolveComparer(name string) *Comparer {
	switch name {
	case Fixed4Comparer.Name:
		return Fixed4Comparer
	case DefaultComparer.Name:
		return DefaultComparer
	default:
		return nil
	}
}
