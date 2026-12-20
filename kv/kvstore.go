// kvstore.go 对应 Zig: src/kv/kv.zig（KvStore 窄接口与 MemStore 假后端）
package kv

import (
	"sort"
	"strings"
	"sync"
)

// KV 是一条扫描结果。
type KV struct {
	Key   []byte
	Value []byte
}

// Write 是一次原子写入：Value==nil 表示删除；非 nil 空切片表示写入空值。
type Write struct {
	Key   []byte
	Value []byte
}

// KvStore 是上层（raft/replication）依赖的窄存储接口。
type KvStore interface {
	Get(key []byte) ([]byte, error)
	Apply(writes []Write) error
	Scan(prefix []byte) ([]KV, error)
	ScanPage(prefix []byte, startAfter []byte, limit int) ([]KV, error)
}

// FreeKVs 兼容释放（Go GC）。
func FreeKVs(kvs []KV) {}

// StorePut 是设置单键的便捷函数。
func StorePut(s KvStore, key, value []byte) error {
	v := value
	if v == nil {
		v = []byte{}
	}
	return s.Apply([]Write{{Key: key, Value: v}})
}

// StoreDel 是删除单键的便捷函数。
func StoreDel(s KvStore, key []byte) error {
	return s.Apply([]Write{{Key: key, Value: nil}})
}

// MemStore 是内存 KvStore 假后端（测试/确定性模拟器用）。
type MemStore struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// NewMemStore 返回空内存存储。
func NewMemStore() *MemStore {
	return &MemStore{data: make(map[string][]byte)}
}

// Store 返回自身（兼容 Zig 的 m.store() 习惯）。
func (m *MemStore) Store() KvStore { return m }

// Deinit 兼容释放（Go GC）。
func (m *MemStore) Deinit() {}

// Get 返回键值拷贝；不存在返回 ErrNotFound。
func (m *MemStore) Get(key []byte) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneBytesPresent(v), nil
}

// Apply 原子应用一组写入（持写锁期间无可见中间态）。
func (m *MemStore) Apply(writes []Write) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, w := range writes {
		if w.Value != nil {
			m.data[string(w.Key)] = cloneBytesPresent(w.Value)
		} else {
			delete(m.data, string(w.Key))
		}
	}
	return nil
}

func (m *MemStore) scanLocked(prefix []byte) []KV {
	out := make([]KV, 0)
	for k, v := range m.data {
		if strings.HasPrefix(k, string(prefix)) {
			out = append(out, KV{Key: []byte(k), Value: cloneBytesPresent(v)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].Key) < string(out[j].Key) })
	return out
}

// Scan 返回前缀匹配按键升序的结果。
func (m *MemStore) Scan(prefix []byte) ([]KV, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.scanLocked(prefix), nil
}

// ScanPage 返回 (startAfter, ...] 的前缀页；limit==0 返回 ErrBadLimit。
func (m *MemStore) ScanPage(prefix []byte, startAfter []byte, limit int) ([]KV, error) {
	if limit == 0 {
		return nil, ErrBadLimit
	}
	if limit < 0 {
		return nil, ErrBadLimit
	}
	all, _ := m.Scan(prefix)
	start := 0
	if startAfter != nil {
		for start < len(all) && string(all[start].Key) <= string(startAfter) {
			start++
		}
	}
	end := start + limit
	if end > len(all) {
		end = len(all)
	}
	return all[start:end], nil
}
