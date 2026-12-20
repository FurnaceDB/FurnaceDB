// filecache.go 对应 Zig: src/kv/filecache.zig
package kv

// FileCache 是 SST reader 的有界 FIFO 缓存（按文件号）。
type FileCache struct {
	Capacity int
	Order    []uint64
	Readers  map[uint64]*TableReader
	Hits     uint64
	Misses   uint64
}

// NewFileCache 创建容量为 capacity 的 reader 缓存（0 选默认 32）。
func NewFileCache(capacity int) *FileCache {
	if capacity == 0 {
		capacity = 32
	}
	return &FileCache{Capacity: capacity, Readers: make(map[uint64]*TableReader)}
}

// Deinit 关闭并释放所有缓存 reader。
func (c *FileCache) Deinit() {
	for _, r := range c.Readers {
		r.Deinit()
	}
	c.Readers = make(map[uint64]*TableReader)
	c.Order = nil
}

// Lookup 返回借用的缓存 reader（命中/未命中计数）。
func (c *FileCache) Lookup(fileNum uint64) (*TableReader, bool) {
	if r, ok := c.Readers[fileNum]; ok {
		c.Hits++
		return r, true
	}
	c.Misses++
	return nil, false
}

// Insert 接管 reader 所有权，超过容量时淘汰最旧条目。
func (c *FileCache) Insert(fileNum uint64, reader *TableReader) {
	if old, ok := c.Readers[fileNum]; ok {
		old.Deinit()
		c.Readers[fileNum] = reader
		return
	}
	for len(c.Readers) >= c.Capacity && len(c.Order) > 0 {
		oldest := c.Order[0]
		c.Order = c.Order[1:]
		if old, ok := c.Readers[oldest]; ok {
			old.Deinit()
			delete(c.Readers, oldest)
		}
	}
	c.Readers[fileNum] = reader
	c.Order = append(c.Order, fileNum)
}

// Evict 删除一个条目（不存在则 no-op）。
func (c *FileCache) Evict(fileNum uint64) {
	if r, ok := c.Readers[fileNum]; ok {
		r.Deinit()
		delete(c.Readers, fileNum)
	}
	for i, n := range c.Order {
		if n == fileNum {
			c.Order = append(c.Order[:i], c.Order[i+1:]...)
			break
		}
	}
}
