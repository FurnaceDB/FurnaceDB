// util.go 对应 Zig: src/kv/util.zig
package kv

import (
	"crypto/rand"
	"encoding/binary"
	"math/bits"
	"os"
	"slices"
	"strconv"
)

// ---------------------------------------------------------------------------
// Varint (LEB128 unsigned, LevelDB/Pebble compatible)
// ---------------------------------------------------------------------------

// AppendUvarint 把 v 以 LEB128 无符号 varint 追加到 dst。
func AppendUvarint(dst []byte, v uint64) []byte {
	x := v
	for x >= 0x80 {
		dst = append(dst, byte(x&0x7f)|0x80)
		x >>= 7
	}
	return append(dst, byte(x))
}

// VarintLen 返回 v 编码为 LEB128 后的字节数。
func VarintLen(v uint64) int {
	x := v
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

// DecodeUvarint 解码一个 LEB128 无符号 varint，返回 (value, consumed, err)。
// 对恶意输入 fail-closed：最多 10 字节，第 10 字节仅允许 bit0。
func DecodeUvarint(buf []byte) (value uint64, n int, err error) {
	var x uint64
	var s uint
	for i, b := range buf {
		if i >= 10 {
			return 0, 0, ErrOverflow
		}
		if b < 0x80 {
			if i == 9 && b > 1 {
				return 0, 0, ErrOverflow
			}
			x |= uint64(b) << s
			return x, i + 1, nil
		}
		if i == 9 {
			return 0, 0, ErrOverflow
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, 0, ErrTruncated
}

// CheckedSlice 返回 data[pos:pos+length] 的边界/溢出安全检查切片。
// pos 以字节为单位，不推进；length 超过剩余长度或无法转 int 时返回 ErrCorruption。
func CheckedSlice(data []byte, pos int, length uint64) ([]byte, error) {
	if pos < 0 || pos > len(data) {
		return nil, ErrCorruption
	}
	if length > uint64(len(data)-pos) {
		return nil, ErrCorruption
	}
	end := pos + int(length)
	return data[pos:end], nil
}

// ---------------------------------------------------------------------------
// CRC32C (Castagnoli)
// ---------------------------------------------------------------------------

var crc32cTable [256]uint32

func init() {
	const poly uint32 = 0x82F63B78
	for i := 0; i < 256; i++ {
		c := uint32(i)
		for j := 0; j < 8; j++ {
			if c&1 != 0 {
				c = poly ^ (c >> 1)
			} else {
				c >>= 1
			}
		}
		crc32cTable[i] = c
	}
}

// CRC32C 计算 Castagnoli CRC32C，沿 prev 链式折叠。
func CRC32C(data []byte, prev uint32) uint32 {
	c := ^prev
	for _, b := range data {
		c = crc32cTable[byte(c)^b] ^ (c >> 8)
	}
	return ^c
}

// MaskCRC 是 LevelDB 风格的 CRC 掩码。
func MaskCRC(c uint32) uint32 { return ((c >> 15) | (c << 17)) + 0xa282ead8 }

// UnmaskCRC 是 MaskCRC 的逆。
func UnmaskCRC(m uint32) uint32 {
	rot := m - 0xa282ead8
	return (rot >> 17) | (rot << 15)
}

// ---------------------------------------------------------------------------
// Wyhash (Zig std.hash.Wyhash compatible one-shot)
// ---------------------------------------------------------------------------

var wyhashSecret = [4]uint64{
	0xa0761d6478bd642f,
	0xe7037ed1a0b428db,
	0x8ebc6af09c88c6e3,
	0x589965cc75374cc3,
}

func wyMum(a, b uint64) (uint64, uint64) {
	hi, lo := bits.Mul64(a, b)
	return lo, hi
}

func wyMix(a, b uint64) uint64 {
	lo, hi := wyMum(a, b)
	return lo ^ hi
}

func wyRead8(b []byte) uint64 { return binary.LittleEndian.Uint64(b) }

func wyRead4(b []byte) uint64 { return uint64(binary.LittleEndian.Uint32(b)) }

// Wyhash 计算 Zig std.hash.Wyhash.hash(seed, input) 兼容的 64 位哈希。
func Wyhash(seed uint64, input []byte) uint64 {
	var st [3]uint64
	st[0] = seed ^ wyMix(seed^wyhashSecret[0], wyhashSecret[1])
	st[1] = st[0]
	st[2] = st[0]

	var a, b uint64
	n := len(input)
	if n <= 16 {
		if n >= 4 {
			end := n - 4
			quarter := (n >> 3) << 2
			a = (wyRead4(input) << 32) | wyRead4(input[quarter:])
			b = (wyRead4(input[end:]) << 32) | wyRead4(input[end-quarter:])
		} else if n > 0 {
			a = (uint64(input[0]) << 16) | (uint64(input[n>>1]) << 8) | uint64(input[n-1])
		}
	} else {
		i := 0
		if n >= 48 {
			for i+48 < n {
				for k := 0; k < 3; k++ {
					ra := wyRead8(input[i+16*k:])
					rb := wyRead8(input[i+16*k+8:])
					st[k] = wyMix(ra^wyhashSecret[k+1], rb^st[k])
				}
				i += 48
			}
			st[0] ^= st[1] ^ st[2]
		}
		leftover := input[i:]
		j := 0
		for j+16 < len(leftover) {
			st[0] = wyMix(wyRead8(leftover[j:])^wyhashSecret[1], wyRead8(leftover[j+8:])^st[0])
			j += 16
		}
		a = wyRead8(input[n-16:])
		b = wyRead8(input[n-8:])
	}
	a ^= wyhashSecret[1]
	b ^= st[0]
	lo, hi := wyMum(a, b)
	return wyMix(lo^wyhashSecret[0]^uint64(n), hi^wyhashSecret[1])
}

// ---------------------------------------------------------------------------
// Bloom filter (Pebble/Table filter compatible approach)
// ---------------------------------------------------------------------------

// BloomFilter 是双哈希 Bloom filter。
type BloomFilter struct {
	Bits      []byte
	NumProbes uint8
}

// BitsPerKeyToProbes 按 bits/key 计算最优探针数 k ≈ bits_per_key * ln2。
func BitsPerKeyToProbes(bitsPerKey uint32) uint8 {
	k := (bitsPerKey * 69) / 100
	if k < 1 {
		return 1
	}
	if k > 30 {
		return 30
	}
	return uint8(k)
}

// NewBloomFilterForKeys 按 numKeys 与 bitsPerKey 创建过滤器。
func NewBloomFilterForKeys(numKeys int, bitsPerKey uint32) *BloomFilter {
	bpk := int(bitsPerKey)
	if bpk < 1 {
		bpk = 10
	}
	nbits := numKeys * bpk
	if nbits < 64 {
		nbits = 64
	}
	nbytes := (nbits + 7) / 8
	return &BloomFilter{Bits: make([]byte, nbytes), NumProbes: BitsPerKeyToProbes(uint32(bpk))}
}

// NewBloomFilterWithBytes 创建指定字节大小和探针数的过滤器。
func NewBloomFilterWithBytes(nbytes int, numProbes uint8) *BloomFilter {
	return &BloomFilter{Bits: make([]byte, nbytes), NumProbes: numProbes}
}

// Add 插入一个 key 的所有探针位。
func (f *BloomFilter) Add(key []byte) {
	nbits := uint32(len(f.Bits) * 8)
	if nbits == 0 {
		return
	}
	h := uint32(Wyhash(0, key))
	h ^= uint32(Wyhash(0, key) >> 32)
	delta := (h >> 17) | (h << 15)
	for i := uint8(0); i < f.NumProbes; i++ {
		bitpos := h % nbits
		f.Bits[bitpos>>3] |= 1 << (bitpos & 7)
		h += delta
	}
}

// MayContain 返回 key 是否可能存在（无假阴性）。
func (f *BloomFilter) MayContain(key []byte) bool {
	nbits := uint32(len(f.Bits) * 8)
	if nbits == 0 {
		return true
	}
	h64 := Wyhash(0, key)
	h := uint32(h64 ^ (h64 >> 32))
	delta := (h >> 17) | (h << 15)
	for i := uint8(0); i < f.NumProbes; i++ {
		bitpos := h % nbits
		if (f.Bits[bitpos>>3]>>(bitpos&7))&1 == 0 {
			return false
		}
		h += delta
	}
	return true
}

// ---------------------------------------------------------------------------
// BlockCache (FIFO-ish clock byte cache)
// ---------------------------------------------------------------------------

type blockCacheEntry struct {
	key   []byte
	value []byte
}

// BlockCache 是有界字节缓存，键为调用方选择的字符串。
type BlockCache struct {
	capacityBytes int
	usedBytes     int
	index         map[string]int
	entries       []blockCacheEntry
	clockHand     int
	hits          uint64
	misses        uint64
}

// NewBlockCache 创建容量为 capacityBytes 的缓存。
func NewBlockCache(capacityBytes int) *BlockCache {
	return &BlockCache{capacityBytes: capacityBytes, index: make(map[string]int)}
}

// Lookup 返回缓存值的副本/借用（Go 中直接返回切片，调用方不应修改）。
func (c *BlockCache) Lookup(key []byte) ([]byte, bool) {
	if idx, ok := c.index[string(key)]; ok {
		c.hits++
		return c.entries[idx].value, true
	}
	c.misses++
	return nil, false
}

// Insert 插入或替换条目，超过容量时从 clockHand 开始 FIFO 淘汰。
func (c *BlockCache) Insert(key, value []byte) {
	if c.capacityBytes > 0 && len(value) > c.capacityBytes {
		return
	}
	if idx, ok := c.index[string(key)]; ok {
		e := &c.entries[idx]
		c.usedBytes -= len(e.value)
		e.value = append([]byte(nil), value...)
		c.usedBytes += len(e.value)
		return
	}
	for len(c.entries) > 0 &&
		c.usedBytes+len(key)+len(value) > c.capacityBytes {
		if c.clockHand >= len(c.entries) {
			c.clockHand = 0
		}
		idx := c.clockHand
		e := c.entries[idx]
		delete(c.index, string(e.key))
		c.usedBytes -= len(e.key) + len(e.value)
		c.entries = append(c.entries[:idx], c.entries[idx+1:]...)
		// 修正 map 中后续条目的下标
		for k, v := range c.index {
			if v > idx {
				c.index[k] = v - 1
			}
		}
		if len(c.entries) == 0 {
			c.clockHand = 0
			break
		}
		// 保持 clockHand 指向被移除位置上的下一项
		if c.clockHand >= len(c.entries) {
			c.clockHand = 0
		}
	}
	e := blockCacheEntry{
		key:   append([]byte(nil), key...),
		value: append([]byte(nil), value...),
	}
	idx := len(c.entries)
	c.entries = append(c.entries, e)
	c.index[string(e.key)] = idx
	c.usedBytes += len(e.key) + len(e.value)
}

// Remove 删除一个条目（不存在则 no-op）。
func (c *BlockCache) Remove(key []byte) {
	idx, ok := c.index[string(key)]
	if !ok {
		return
	}
	delete(c.index, string(key))
	e := c.entries[idx]
	c.usedBytes -= len(e.key) + len(e.value)
	c.entries = append(c.entries[:idx], c.entries[idx+1:]...)
	for k, v := range c.index {
		if v > idx {
			c.index[k] = v - 1
		}
	}
	if c.clockHand > 0 {
		c.clockHand--
	}
}

// Hits/Misses/UsedBytes 供诊断使用。
func (c *BlockCache) Hits() uint64   { return c.hits }
func (c *BlockCache) Misses() uint64 { return c.misses }
func (c *BlockCache) UsedBytes() int { return c.usedBytes }

// ---------------------------------------------------------------------------
// Sorting / path helpers / env seed
// ---------------------------------------------------------------------------

// SortU64 原地排序 u64 切片。
func SortU64(a []uint64) {
	slices.Sort(a)
}

// JoinPath 拼接 dir/file，保证恰有一个 '/'（逻辑等价 Zig util.joinPath）。
func JoinPath(dir, file string) string {
	if dir == "" {
		return file
	}
	if dir[len(dir)-1] != '/' {
		return dir + "/" + file
	}
	return dir + file
}

// TestSeed 读取 FURNACE_SEED 环境变量；0 表示未设置/不可解析。
func TestSeed() uint64 {
	s := os.Getenv("FURNACE_SEED")
	if s == "" {
		return 0
	}
	v, err := strconv.ParseUint(s, 0, 64)
	if err != nil {
		return 0
	}
	return v
}

// RandomSeed 生成一个随机 uint64 种子（Go 版本用于需要随机性的路径）。
func RandomSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b[:])
}
