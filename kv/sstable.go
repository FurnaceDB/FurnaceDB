// sstable.go 对应 Zig: src/kv/sstable.zig（builder + block 编解码部分）
package kv

import (
	"encoding/binary"
)

const (
	DefaultBlockSize     = 4096
	RestartInterval      = 16
	FooterLen            = 8 + 8 + 8 + 8 + 8
	SSTMagic             = uint64(0x5a47454c42424550) // "PPEBLEGZ"-ish
	CompressionNoneTag   = uint8(0)
	CompressionSnappyTag = uint8(1)
	CompressionZstdTag   = uint8(2)
	CompressionLZ4Tag    = uint8(3)
	FilterBytes          = 1024
	FilterProbes         = 7
)

func sharedPrefix(a, b []byte) int {
	i := 0
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// rangeIn 判断 [off, off+size+trailer) 是否位于 total 字节缓冲内（防溢出）。
func rangeIn(total, off, size, trailer int) bool {
	if off < 0 || off > total {
		return false
	}
	rem := total - off
	if size < 0 || size > rem {
		return false
	}
	return trailer <= rem-size
}

// BlockHandle 是文件内一个块的位置 (offset, size 不含 5B trailer)。
type BlockHandle struct {
	Offset uint64
	Size   uint64
}

// Encode 把 handle 以两个 uvarint 追加到 dst。
func (h BlockHandle) Encode(dst []byte) []byte {
	dst = AppendUvarint(dst, h.Offset)
	return AppendUvarint(dst, h.Size)
}

// DecodeBlockHandle 从 buf 头部解出一个 handle，返回消耗字节数。
func DecodeBlockHandle(buf []byte) (BlockHandle, int, error) {
	a, an, err := DecodeUvarint(buf)
	if err != nil {
		return BlockHandle{}, 0, err
	}
	b, bn, err := DecodeUvarint(buf[an:])
	if err != nil {
		return BlockHandle{}, 0, err
	}
	return BlockHandle{Offset: a, Size: b}, an + bn, nil
}

func writeBlockWithTrailerCompressed(file *[]byte, blockData []byte, comp Compression, zstdLevel int) (BlockHandle, error) {
	off := uint64(len(*file))
	payload, err := CompressLevel(comp, blockData, zstdLevel)
	if err != nil {
		return BlockHandle{}, err
	}
	*file = append(*file, payload...)
	*file = append(*file, comp.ToU8())
	c := CRC32C(payload, 0)
	c = CRC32C([]byte{comp.ToU8()}, c)
	var crcb [4]byte
	binary.LittleEndian.PutUint32(crcb[:], MaskCRC(c))
	*file = append(*file, crcb[:]...)
	return BlockHandle{Offset: off, Size: uint64(len(payload))}, nil
}

func verifyBlock(data []byte) ([]byte, error) {
	if len(data) < 5 {
		return nil, ErrCorruption
	}
	stored := data[:len(data)-5]
	ctype := data[len(data)-5]
	want := binary.LittleEndian.Uint32(data[len(data)-4:])
	c := CRC32C(stored, 0)
	c = CRC32C([]byte{ctype}, c)
	if MaskCRC(c) != want {
		return nil, ErrCorruption
	}
	if ctype != CompressionNoneTag && ctype != CompressionSnappyTag &&
		ctype != CompressionZstdTag && ctype != CompressionLZ4Tag {
		return nil, ErrUnsupportedCompression
	}
	comp := CompressionFromU8(ctype)
	return Decompress(comp, stored)
}

// DecodedBlock 是一块解码后的键值（各自为独立切片）。
type DecodedBlock struct {
	Keys   [][]byte
	Values [][]byte
}

// Deinit 兼容释放（Go GC）。
func (b *DecodedBlock) Deinit() {}

// DecodeBlock 解码带 restart 前缀压缩的数据/index 块。
func DecodeBlock(blockData []byte) (*DecodedBlock, error) {
	if len(blockData) < 4 {
		return nil, ErrCorruption
	}
	numRestarts := binary.LittleEndian.Uint32(blockData[len(blockData)-4:])
	restartsBytes := uint64(numRestarts) * 4
	if restartsBytes+4 > uint64(len(blockData)) {
		return nil, ErrCorruption
	}
	restartsOff := len(blockData) - 4 - int(restartsBytes)
	var out DecodedBlock
	pos := 0
	var lastKey []byte
	maxInt := uint64(^uint(0) >> 1)
	for pos < restartsOff {
		s, sn, err := DecodeUvarint(blockData[pos:])
		if err != nil {
			return nil, ErrCorruption
		}
		pos += sn
		if pos > restartsOff {
			return nil, ErrCorruption
		}
		ns, nsn, err := DecodeUvarint(blockData[pos:])
		if err != nil {
			return nil, ErrCorruption
		}
		pos += nsn
		if pos > restartsOff {
			return nil, ErrCorruption
		}
		vl, vln, err := DecodeUvarint(blockData[pos:])
		if err != nil {
			return nil, ErrCorruption
		}
		pos += vln
		if pos > restartsOff {
			return nil, ErrCorruption
		}
		if s > maxInt || ns > maxInt || vl > maxInt {
			return nil, ErrCorruption
		}
		shared, nonShared, vlen := int(s), int(ns), int(vl)
		if shared > len(lastKey) {
			return nil, ErrCorruption
		}
		if uint64(nonShared)+uint64(vlen) > uint64(restartsOff-pos) {
			return nil, ErrCorruption
		}
		key := make([]byte, 0, shared+nonShared)
		key = append(key, lastKey[:shared]...)
		key = append(key, blockData[pos:pos+nonShared]...)
		pos += nonShared
		val := append([]byte(nil), blockData[pos:pos+vlen]...)
		pos += vlen
		out.Keys = append(out.Keys, key)
		out.Values = append(out.Values, val)
		lastKey = key
	}
	return &out, nil
}

// TableEntry 是一个解码后的表条目（拥有切片）。
type TableEntry struct {
	EncKey []byte
	Value  []byte
}

// IndexEntry 是解码后的块索引项：block 最后一条内部键 + handle。
type IndexEntry struct {
	LastKey []byte
	Handle  BlockHandle
}

// TableBuilder 按内部键序构建完整 SST 文件镜像。
type TableBuilder struct {
	BlockSize    int
	Compression  Compression
	ZstdLevel    int
	file         []byte
	blockBuf     []byte
	restarts     []uint32
	blockEntries int
	lastKey      []byte
	blockFirst   []byte
	blockLast    []byte
	indexKeys    [][]byte
	indexVals    [][]byte
	filterBits   []byte
	NumEntries   int
	smallest     []byte
	largest      []byte
	lastAdded    []byte
	finished     bool
}

// NewTableBuilder 创建无压缩块构建器。
func NewTableBuilder(blockSize int) *TableBuilder {
	return NewTableBuilderWithCompression(blockSize, CompressionNone)
}

// NewTableBuilderWithCompression 创建指定压缩构建器（zstd level 3）。
func NewTableBuilderWithCompression(blockSize int, comp Compression) *TableBuilder {
	return NewTableBuilderWithLevel(blockSize, comp, 3)
}

// NewTableBuilderWithLevel 创建带显式 zstd level 的构建器。
func NewTableBuilderWithLevel(blockSize int, comp Compression, zstdLevel int) *TableBuilder {
	if blockSize == 0 {
		blockSize = DefaultBlockSize
	}
	return &TableBuilder{
		BlockSize:   blockSize,
		Compression: comp,
		ZstdLevel:   zstdLevel,
		filterBits:  make([]byte, FilterBytes),
	}
}

// Deinit 兼容释放（Go GC）。
func (b *TableBuilder) Deinit() {}

func (b *TableBuilder) filterAdd(userKey []byte) {
	nbits := uint32(FilterBytes * 8)
	h64 := Wyhash(0, userKey)
	h := uint32(h64 ^ (h64 >> 32))
	delta := (h >> 17) | (h << 15)
	for i := 0; i < FilterProbes; i++ {
		bitpos := h % nbits
		b.filterBits[bitpos>>3] |= 1 << (bitpos & 7)
		h += delta
	}
}

func (b *TableBuilder) encodeEntry(encKey, value []byte) {
	shared := 0
	if b.blockEntries%RestartInterval == 0 {
		b.restarts = append(b.restarts, uint32(len(b.blockBuf)))
		shared = 0
	} else {
		shared = sharedPrefix(b.lastKey, encKey)
	}
	nonShared := len(encKey) - shared
	b.blockBuf = AppendUvarint(b.blockBuf, uint64(shared))
	b.blockBuf = AppendUvarint(b.blockBuf, uint64(nonShared))
	b.blockBuf = AppendUvarint(b.blockBuf, uint64(len(value)))
	b.blockBuf = append(b.blockBuf, encKey[shared:]...)
	b.blockBuf = append(b.blockBuf, value...)
	b.lastKey = append(b.lastKey[:0], encKey...)
	b.blockEntries++
}

// Add 追加一条条目；键必须按内部键序到达。
func (b *TableBuilder) Add(encKey, value []byte) error {
	if b.finished {
		return ErrCorruption
	}
	if b.lastAdded != nil && CompareEncoded(b.lastAdded, encKey) > 0 {
		return ErrInvalidOrder
	}
	if b.smallest == nil {
		b.smallest = append([]byte(nil), encKey...)
	}
	b.largest = append(b.largest[:0], encKey...)
	b.lastAdded = append(b.lastAdded[:0], encKey...)
	if b.blockFirst == nil {
		b.blockFirst = append([]byte(nil), encKey...)
	}
	b.blockLast = append(b.blockLast[:0], encKey...)
	b.encodeEntry(encKey, value)
	d, err := DecodeInternalKeyBorrowed(encKey)
	if err != nil {
		return ErrCorruption
	}
	b.filterAdd(d.UserKey)
	b.NumEntries++
	if len(b.blockBuf) >= b.BlockSize {
		if err := b.flushBlock(); err != nil {
			return err
		}
	}
	return nil
}

func (b *TableBuilder) flushBlock() error {
	if b.blockEntries == 0 {
		return nil
	}
	for _, r := range b.restarts {
		var rb [4]byte
		binary.LittleEndian.PutUint32(rb[:], r)
		b.blockBuf = append(b.blockBuf, rb[:]...)
	}
	var nb [4]byte
	binary.LittleEndian.PutUint32(nb[:], uint32(len(b.restarts)))
	b.blockBuf = append(b.blockBuf, nb[:]...)
	h, err := writeBlockWithTrailerCompressed(&b.file, b.blockBuf, b.Compression, b.ZstdLevel)
	if err != nil {
		return err
	}
	last := append([]byte(nil), b.blockLast...)
	hb := h.Encode(nil)
	b.indexKeys = append(b.indexKeys, last)
	b.indexVals = append(b.indexVals, hb)
	b.blockBuf = b.blockBuf[:0]
	b.restarts = b.restarts[:0]
	b.blockEntries = 0
	b.lastKey = b.lastKey[:0]
	b.blockFirst = nil
	b.blockLast = nil
	return nil
}

// Finish 封装 filter/index/footer 并返回构建出的文件镜像。
func (b *TableBuilder) Finish() ([]byte, error) {
	if b.finished {
		return nil, ErrCorruption
	}
	if err := b.flushBlock(); err != nil {
		return nil, err
	}
	// filter block: bits_len u32 + bits + probes u8
	fbuf := make([]byte, 0, 4+FilterBytes+1)
	var lb [4]byte
	binary.LittleEndian.PutUint32(lb[:], FilterBytes)
	fbuf = append(fbuf, lb[:]...)
	fbuf = append(fbuf, b.filterBits...)
	fbuf = append(fbuf, FilterProbes)
	fhandle, err := writeBlockWithTrailerCompressed(&b.file, fbuf, b.Compression, b.ZstdLevel)
	if err != nil {
		return nil, err
	}
	// index block (prefix compressed with restart points)
	var ibuf []byte
	var irestarts []uint32
	var last []byte
	for i, ik := range b.indexKeys {
		iv := b.indexVals[i]
		shared := 0
		if i%RestartInterval == 0 {
			irestarts = append(irestarts, uint32(len(ibuf)))
			shared = 0
		} else {
			shared = sharedPrefix(last, ik)
		}
		ibuf = AppendUvarint(ibuf, uint64(shared))
		ibuf = AppendUvarint(ibuf, uint64(len(ik)-shared))
		ibuf = AppendUvarint(ibuf, uint64(len(iv)))
		ibuf = append(ibuf, ik[shared:]...)
		ibuf = append(ibuf, iv...)
		last = append(last[:0], ik...)
	}
	for _, r := range irestarts {
		var rb [4]byte
		binary.LittleEndian.PutUint32(rb[:], r)
		ibuf = append(ibuf, rb[:]...)
	}
	var nib [4]byte
	binary.LittleEndian.PutUint32(nib[:], uint32(len(irestarts)))
	ibuf = append(ibuf, nib[:]...)
	ihandle, err := writeBlockWithTrailerCompressed(&b.file, ibuf, b.Compression, b.ZstdLevel)
	if err != nil {
		return nil, err
	}
	var footer [FooterLen]byte
	binary.LittleEndian.PutUint64(footer[0:8], ihandle.Offset)
	binary.LittleEndian.PutUint64(footer[8:16], ihandle.Size)
	binary.LittleEndian.PutUint64(footer[16:24], fhandle.Offset)
	binary.LittleEndian.PutUint64(footer[24:32], fhandle.Size)
	binary.LittleEndian.PutUint64(footer[32:40], SSTMagic)
	b.file = append(b.file, footer[:]...)
	b.finished = true
	out := b.file
	b.file = nil
	return out, nil
}
