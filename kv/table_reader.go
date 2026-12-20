// table_reader.go 对应 Zig: src/kv/sstable.zig 的 TableReader / BlockIterator / 测试辅助
package kv

import (
	"encoding/binary"
	"io"
	"os"
	"strconv"
)

// TableReader 是 SST 表读取器：打开时只解析 footer/filter/index；
// 数据块可按需解码（点查/BlockIterator）或 ensureEntries 全量解码。
// 文件背衬（file != nil）只保留元数据索引，数据块按偏移 ReadAt。
type TableReader struct {
	data            []byte // memory backing (owned by reader)
	file            *os.File
	fileSize        int
	path            string
	allEntries      []TableEntry
	entriesLoaded   bool
	filterBits      []byte
	filterProbes    byte
	NumEntries      int
	cachedDataBytes int
	cachedSmallest  []byte
	cachedLargest   []byte
	Index           []IndexEntry
	scratch         [2]*scratchSlot
	scratchCursor   int
}

type scratchSlot struct {
	blockIdx int
	blk      *DecodedBlock
}

// OpenTableReader 接管内存文件镜像并解析元数据。
func OpenTableReader(data []byte) (*TableReader, error) {
	r := &TableReader{data: data, filterProbes: FilterProbes}
	if err := r.parseHeader(); err != nil {
		return nil, err
	}
	return r, nil
}

// OpenTableReaderFile 打开文件背衬的 reader（只解析元数据）。
func OpenTableReaderFile(path string) (*TableReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() < 0 || st.Size() > int64(^uint(0)>>1) {
		f.Close()
		return nil, ErrCorruption
	}
	r := &TableReader{
		file:         f,
		fileSize:     int(st.Size()),
		path:         path,
		filterProbes: FilterProbes,
	}
	if err := r.parseHeader(); err != nil {
		f.Close()
		return nil, err
	}
	return r, nil
}

// Deinit 关闭文件句柄（内存版无操作；GC 回收内存）。
func (r *TableReader) Deinit() {
	if r.file != nil {
		r.file.Close()
		r.file = nil
	}
}

// Reopen 打开一个独立 reader（用于迭代器克隆）。
func (r *TableReader) Reopen() (*TableReader, error) {
	if r.file == nil {
		cp := append([]byte(nil), r.data...)
		return OpenTableReader(cp)
	}
	if r.path != "" {
		if nr, err := OpenTableReaderFile(r.path); err == nil {
			return nr, nil
		}
	}
	if f, err := os.Open("/proc/self/fd/" + strconv.Itoa(int(r.file.Fd()))); err == nil {
		st, serr := f.Stat()
		if serr != nil {
			f.Close()
		} else {
			nr := &TableReader{file: f, fileSize: int(st.Size()), filterProbes: FilterProbes}
			if err := nr.parseHeader(); err == nil {
				return nr, nil
			}
			f.Close()
		}
	}
	return nil, ErrNotFound
}

func (r *TableReader) fileLen() int {
	if r.file != nil {
		return r.fileSize
	}
	return len(r.data)
}

func (r *TableReader) readRangeCopy(off, length int) ([]byte, error) {
	total := r.fileLen()
	if !rangeIn(total, off, length, 0) {
		return nil, ErrCorruption
	}
	if r.file == nil {
		out := make([]byte, length)
		copy(out, r.data[off:off+length])
		return out, nil
	}
	buf := make([]byte, length)
	if length == 0 {
		return buf, nil
	}
	n, err := r.file.ReadAt(buf, int64(off))
	if err != nil && err != io.EOF {
		return nil, err
	}
	if n != length {
		return nil, ErrCorruption
	}
	return buf, nil
}

func (r *TableReader) parseHeader() error {
	total := r.fileLen()
	if total < FooterLen {
		return ErrCorruption
	}
	footer, err := r.readRangeCopy(total-FooterLen, FooterLen)
	if err != nil {
		return ErrCorruption
	}
	ioff64 := binary.LittleEndian.Uint64(footer[0:8])
	ilen64 := binary.LittleEndian.Uint64(footer[8:16])
	foff64 := binary.LittleEndian.Uint64(footer[16:24])
	flen64 := binary.LittleEndian.Uint64(footer[24:32])
	mg := binary.LittleEndian.Uint64(footer[32:40])
	if mg != SSTMagic {
		return ErrCorruption
	}
	maxInt := uint64(^uint(0) >> 1)
	if ioff64 > maxInt || ilen64 > maxInt || foff64 > maxInt || flen64 > maxInt {
		return ErrCorruption
	}
	ioff, ilen := int(ioff64), int(ilen64)
	foff, flen := int(foff64), int(flen64)
	if !rangeIn(total, foff, flen, 5) {
		return ErrCorruption
	}
	fraw, err := r.readRangeCopy(foff, flen+5)
	if err != nil {
		return ErrCorruption
	}
	fdata, err := verifyBlock(fraw)
	if err != nil {
		return err
	}
	if len(fdata) < 5 {
		return ErrCorruption
	}
	blen64 := uint64(binary.LittleEndian.Uint32(fdata[0:4]))
	if blen64 > maxInt {
		return ErrCorruption
	}
	blen := int(blen64)
	if !rangeIn(len(fdata), 4, blen, 1) {
		return ErrCorruption
	}
	r.filterBits = append([]byte(nil), fdata[4:4+blen]...)
	r.filterProbes = fdata[4+blen]
	if !rangeIn(total, ioff, ilen, 5) {
		return ErrCorruption
	}
	iraw, err := r.readRangeCopy(ioff, ilen+5)
	if err != nil {
		return ErrCorruption
	}
	idata, err := verifyBlock(iraw)
	if err != nil {
		return err
	}
	idx, err := DecodeBlock(idata)
	if err != nil {
		return ErrCorruption
	}
	for i := range idx.Keys {
		if i >= len(idx.Values) {
			return ErrCorruption
		}
		dh, _, err := DecodeBlockHandle(idx.Values[i])
		if err != nil {
			return ErrCorruption
		}
		r.Index = append(r.Index, IndexEntry{LastKey: append([]byte(nil), idx.Keys[i]...), Handle: dh})
	}
	return nil
}

func (r *TableReader) decodeDataBlock(blockIdx int) (*DecodedBlock, error) {
	if blockIdx < 0 || blockIdx >= len(r.Index) {
		return nil, ErrCorruption
	}
	h := r.Index[blockIdx].Handle
	maxInt := uint64(^uint(0) >> 1)
	if h.Offset > maxInt || h.Size > maxInt {
		return nil, ErrCorruption
	}
	hoff, hlen := int(h.Offset), int(h.Size)
	if !rangeIn(r.fileLen(), hoff, hlen, 5) {
		return nil, ErrCorruption
	}
	if r.file == nil {
		braw := r.data[hoff : hoff+hlen+5]
		bdata, err := verifyBlock(braw)
		if err != nil {
			return nil, err
		}
		return DecodeBlock(bdata)
	}
	braw, err := r.readRangeCopy(hoff, hlen+5)
	if err != nil {
		return nil, err
	}
	bdata, err := verifyBlock(braw)
	if err != nil {
		return nil, err
	}
	return DecodeBlock(bdata)
}

// EnsureEntries 一次性解码全表（统计/校验/旧式全表迭代用）。
func (r *TableReader) EnsureEntries() error {
	if r.entriesLoaded {
		return nil
	}
	start := len(r.allEntries)
	startBytes := r.cachedDataBytes
	rollback := func() {
		r.allEntries = r.allEntries[:start]
		r.cachedDataBytes = startBytes
	}
	for bi := 0; bi < len(r.Index); bi++ {
		blk, err := r.decodeDataBlock(bi)
		if err != nil {
			rollback()
			return err
		}
		for i := range blk.Keys {
			if i >= len(blk.Values) {
				rollback()
				return ErrCorruption
			}
			kd := append([]byte(nil), blk.Keys[i]...)
			vd := append([]byte(nil), blk.Values[i]...)
			r.allEntries = append(r.allEntries, TableEntry{EncKey: kd, Value: vd})
			r.cachedDataBytes += len(kd) + len(vd)
		}
	}
	r.NumEntries = len(r.allEntries)
	if len(r.allEntries) > 0 {
		first, err := DecodeInternalKeyBorrowed(r.allEntries[0].EncKey)
		if err != nil {
			rollback()
			return ErrCorruption
		}
		last, err := DecodeInternalKeyBorrowed(r.allEntries[len(r.allEntries)-1].EncKey)
		if err != nil {
			rollback()
			return ErrCorruption
		}
		r.cachedSmallest = first.UserKey
		r.cachedLargest = last.UserKey
	}
	r.entriesLoaded = true
	return nil
}

func (r *TableReader) getBlockData(blockIdx int) (*DecodedBlock, error) {
	for _, s := range r.scratch {
		if s != nil && s.blockIdx == blockIdx {
			return s.blk, nil
		}
	}
	blk, err := r.decodeDataBlock(blockIdx)
	if err != nil {
		return nil, err
	}
	r.scratch[r.scratchCursor] = &scratchSlot{blockIdx: blockIdx, blk: blk}
	r.scratchCursor = (r.scratchCursor + 1) % len(r.scratch)
	return blk, nil
}

func (r *TableReader) findStartBlock(userKey []byte) (int, bool, error) {
	lo, hi := 0, len(r.Index)
	for lo < hi {
		mid := (lo + hi) / 2
		d, err := DecodeInternalKeyBorrowed(r.Index[mid].LastKey)
		if err != nil {
			return 0, false, ErrCorruption
		}
		if CompareUser(d.UserKey, userKey) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(r.Index) {
		return 0, false, nil
	}
	return lo, true, nil
}

// MayContain 做 bloom 预检（无假阴性；空 filter 放行）。
func (r *TableReader) MayContain(userKey []byte) bool {
	if len(r.filterBits) == 0 {
		return true
	}
	nbits := uint32(len(r.filterBits) * 8)
	h64 := Wyhash(0, userKey)
	h := uint32(h64 ^ (h64 >> 32))
	delta := (h >> 17) | (h << 15)
	for i := byte(0); i < r.filterProbes; i++ {
		bitpos := h % nbits
		if (r.filterBits[bitpos>>3]>>(bitpos&7))&1 == 0 {
			return false
		}
		h += delta
	}
	return true
}

// GetChain 返回该表内 userKey 在 snapshot 可见的版本链片段；
// 无可见版本返回 (nil,nil)。仅 merge 链 unterminated，调用方继续向下层查。
func (r *TableReader) GetChain(userKey []byte, snapshot SequenceNum) (*Chain, error) {
	if !r.MayContain(userKey) {
		return nil, nil
	}
	bi, ok, err := r.findStartBlock(userKey)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	chain := &Chain{}
	curSeq := snapshot
	for ; bi < len(r.Index); bi++ {
		blk, err := r.getBlockData(bi)
		if err != nil {
			return nil, err
		}
		lo, hi := 0, len(blk.Keys)
		for lo < hi {
			mid := (lo + hi) / 2
			d, err := DecodeInternalKeyBorrowed(blk.Keys[mid])
			if err != nil {
				return nil, ErrCorruption
			}
			if CompareUser(d.UserKey, userKey) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		idx := lo
		spill := false
		for ; idx < len(blk.Keys); idx++ {
			d, err := DecodeInternalKeyBorrowed(blk.Keys[idx])
			if err != nil {
				return nil, ErrCorruption
			}
			if string(d.UserKey) != string(userKey) {
				break
			}
			if idx == len(blk.Keys)-1 {
				spill = true
			}
			if idx >= len(blk.Values) {
				return nil, ErrCorruption
			}
			if d.Seq > curSeq {
				continue
			}
			switch d.Kind {
			case KindSet:
				chain.Base = presentBytes(blk.Values[idx])
				chain.HasBase = true
				chain.Terminated = true
				return chain, nil
			case KindMerge:
				chain.Merges = append(chain.Merges, blk.Values[idx])
				if d.Seq == 0 {
					chain.Terminated = true
					return chain, nil
				}
				curSeq = d.Seq - 1
			case KindDel, KindSingleDel, KindDeleteSized:
				chain.Deleted = true
				chain.Terminated = true
				return chain, nil
			default:
				if d.Seq == 0 {
					chain.Terminated = true
					return chain, nil
				}
				curSeq = d.Seq - 1
			}
		}
		if !spill {
			break
		}
	}
	if !chain.Terminated && len(chain.Merges) == 0 {
		return nil, nil
	}
	return chain, nil
}

// Get 是默认 merge 符的单点查询辅助（不存在/被删返回 ErrNotFound）。
func (r *TableReader) Get(userKey []byte, snapshot SequenceNum) ([]byte, error) {
	chain, err := r.GetChain(userKey, snapshot)
	if err != nil {
		return nil, err
	}
	if chain == nil || chain.Deleted {
		return nil, ErrNotFound
	}
	var base []byte
	if chain.HasBase {
		base = presentBytes(chain.Base)
	}
	out, err := AssembleDefault(base, chain.Merges)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, ErrNotFound
	}
	return out, nil
}

// IsShadowed 是链感知墓碑遮蔽判断（按块遍历，与 GetChain 对偶）。
func (r *TableReader) IsShadowed(userKey []byte, snapshot SequenceNum) (bool, error) {
	if !r.MayContain(userKey) {
		return false, nil
	}
	bi, ok, err := r.findStartBlock(userKey)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	for ; bi < len(r.Index); bi++ {
		blk, err := r.getBlockData(bi)
		if err != nil {
			return false, err
		}
		lo, hi := 0, len(blk.Keys)
		for lo < hi {
			mid := (lo + hi) / 2
			d, err := DecodeInternalKeyBorrowed(blk.Keys[mid])
			if err != nil {
				return false, ErrCorruption
			}
			if CompareUser(d.UserKey, userKey) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		idx := lo
		spill := false
		for ; idx < len(blk.Keys); idx++ {
			d, err := DecodeInternalKeyBorrowed(blk.Keys[idx])
			if err != nil {
				return false, ErrCorruption
			}
			if string(d.UserKey) != string(userKey) {
				break
			}
			if idx == len(blk.Keys)-1 {
				spill = true
			}
			if d.Seq > snapshot {
				continue
			}
			switch d.Kind {
			case KindSet:
				return false, nil
			case KindMerge:
				continue
			case KindDel, KindSingleDel, KindDeleteSized:
				return true, nil
			default:
				continue
			}
		}
		if !spill {
			break
		}
	}
	return false, nil
}

// Stats 是 stats() 的返回值。
type Stats struct {
	NumEntries   int
	DataBytes    int
	FileBytes    int
	SmallestUser []byte
	LargestUser  []byte
}

// Stats 返回解码后的表统计（会触发 ensureEntries 并缓存）。
func (r *TableReader) Stats() (Stats, error) {
	if err := r.EnsureEntries(); err != nil {
		return Stats{}, err
	}
	return Stats{
		NumEntries:   r.NumEntries,
		DataBytes:    r.cachedDataBytes,
		FileBytes:    r.fileLen(),
		SmallestUser: r.cachedSmallest,
		LargestUser:  r.cachedLargest,
	}, nil
}

// MayContainPrefix 先 bloom，再前缀回退全表检查；prefixExtractor 可为 nil。
func (r *TableReader) MayContainPrefix(userKey []byte, prefixExtractor func([]byte) []byte) (bool, error) {
	if r.MayContain(userKey) {
		return true, nil
	}
	if prefixExtractor == nil {
		return false, nil
	}
	pfx := prefixExtractor(userKey)
	if err := r.EnsureEntries(); err != nil {
		return false, err
	}
	for i := range r.allEntries {
		d, err := DecodeInternalKeyBorrowed(r.allEntries[i].EncKey)
		if err != nil {
			continue
		}
		ep := d.UserKey
		if prefixExtractor != nil {
			ep = prefixExtractor(d.UserKey)
		}
		if string(ep) == string(pfx) {
			return true, nil
		}
	}
	return false, nil
}

// Entries 返回全量解码后的条目切片（需要先 EnsureEntries）。
func (r *TableReader) Entries() ([]TableEntry, error) {
	if err := r.EnsureEntries(); err != nil {
		return nil, err
	}
	return r.allEntries, nil
}

// ---------------------------------------------------------------------------
// TableIterator: 全量条目游标
// ---------------------------------------------------------------------------

// TableIterator is a full-scan cursor over an eagerly decoded TableReader.
type TableIterator struct {
	reader *TableReader
	pos    int
	valid  bool
}

// NewIterator 确保全量解码并返回条目游标。
func (r *TableReader) NewIterator() (*TableIterator, error) {
	if err := r.EnsureEntries(); err != nil {
		return nil, err
	}
	return &TableIterator{reader: r, pos: 0, valid: len(r.allEntries) > 0}, nil
}

func (it *TableIterator) SeekToFirst() {
	it.pos = 0
	it.valid = len(it.reader.allEntries) > 0
}
func (it *TableIterator) SeekToLast() {
	if len(it.reader.allEntries) == 0 {
		it.valid = false
		return
	}
	it.pos = len(it.reader.allEntries) - 1
	it.valid = true
}
func (it *TableIterator) SeekGE(encKey []byte) {
	lo, hi := 0, len(it.reader.allEntries)
	for lo < hi {
		mid := (lo + hi) / 2
		if CompareEncoded(it.reader.allEntries[mid].EncKey, encKey) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	it.pos = lo
	it.valid = lo < len(it.reader.allEntries)
}
func (it *TableIterator) SeekLT(encKey []byte) {
	lo, hi := 0, len(it.reader.allEntries)
	for lo < hi {
		mid := (lo + hi) / 2
		if CompareEncoded(it.reader.allEntries[mid].EncKey, encKey) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		it.valid = false
		return
	}
	it.pos = lo - 1
	it.valid = true
}
func (it *TableIterator) Valid() bool { return it.valid }
func (it *TableIterator) Next() {
	if !it.valid {
		return
	}
	it.pos++
	if it.pos >= len(it.reader.allEntries) {
		it.valid = false
	}
}
func (it *TableIterator) Prev() {
	if !it.valid {
		return
	}
	if it.pos == 0 {
		it.valid = false
		return
	}
	it.pos--
}
func (it *TableIterator) Key() []byte   { return it.reader.allEntries[it.pos].EncKey }
func (it *TableIterator) Value() []byte { return it.reader.allEntries[it.pos].Value }

// ---------------------------------------------------------------------------
// BlockIterator: 逐块游标（懒合并迭代器/流式压缩）
// ---------------------------------------------------------------------------

// BlockIterator is a block-at-a-time cursor over a TableReader that decodes
// only the blocks it visits, used by the lazy merge iterator and streaming
// compaction.
type BlockIterator struct {
	reader    *TableReader
	blockIdx  int
	block     *DecodedBlock
	pos       int
	validFlag bool
}

// BlockIterator 返回块级游标（初始无效，需 Seek*）。
func (r *TableReader) BlockIterator() *BlockIterator {
	return &BlockIterator{reader: r}
}

func (it *BlockIterator) Deinit() {
	it.block = nil
	it.validFlag = false
}

func (it *BlockIterator) clearBlock() {
	it.block = nil
	it.validFlag = false
	it.pos = 0
}

func (it *BlockIterator) loadBlock(idx int) error {
	it.block = nil
	it.validFlag = false
	it.pos = 0
	blk, err := it.reader.decodeDataBlock(idx)
	if err != nil {
		return err
	}
	it.block = blk
	it.blockIdx = idx
	return nil
}

func (it *BlockIterator) blockLen() int {
	if it.block == nil {
		return 0
	}
	return len(it.block.Keys)
}

func (it *BlockIterator) lowerBoundInBlock(target []byte) (int, error) {
	if it.block == nil {
		return 0, ErrCorruption
	}
	lo, hi := 0, len(it.block.Keys)
	for lo < hi {
		mid := (lo + hi) / 2
		ord, err := CompareEncodedStrict(it.block.Keys[mid], target)
		if err != nil {
			return 0, err
		}
		if ord < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (it *BlockIterator) Valid() bool { return it.validFlag }
func (it *BlockIterator) Key() []byte {
	if it.block == nil || it.pos >= len(it.block.Keys) {
		return nil
	}
	return it.block.Keys[it.pos]
}
func (it *BlockIterator) Value() []byte {
	if it.block == nil || it.pos >= len(it.block.Values) {
		return nil
	}
	return it.block.Values[it.pos]
}

func (it *BlockIterator) SeekToFirst() error {
	it.clearBlock()
	for bi := 0; bi < len(it.reader.Index); bi++ {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		if it.blockLen() > 0 {
			it.pos = 0
			it.validFlag = true
			return nil
		}
	}
	return nil
}

func (it *BlockIterator) SeekToLast() error {
	it.clearBlock()
	for bi := len(it.reader.Index) - 1; bi >= 0; bi-- {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		if it.blockLen() > 0 {
			it.pos = it.blockLen() - 1
			it.validFlag = true
			return nil
		}
	}
	return nil
}

func (it *BlockIterator) SeekGE(target []byte) error {
	if len(it.reader.Index) == 0 {
		it.clearBlock()
		return nil
	}
	lo, hi := 0, len(it.reader.Index)
	for lo < hi {
		mid := (lo + hi) / 2
		ord, err := CompareEncodedStrict(it.reader.Index[mid].LastKey, target)
		if err != nil {
			return err
		}
		if ord < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for bi := lo; bi < len(it.reader.Index); bi++ {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		p, err := it.lowerBoundInBlock(target)
		if err != nil {
			return err
		}
		if p < it.blockLen() {
			it.pos = p
			it.validFlag = true
			return nil
		}
	}
	it.validFlag = false
	return nil
}

func (it *BlockIterator) SeekLT(target []byte) error {
	if len(it.reader.Index) == 0 {
		it.clearBlock()
		return nil
	}
	lo, hi := 0, len(it.reader.Index)
	for lo < hi {
		mid := (lo + hi) / 2
		ord, err := CompareEncodedStrict(it.reader.Index[mid].LastKey, target)
		if err != nil {
			return err
		}
		if ord < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(it.reader.Index) {
		return it.SeekToLast()
	}
	if err := it.loadBlock(lo); err != nil {
		return err
	}
	p, err := it.lowerBoundInBlock(target)
	if err != nil {
		return err
	}
	if p > 0 {
		it.pos = p - 1
		it.validFlag = true
		return nil
	}
	for bi := lo - 1; bi >= 0; bi-- {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		if it.blockLen() > 0 {
			it.pos = it.blockLen() - 1
			it.validFlag = true
			return nil
		}
	}
	it.validFlag = false
	return nil
}

func (it *BlockIterator) Next() error {
	if !it.validFlag {
		return nil
	}
	if it.pos+1 < it.blockLen() {
		it.pos++
		return nil
	}
	for bi := it.blockIdx + 1; bi < len(it.reader.Index); bi++ {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		if it.blockLen() > 0 {
			it.pos = 0
			it.validFlag = true
			return nil
		}
	}
	it.validFlag = false
	return nil
}

func (it *BlockIterator) Prev() error {
	if !it.validFlag {
		return nil
	}
	if it.pos > 0 {
		it.pos--
		return nil
	}
	for bi := it.blockIdx - 1; bi >= 0; bi-- {
		if err := it.loadBlock(bi); err != nil {
			return err
		}
		if it.blockLen() > 0 {
			it.pos = it.blockLen() - 1
			it.validFlag = true
			return nil
		}
	}
	it.validFlag = false
	return nil
}
