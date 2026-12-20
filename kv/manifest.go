// manifest.go 对应 Zig: src/kv/manifest.zig
package kv

import (
	"encoding/binary"
	"os"
)

// NumLevels 是 LSM 层数：L0（可重叠）+ L1..L6（有序 run）。
const NumLevels = 7

const manifestMagic uint64 = 0x4d414e4946455354 // "MANIFEST"

// FormatMajorVersion 是 Pebble 风格格式主版本（单调递增子集）。
type FormatMajorVersion uint64

const (
	FormatMostCompatible  FormatMajorVersion = 1
	FormatVersioned       FormatMajorVersion = 3
	FormatSetWithDelete   FormatMajorVersion = 4
	FormatRangeKeys       FormatMajorVersion = 8
	FormatValueBlocks     FormatMajorVersion = 12
	FormatFlushableIngest FormatMajorVersion = 13
	FormatVirtualSSTables FormatMajorVersion = 16
	FormatColumnarBlocks  FormatMajorVersion = 19
)

// Name 返回可读名称。
func (v FormatMajorVersion) Name() string {
	switch v {
	case FormatMostCompatible:
		return "FormatMostCompatible"
	case FormatVersioned:
		return "FormatVersioned"
	case FormatSetWithDelete:
		return "FormatSetWithDelete"
	case FormatRangeKeys:
		return "FormatRangeKeys"
	case FormatValueBlocks:
		return "FormatSSTableValueBlocks"
	case FormatFlushableIngest:
		return "FormatFlushableIngest"
	case FormatVirtualSSTables:
		return "FormatVirtualSSTables"
	case FormatColumnarBlocks:
		return "FormatColumnarBlocks"
	default:
		return "Unknown"
	}
}

// String 实现 fmt.Stringer，等价 Zig FormatMajorVersion.name()。
func (v FormatMajorVersion) String() string { return v.Name() }

// FileMeta 是一个 SST 表文件的元数据。
type FileMeta struct {
	FileNum     uint64
	Size        uint64
	SmallestEnc []byte
	LargestEnc  []byte
	SmallestSeq SequenceNum
	LargestSeq  SequenceNum
}

// NewFileMeta 复制边界构造表元数据。
func NewFileMeta(fileNum, size uint64, smallestEnc, largestEnc []byte, smallestSeq, largestSeq SequenceNum) FileMeta {
	return FileMeta{
		FileNum:     fileNum,
		Size:        size,
		SmallestEnc: append([]byte(nil), smallestEnc...),
		LargestEnc:  append([]byte(nil), largestEnc...),
		SmallestSeq: smallestSeq,
		LargestSeq:  largestSeq,
	}
}

// Deinit 是兼容释放方法（Go GC）。
func (m *FileMeta) Deinit() {}

// OverlapsUser 判断两个编码键 span 按用户键序是否相交（忽略 seq）。
// 解码失败 fail-open 返回 true。
func OverlapsUser(aSmall, aLarge, bSmall, bLarge []byte) bool {
	as, err := DecodeInternalKeyBorrowed(aSmall)
	if err != nil {
		return true
	}
	al, err := DecodeInternalKeyBorrowed(aLarge)
	if err != nil {
		return true
	}
	bs, err := DecodeInternalKeyBorrowed(bSmall)
	if err != nil {
		return true
	}
	bl, err := DecodeInternalKeyBorrowed(bLarge)
	if err != nil {
		return true
	}
	if CompareUser(al.UserKey, bs.UserKey) < 0 {
		return false
	}
	if CompareUser(bl.UserKey, as.UserKey) < 0 {
		return false
	}
	return true
}

// Overlaps 判断该表 span 是否与给定编码 span 相交。
func (m *FileMeta) Overlaps(smallestEnc, largestEnc []byte) bool {
	return OverlapsUser(m.SmallestEnc, m.LargestEnc, smallestEnc, largestEnc)
}

// Version 是一份 LSM 版本：各层对读者可见的表集合。
type Version struct {
	Levels [NumLevels][]FileMeta
}

// NewVersion 返回空版本。
func NewVersion() Version { return Version{} }

// Deinit 兼容释放（Go GC）。
func (v *Version) Deinit() {}

// NumFiles 返回所有层的表数量。
func (v *Version) NumFiles() int {
	n := 0
	for i := 0; i < NumLevels; i++ {
		n += len(v.Levels[i])
	}
	return n
}

// LevelSize 返回某一层表文件字节数之和。
func (v *Version) LevelSize(level int) uint64 {
	var s uint64
	for i := range v.Levels[level] {
		s += v.Levels[level][i].Size
	}
	return s
}

// AddFile 向版本添加文件；L0 追加，L1+ 按最小用户键保持有序。
func (v *Version) AddFile(level int, meta FileMeta) error {
	if level == 0 {
		v.Levels[0] = append(v.Levels[0], meta)
		return nil
	}
	sm, err := DecodeInternalKeyBorrowed(meta.SmallestEnc)
	if err != nil {
		v.Levels[level] = append(v.Levels[level], meta)
		return nil
	}
	idx := 0
	for idx < len(v.Levels[level]) {
		cur, err := DecodeInternalKeyBorrowed(v.Levels[level][idx].SmallestEnc)
		if err != nil {
			break
		}
		if CompareUser(cur.UserKey, sm.UserKey) < 0 {
			idx++
		} else {
			break
		}
	}
	v.Levels[level] = append(v.Levels[level], FileMeta{})
	copy(v.Levels[level][idx+1:], v.Levels[level][idx:])
	v.Levels[level][idx] = meta
	return nil
}

// RemoveFile 按文件号移除表；不存在返回 false。
func (v *Version) RemoveFile(level int, fileNum uint64) bool {
	for i := range v.Levels[level] {
		if v.Levels[level][i].FileNum == fileNum {
			v.Levels[level] = append(v.Levels[level][:i], v.Levels[level][i+1:]...)
			return true
		}
	}
	return false
}

// OverlapsLevel 判断某一层是否有文件与给定编码 span 相交。
func (v *Version) OverlapsLevel(level int, smallestEnc, largestEnc []byte) bool {
	for i := range v.Levels[level] {
		if v.Levels[level][i].Overlaps(smallestEnc, largestEnc) {
			return true
		}
	}
	return false
}

// Encode 以默认格式版本追加完整版本快照到 dst。
func (v *Version) Encode(dst []byte, nextFile uint64, lastSeq SequenceNum) []byte {
	return v.EncodeWithFormat(dst, nextFile, lastSeq, FormatFlushableIngest)
}

// EncodeWithFormat 追加带格式版本的完整版本快照。
// 布局：next_file u64LE, last_seq u64LE, fmt u64LE, "MANIFEST" u64LE,
// 每层 u32 count + (file_num,size,sseq,lseq u64LE + uvarint len+bytes ×2)，尾部 maskCRC u32LE。
func (v *Version) EncodeWithFormat(dst []byte, nextFile uint64, lastSeq SequenceNum, fmtVer FormatMajorVersion) []byte {
	var b8 [8]byte
	putU64 := func(x uint64) {
		binary.LittleEndian.PutUint64(b8[:], x)
		dst = append(dst, b8[:]...)
	}
	putU64(nextFile)
	putU64(uint64(lastSeq))
	putU64(uint64(fmtVer))
	putU64(manifestMagic)
	for i := 0; i < NumLevels; i++ {
		var b4 [4]byte
		binary.LittleEndian.PutUint32(b4[:], uint32(len(v.Levels[i])))
		dst = append(dst, b4[:]...)
		for j := range v.Levels[i] {
			f := &v.Levels[i][j]
			putU64(f.FileNum)
			putU64(f.Size)
			putU64(uint64(f.SmallestSeq))
			putU64(uint64(f.LargestSeq))
			dst = AppendUvarint(dst, uint64(len(f.SmallestEnc)))
			dst = append(dst, f.SmallestEnc...)
			dst = AppendUvarint(dst, uint64(len(f.LargestEnc)))
			dst = append(dst, f.LargestEnc...)
		}
	}
	c := MaskCRC(CRC32C(dst, 0))
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], c)
	dst = append(dst, b4[:]...)
	return dst
}

// DecodedVersion 是 DecodeVersion 的结果：版本加水印。
type DecodedVersion struct {
	Version  *Version
	NextFile uint64
	LastSeq  SequenceNum
	Format   FormatMajorVersion
}

// DecodeVersion 解码并 CRC 校验版本快照（兼容无格式字段的老编码）。
func DecodeVersion(data []byte) (*DecodedVersion, error) {
	if len(data) < 8+8+8+4 {
		return nil, ErrCorruption
	}
	want := binary.LittleEndian.Uint32(data[len(data)-4:])
	if MaskCRC(CRC32C(data[:len(data)-4], 0)) != want {
		return nil, ErrCorruption
	}
	end := len(data) - 4
	pos := 0
	if pos+8 > end {
		return nil, ErrCorruption
	}
	nextFile := binary.LittleEndian.Uint64(data[pos : pos+8])
	pos += 8
	if pos+8 > end {
		return nil, ErrCorruption
	}
	lastSeq := SequenceNum(binary.LittleEndian.Uint64(data[pos : pos+8]))
	pos += 8
	fmtVer := FormatFlushableIngest
	if pos+16 <= end {
		maybeMagic := binary.LittleEndian.Uint64(data[pos : pos+8])
		if maybeMagic != manifestMagic {
			fmtVer = FormatMajorVersion(maybeMagic) // 未知值照 Zig fromInt orelse flushable
			pos += 8
		}
	}
	if pos+8 > end {
		return nil, ErrCorruption
	}
	if binary.LittleEndian.Uint64(data[pos:pos+8]) != manifestMagic {
		return nil, ErrCorruption
	}
	pos += 8
	v := NewVersion()
	for i := 0; i < NumLevels; i++ {
		if pos+4 > end {
			return nil, ErrCorruption
		}
		n := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		for j := uint32(0); j < n; j++ {
			if pos+32 > end {
				return nil, ErrCorruption
			}
			fn := binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
			sz := binary.LittleEndian.Uint64(data[pos : pos+8])
			pos += 8
			ss := SequenceNum(binary.LittleEndian.Uint64(data[pos : pos+8]))
			pos += 8
			ls := SequenceNum(binary.LittleEndian.Uint64(data[pos : pos+8]))
			pos += 8
			sl, slLen, err := DecodeUvarint(data[pos:end])
			if err != nil {
				return nil, ErrCorruption
			}
			pos += slLen
			small, err := CheckedSlice(data[:end], pos, sl)
			if err != nil {
				return nil, ErrCorruption
			}
			pos += len(small)
			ll, llLen, err := DecodeUvarint(data[pos:end])
			if err != nil {
				return nil, ErrCorruption
			}
			pos += llLen
			large, err := CheckedSlice(data[:end], pos, ll)
			if err != nil {
				return nil, ErrCorruption
			}
			pos += len(large)
			v.Levels[i] = append(v.Levels[i], NewFileMeta(fn, sz, small, large, ss, ls))
		}
	}
	if pos != end {
		return nil, ErrCorruption
	}
	return &DecodedVersion{Version: &v, NextFile: nextFile, LastSeq: lastSeq, Format: fmtVer}, nil
}

// Persist 把版本快照写入 dirname/MANIFEST 与 dirname/CURRENT。
func (v *Version) Persist(dirname string, nextFile uint64, lastSeq SequenceNum) error {
	buf := v.Encode(nil, nextFile, lastSeq)
	if err := os.WriteFile(JoinPath(dirname, "MANIFEST"), buf, 0o666); err != nil {
		return err
	}
	return os.WriteFile(JoinPath(dirname, "CURRENT"), []byte("MANIFEST\n"), 0o666)
}

// LoadVersion 读取 dirname/MANIFEST；文件不存在时返回 (nil,nil)。
func LoadVersion(dirname string) (*DecodedVersion, error) {
	data, err := os.ReadFile(JoinPath(dirname, "MANIFEST"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return DecodeVersion(data)
}

// SSTPath 返回 <dirname>/<num>.sst。
func SSTPath(dirname string, fileNum uint64) string {
	return JoinPath(dirname, FormatSst(fileNum))
}

// WALPath 返回 <dirname>/<num>.log。
func WALPath(dirname string, fileNum uint64) string {
	return JoinPath(dirname, FormatLog(fileNum))
}
