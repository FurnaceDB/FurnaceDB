// blob.go 对应 Zig: src/kv/blob.zig
package kv

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
)

// BlobMagic 是 FurnaceDB blob handle 魔数。
var BlobMagic = []byte("\x00__furnace_blob1")

// BlobHandleLen 是内联 blob handle 长度。
const BlobHandleLen = 16 + 8 + 8 + 8 + 4

// BlobHandle 是外部化大值的引用（放 SST 内联值位置）。
type BlobHandle struct {
	FileNum uint64
	Offset  uint64
	Len     uint64
}

// Encode 编码到定长 44 字节。
func (h *BlobHandle) Encode(out *[BlobHandleLen]byte) {
	copy(out[0:16], BlobMagic)
	binary.LittleEndian.PutUint64(out[16:24], h.FileNum)
	binary.LittleEndian.PutUint64(out[24:32], h.Offset)
	binary.LittleEndian.PutUint64(out[32:40], h.Len)
	c := MaskCRC(CRC32C(out[0:40], 0))
	binary.LittleEndian.PutUint32(out[40:44], c)
}

// EncodeBytes 返回 44 字节 handle 切片。
func (h *BlobHandle) EncodeBytes() []byte {
	var out [BlobHandleLen]byte
	h.Encode(&out)
	return out[:]
}

// DecodeBlobHandle 解析并校验 CRC；不是合法 handle 返回 false。
func DecodeBlobHandle(value []byte) (BlobHandle, bool) {
	if len(value) != BlobHandleLen {
		return BlobHandle{}, false
	}
	if string(value[0:16]) != string(BlobMagic) {
		return BlobHandle{}, false
	}
	want := binary.LittleEndian.Uint32(value[40:44])
	if MaskCRC(CRC32C(value[0:40], 0)) != want {
		return BlobHandle{}, false
	}
	return BlobHandle{
		FileNum: binary.LittleEndian.Uint64(value[16:24]),
		Offset:  binary.LittleEndian.Uint64(value[24:32]),
		Len:     binary.LittleEndian.Uint64(value[32:40]),
	}, true
}

// BlobPath 返回 dirname 下的 "BLOB-<num>.blob" 路径。
func BlobPath(dirname string, fileNum uint64) string {
	return filepath.Join(dirname, fmt.Sprintf("BLOB-%d.blob", fileNum))
}

// BlobRecord 是一條已校验的 blob 记录。
type BlobRecord struct {
	Key   []byte
	Seq   uint64
	Value []byte
}

func encodeBlobRecord(key []byte, seq uint64, value []byte, comp Compression, zstdLevel int) ([]byte, error) {
	buf := make([]byte, 0, len(key)+len(value)+32)
	buf = AppendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	var b8 [8]byte
	binary.LittleEndian.PutUint64(b8[:], seq)
	buf = append(buf, b8[:]...)
	buf = append(buf, comp.ToU8())
	stored, err := CompressLevel(comp, value, zstdLevel)
	if err != nil {
		return nil, err
	}
	buf = AppendUvarint(buf, uint64(len(stored)))
	buf = append(buf, stored...)
	c := MaskCRC(CRC32C(buf, 0))
	var cb [4]byte
	binary.LittleEndian.PutUint32(cb[:], c)
	buf = append(buf, cb[:]...)
	return buf, nil
}

// AppendBlobRecord 追加一条 blob 记录并 fsync，返回记录在文件中的偏移。
// 记录格式：keylen uvarint + key + seq u64LE + codec u8 + stored_len uvarint
// + stored + masked crc32c u32LE。
func AppendBlobRecord(dirname string, fileNum uint64, key []byte, seq uint64, value []byte, comp Compression, zstdLevel int) (uint64, error) {
	rec, err := encodeBlobRecord(key, seq, value, comp, zstdLevel)
	if err != nil {
		return 0, err
	}
	path := BlobPath(dirname, fileNum)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o666)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	off := uint64(st.Size())
	if _, err := f.WriteAt(rec, int64(off)); err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	return off, nil
}

// ReadBlobRecord 读取、CRC 校验并解压一条记录。
func ReadBlobRecord(dirname string, fileNum uint64, offset uint64) (BlobRecord, error) {
	data, err := os.ReadFile(BlobPath(dirname, fileNum))
	if err != nil {
		return BlobRecord{}, err
	}
	return ReadBlobRecordFromData(data, offset)
}

// ReadBlobRecordFromData 从整文件镜像解析一条记录（由调用方负责缓存）。
func ReadBlobRecordFromData(data []byte, offset uint64) (BlobRecord, error) {
	if offset >= uint64(len(data)) {
		return BlobRecord{}, ErrCorruption
	}
	pos := int(offset)
	recStart := pos
	kl, klLen, err := DecodeUvarint(data[pos:])
	if err != nil {
		return BlobRecord{}, ErrCorruption
	}
	pos += klLen
	ks, err := CheckedSlice(data, pos, kl)
	if err != nil {
		return BlobRecord{}, ErrCorruption
	}
	pos += len(ks)
	key := append([]byte(nil), ks...)
	if pos+8 > len(data) {
		return BlobRecord{}, ErrCorruption
	}
	seq := binary.LittleEndian.Uint64(data[pos : pos+8])
	pos += 8
	if pos+1 > len(data) {
		return BlobRecord{}, ErrCorruption
	}
	codec := data[pos]
	pos++
	if codec > 3 { // 0 none, 1 snappy, 2 zstd, 3 lz4
		return BlobRecord{}, ErrCorruption
	}
	vl, vlLen, err := DecodeUvarint(data[pos:])
	if err != nil {
		return BlobRecord{}, ErrCorruption
	}
	pos += vlLen
	stored, err := CheckedSlice(data, pos, vl)
	if err != nil {
		return BlobRecord{}, ErrCorruption
	}
	pos += len(stored)
	if pos+4 > len(data) {
		return BlobRecord{}, ErrCorruption
	}
	want := binary.LittleEndian.Uint32(data[pos : pos+4])
	if MaskCRC(CRC32C(data[recStart:pos], 0)) != want {
		return BlobRecord{}, ErrCorruption
	}
	comp := CompressionFromU8(codec)
	val, err := Decompress(comp, stored)
	if err != nil {
		return BlobRecord{}, err
	}
	return BlobRecord{Key: key, Seq: seq, Value: val}, nil
}
