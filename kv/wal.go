// wal.go 对应 Zig: src/kv/wal.zig
package kv

import (
	"encoding/binary"
	"os"
)

// WALBlockSize 是 WAL 物理块大小（32KB）。
const WALBlockSize = 32 * 1024

// WALHeaderSize 是记录头长度：maskedCRC(4 LE)+len(2 LE)+type(1)。
const WALHeaderSize = 7

// WALRecordType 是 WAL 逻辑记录分片类型。
type WALRecordType uint8

const (
	WALRecordZero   WALRecordType = 0
	WALRecordFull   WALRecordType = 1
	WALRecordFirst  WALRecordType = 2
	WALRecordMiddle WALRecordType = 3
	WALRecordLast   WALRecordType = 4
)

// WalWriter 缓冲分帧后的 WAL 记录直到 Sync 写盘。
type WalWriter struct {
	Buf         []byte
	BlockOffset int
	SyncedLen   int
}

// NewWalWriter 返回空 WAL 写入器。
func NewWalWriter() *WalWriter { return &WalWriter{} }

// Deinit 兼容释放（Go GC）。
func (w *WalWriter) Deinit() {}

// BytesBuffered 返回内存中已分帧字节数。
func (w *WalWriter) BytesBuffered() int { return len(w.Buf) }

func (w *WalWriter) emit(typ WALRecordType, payload []byte) {
	crc := CRC32C([]byte{byte(typ)}, 0)
	crc = CRC32C(payload, crc)
	masked := MaskCRC(crc)
	var hdr [WALHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], masked)
	binary.LittleEndian.PutUint16(hdr[4:6], uint16(len(payload)))
	hdr[6] = byte(typ)
	w.Buf = append(w.Buf, hdr[:]...)
	w.Buf = append(w.Buf, payload...)
	w.BlockOffset += WALHeaderSize + len(payload)
}

// AddRecord 追加一条逻辑记录，按 32KB 块边界自动分片。
func (w *WalWriter) AddRecord(payload []byte) {
	remaining := payload
	first := true
	for len(remaining) > 0 {
		leftover := WALBlockSize - w.BlockOffset
		if leftover < WALHeaderSize {
			for i := 0; i < leftover; i++ {
				w.Buf = append(w.Buf, 0)
			}
			w.BlockOffset = 0
		}
		avail := WALBlockSize - w.BlockOffset - WALHeaderSize
		fragLen := avail
		if len(remaining) < fragLen {
			fragLen = len(remaining)
		}
		last := fragLen == len(remaining)
		var typ WALRecordType
		if first && last {
			typ = WALRecordFull
		} else if first {
			typ = WALRecordFirst
		} else if last {
			typ = WALRecordLast
		} else {
			typ = WALRecordMiddle
		}
		w.emit(typ, remaining[:fragLen])
		remaining = remaining[fragLen:]
		first = false
	}
}

// Sync 把自上次 Sync 以来追加的字节通过尾写持久化并 fsync。
// 若磁盘文件大小与 SyncedLen 不一致（外部截断/撕裂尾），回退整文件重写。
func (w *WalWriter) Sync(path string) error {
	if len(w.Buf) == w.SyncedLen {
		return nil
	}
	tail := w.Buf[w.SyncedLen:]
	repaired := false
	f, err := os.OpenFile(path, os.O_WRONLY, 0o666)
	if err != nil {
		if os.IsNotExist(err) {
			f, err = os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o666)
		}
		if err != nil {
			return err
		}
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if st.Size() != int64(w.SyncedLen) {
		repaired = true
	} else {
		if _, err := f.WriteAt(tail, int64(w.SyncedLen)); err != nil {
			f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	f.Close()
	if repaired {
		if err := os.WriteFile(path, w.Buf, 0o666); err != nil {
			return err
		}
		f2, err := os.OpenFile(path, os.O_WRONLY, 0o666)
		if err != nil {
			return err
		}
		if err := f2.Sync(); err != nil {
			f2.Close()
			return err
		}
		f2.Close()
	}
	w.SyncedLen = len(w.Buf)
	return nil
}

// Reset 丢弃缓冲字节并清零块偏移/同步标记。
func (w *WalWriter) Reset() {
	w.Buf = w.Buf[:0]
	w.BlockOffset = 0
	w.SyncedLen = 0
}

// ReadRecords 从 WAL 文件镜像重组所有逻辑记录。
// 截断/CRC 失败时停止并返回之前已完整组装的记录（等价 Zig break）。
func ReadRecords(data []byte) [][]byte {
	var out [][]byte
	var cur []byte
	inFragment := false
	off := 0
	for off+WALHeaderSize <= len(data) {
		blockOff := off % WALBlockSize
		if WALBlockSize-blockOff < WALHeaderSize {
			off += WALBlockSize - blockOff
			continue
		}
		hdr := data[off : off+WALHeaderSize]
		wantCRC := binary.LittleEndian.Uint32(hdr[0:4])
		length := int(binary.LittleEndian.Uint16(hdr[4:6]))
		typInt := hdr[6]
		if typInt == 0 && length == 0 {
			off += WALBlockSize - blockOff
			continue
		}
		if off+WALHeaderSize+length > len(data) {
			break
		}
		payload := data[off+WALHeaderSize : off+WALHeaderSize+length]
		typ := WALRecordType(typInt)
		if typInt > 4 {
			off += WALHeaderSize + length
			continue
		}
		crc := CRC32C([]byte{typInt}, 0)
		crc = CRC32C(payload, crc)
		if MaskCRC(crc) != wantCRC {
			break
		}
		switch typ {
		case WALRecordFull:
			out = append(out, append([]byte(nil), payload...))
			cur = cur[:0]
			inFragment = false
		case WALRecordFirst:
			cur = append(cur[:0], payload...)
			inFragment = true
		case WALRecordMiddle:
			if inFragment {
				cur = append(cur, payload...)
			}
		case WALRecordLast:
			if inFragment {
				cur = append(cur, payload...)
				out = append(out, append([]byte(nil), cur...))
				cur = cur[:0]
				inFragment = false
			}
		}
		off += WALHeaderSize + length
	}
	return out
}

// ReadFileRecords 读取并重组 WAL 文件；文件不存在视为空。
func ReadFileRecords(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return ReadRecords(data), nil
}

// FreeRecords 兼容释放（Go GC）。
func FreeRecords(recs [][]byte) {}
