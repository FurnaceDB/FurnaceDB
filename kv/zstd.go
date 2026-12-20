// zstd.go 对应 Zig: src/kv/zstd.zig
//
// Go 版本使用纯 Go zstd 实现（github.com/klauspost/compress/zstd），
// 帧格式与 Zig 相同：varint(未压缩长度) ++ 标准 zstd frame。
// 偏差：压缩字节流不保证与系统 libzstd 逐字节一致，但双方标准 frame 可互解。
package kv

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	zstdMaxDecodeBytes = 1 << 30
	zstdDecodeMaxBytes = zstdMaxDecodeBytes
)

var (
	zstdOnce     sync.Once
	zstdEncoders [23]*zstd.Encoder
	zstdDecoder  *zstd.Decoder
	zstdInitErr  error
)

func zstdInit() error {
	zstdOnce.Do(func() {
		for i := 1; i <= 22; i++ {
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(i)))
			if err != nil {
				zstdInitErr = err
				return
			}
			zstdEncoders[i] = enc
		}
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderMaxMemory(zstdDecodeMaxBytes),
			zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			zstdInitErr = err
			return
		}
		zstdDecoder = dec
	})
	return zstdInitErr
}

// ZstdAvailable 返回 zstd 编解码器是否可用。
func ZstdAvailable() bool { return zstdInit() == nil }

func zstdEncodeLevel(input []byte, level int) ([]byte, error) {
	if err := zstdInit(); err != nil {
		return nil, ErrUnsupportedCompression
	}
	out := AppendUvarint(nil, uint64(len(input)))
	if len(input) == 0 {
		return out, nil
	}
	if level < 1 {
		level = 1
	}
	if level > 22 {
		level = 22
	}
	frame := zstdEncoders[level].EncodeAll(input, nil)
	out = append(out, frame...)
	return out, nil
}

func zstdDecode(input []byte) ([]byte, error) {
	if err := zstdInit(); err != nil {
		return nil, ErrUnsupportedCompression
	}
	var want uint64
	var shift uint
	var pos int
	for {
		if pos >= len(input) {
			return nil, ErrCorruption
		}
		if pos >= 10 {
			return nil, ErrCorruption
		}
		b := input[pos]
		pos++
		if shift > 56 {
			return nil, ErrCorruption
		}
		want |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
	}
	if want == 0 {
		return []byte{}, nil
	}
	if want > zstdMaxDecodeBytes {
		return nil, ErrCorruption
	}
	if pos >= len(input) {
		return nil, ErrCorruption
	}
	// WithDecodeAllCapLimit bounds the decoder to cap(dst)=want so a tiny
	// frame cannot expand to huge output before the length check.
	out, err := zstdDecoder.DecodeAll(input[pos:], make([]byte, 0, int(want)))
	if err != nil {
		return nil, ErrCorruption
	}
	if len(out) != int(want) {
		return nil, ErrCorruption
	}
	return out, nil
}
