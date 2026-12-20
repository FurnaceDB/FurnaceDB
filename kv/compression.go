// compression.go 对应 Zig: src/kv/compression.zig
package kv

// Compression 是块压缩编解码器选择，tag 字节与 SST block trailer 一致。
type Compression uint8

const (
	CompressionNone   Compression = 0
	CompressionSnappy Compression = 1
	CompressionZstd   Compression = 2
	CompressionLZ4    Compression = 3
)

// Name 返回人类可读的编解码器名称。
func (c Compression) Name() string {
	switch c {
	case CompressionNone:
		return "NoCompression"
	case CompressionSnappy:
		return "Snappy"
	case CompressionZstd:
		return "Zstd"
	case CompressionLZ4:
		return "LZ4"
	default:
		return "Unknown"
	}
}

// IsSupported 返回编解码器在当前构建中是否可用。
func (c Compression) IsSupported() bool {
	switch c {
	case CompressionNone, CompressionSnappy, CompressionLZ4:
		return true
	case CompressionZstd:
		return ZstdAvailable()
	default:
		return false
	}
}

// ToU8 返回 block trailer tag 字节。
func (c Compression) ToU8() uint8 { return uint8(c) }

// CompressionFromU8 解析 trailer tag；未知值映射回 CompressionNone，
// 与 Zig `fromU8` 一致（调用方需先校验原始字节是否合法）。
func CompressionFromU8(v uint8) Compression {
	switch Compression(v) {
	case CompressionNone, CompressionSnappy, CompressionZstd, CompressionLZ4:
		return Compression(v)
	default:
		return CompressionNone
	}
}

// Compress 用指定编解码器压缩 block（zstd 默认 level 3）。
func Compress(c Compression, input []byte) ([]byte, error) {
	return CompressLevel(c, input, 3)
}

// CompressLevel 是带 level 的压缩（仅 zstd 使用，范围钳制到 [1,22]）。
func CompressLevel(c Compression, input []byte, zstdLevel int) ([]byte, error) {
	switch c {
	case CompressionNone:
		out := make([]byte, len(input))
		copy(out, input)
		return out, nil
	case CompressionSnappy:
		return snappyEncode(input), nil
	case CompressionLZ4:
		return lz4Encode(input), nil
	case CompressionZstd:
		return zstdEncodeLevel(input, zstdLevel)
	default:
		return nil, ErrUnsupportedCompression
	}
}

// Decompress 用指定编解码器解压 block。
func Decompress(c Compression, input []byte) ([]byte, error) {
	switch c {
	case CompressionNone:
		out := make([]byte, len(input))
		copy(out, input)
		return out, nil
	case CompressionSnappy:
		return snappyDecode(input)
	case CompressionLZ4:
		return lz4Decode(input)
	case CompressionZstd:
		return zstdDecode(input)
	default:
		return nil, ErrUnsupportedCompression
	}
}
