// snappy.go 对应 Zig: src/kv/snappy.zig
//
// Snappy block 格式（与 golang/snappy 兼容）：裸 block，无 stream header。
// 编码算法逐行移植自 Zig 参考实现，保证相同输入产生相同字节序列。
package kv

import "encoding/binary"

const (
	snappyMaxDecodeBytes    = 1 << 30
	snappyMaxHashTableBits  = 14
	snappyMaxHashTableSize  = 1 << snappyMaxHashTableBits
	snappyInputMargin       = 16 - 1
	snappyMinNonLiteralSize = 1 + 4 + snappyInputMargin
)

func snappyHash4(u uint32, shift uint) int {
	return int((u * 0x1e35a7bd) >> shift)
}

func snappyLoad32(b []byte, i int) uint32 {
	return uint32(b[i]) | uint32(b[i+1])<<8 | uint32(b[i+2])<<16 | uint32(b[i+3])<<24
}

func snappyEmitLiteral(out []byte, lit []byte) []byte {
	n := len(lit) - 1
	switch {
	case n < 60:
		out = append(out, byte(n<<2))
	case n < 256:
		out = append(out, 60<<2, byte(n))
	case n < 65536:
		out = append(out, 61<<2, byte(n), byte(n>>8))
	case n < 16777216:
		out = append(out, 62<<2, byte(n), byte(n>>8), byte(n>>16))
	default:
		out = append(out, 63<<2, byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
	}
	return append(out, lit...)
}

func snappyEmitCopyLessThan64(out []byte, offset, length int) []byte {
	if length < 12 && offset < 2048 {
		tag := byte(((length - 4) << 5) | (((offset >> 8) & 0x7) << 2) | 1)
		return append(out, tag, byte(offset&0xff))
	}
	tag := byte(((length - 1) << 2) | 2)
	return append(out, tag, byte(offset&0xff), byte((offset>>8)&0xff))
}

func snappyEmitCopyLong(out []byte, offset, length int) []byte {
	remaining := length
	for remaining >= 68 {
		out = snappyEmitCopyLessThan64(out, offset, 64)
		remaining -= 64
	}
	if remaining > 64 {
		out = snappyEmitCopyLessThan64(out, offset, 60)
		remaining -= 60
	}
	if remaining > 0 {
		out = snappyEmitCopyLessThan64(out, offset, remaining)
	}
	return out
}

func snappyEncode(input []byte) []byte {
	out := make([]byte, 0, len(input)+len(input)/6+8)
	out = AppendUvarint(out, uint64(len(input)))
	if len(input) < snappyMinNonLiteralSize {
		if len(input) > 0 {
			out = snappyEmitLiteral(out, input)
		}
		return out
	}

	const shift = 32 - snappyMaxHashTableBits
	table := make([]uint16, snappyMaxHashTableSize)
	nextEmit := 0
	skip := 32
	nextHash := 1
	s := 1
	limit := 0
	if len(input) > snappyInputMargin {
		limit = len(input) - snappyInputMargin
	}

	for s < limit {
		cur := snappyLoad32(input, s)
		h := snappyHash4(cur, shift)
		candidate := int(table[h])
		table[h] = uint16(s)
		if candidate == 0 || snappyLoad32(input, candidate) != cur {
			s++
			if s >= nextHash {
				skip += skip >> 5
				s = nextHash + skip
				nextHash = s
			}
			continue
		}

		origC := candidate
		a := s
		b := candidate
		for a > nextEmit && b > 0 && input[a-1] == input[b-1] {
			a--
			b--
		}
		if a > nextEmit {
			out = snappyEmitLiteral(out, input[nextEmit:a])
		}
		fwd := 4
		for s+fwd < len(input) && origC+fwd < len(input) && input[s+fwd] == input[origC+fwd] {
			fwd++
			if fwd >= 1<<20 {
				break
			}
		}
		matchLen := (s - a) + fwd
		offset := s - origC
		if offset == 0 || offset >= 65536 {
			out = snappyEmitLiteral(out, input[a:a+matchLen])
			nextEmit = a + matchLen
			s = nextEmit + 1
			skip = 32
			nextHash = s
			continue
		}
		if matchLen <= 64 {
			out = snappyEmitCopyLessThan64(out, offset, matchLen)
		} else {
			out = snappyEmitCopyLong(out, offset, matchLen)
		}
		nextEmit = a + matchLen
		s = nextEmit
		if s < limit {
			h = snappyHash4(snappyLoad32(input, s-1), shift)
			table[h] = uint16(s - 1)
		}
		skip = 32
		nextHash = s + skip
	}
	if nextEmit < len(input) {
		out = snappyEmitLiteral(out, input[nextEmit:])
	}
	return out
}

func snappyDecode(input []byte) ([]byte, error) {
	var pos int
	var uncompressedLen uint64
	var shift uint
	for {
		if pos >= len(input) {
			return nil, ErrCorruption
		}
		b := input[pos]
		pos++
		if shift >= 32 && (b&0x7f) != 0 {
			return nil, ErrCorruption
		}
		uncompressedLen |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
		if shift >= 35 {
			return nil, ErrCorruption
		}
	}
	if uncompressedLen > snappyMaxDecodeBytes {
		return nil, ErrTooLarge
	}
	out := make([]byte, int(uncompressedLen))
	written := 0
	for pos < len(input) {
		tag := input[pos]
		pos++
		switch tag & 3 {
		case 0:
			length := int(tag >> 2)
			if length < 60 {
				length++
			} else {
				extra := length - 59
				if pos+extra > len(input) {
					return nil, ErrCorruption
				}
				length = 0
				for i := 0; i < extra; i++ {
					length |= int(input[pos+i]) << (8 * i)
				}
				pos += extra
				length++
				if length < 0 {
					return nil, ErrCorruption
				}
			}
			if pos+length > len(input) || written+length > len(out) {
				return nil, ErrCorruption
			}
			copy(out[written:written+length], input[pos:pos+length])
			pos += length
			written += length
		case 1:
			length := (int(tag>>5) & 0x7) + 4
			if pos >= len(input) {
				return nil, ErrCorruption
			}
			offset := ((int(tag>>2) & 0x7) << 8) | int(input[pos])
			pos++
			if offset == 0 || offset > written || written+length > len(out) {
				return nil, ErrCorruption
			}
			for i := 0; i < length; i++ {
				out[written] = out[written-offset]
				written++
			}
		case 2:
			length := int(tag>>2) + 1
			if pos+2 > len(input) {
				return nil, ErrCorruption
			}
			offset := int(input[pos]) | int(input[pos+1])<<8
			pos += 2
			if offset == 0 || offset > written || written+length > len(out) {
				return nil, ErrCorruption
			}
			for i := 0; i < length; i++ {
				out[written] = out[written-offset]
				written++
			}
		default:
			length := int(tag>>2) + 1
			if pos+4 > len(input) {
				return nil, ErrCorruption
			}
			offset := int(binary.LittleEndian.Uint32(input[pos : pos+4]))
			pos += 4
			if offset == 0 || offset > written || written+length > len(out) {
				return nil, ErrCorruption
			}
			for i := 0; i < length; i++ {
				out[written] = out[written-offset]
				written++
			}
		}
	}
	if written != len(out) {
		return nil, ErrCorruption
	}
	return out, nil
}
