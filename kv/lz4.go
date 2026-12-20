// lz4.go 对应 Zig: src/kv/lz4.zig
//
// 帧格式：varint(未压缩长度) ++ 裸 LZ4 block 序列。
// 编码算法逐行移植自 Zig 参考实现。
package kv

import "encoding/binary"

const (
	lz4MinMatch      = 4
	lz4HashBits      = 14
	lz4HashSize      = 1 << lz4HashBits
	lz4LastLiterals  = 5
	lz4MaxDecodeSize = 1 << 30
)

func lz4Hash32(u uint32) int {
	return int((u * 2654435761) >> 18)
}

func lz4Load32(b []byte, i int) uint32 {
	return uint32(b[i]) | uint32(b[i+1])<<8 | uint32(b[i+2])<<16 | uint32(b[i+3])<<24
}

func lz4WriteLen(out []byte, initial, length int) []byte {
	remaining := length - initial
	for remaining >= 0xFF {
		out = append(out, 0xFF)
		remaining -= 0xFF
	}
	return append(out, byte(remaining))
}

func lz4Encode(input []byte) []byte {
	out := make([]byte, 0, len(input)+len(input)/255+8)
	out = AppendUvarint(out, uint64(len(input)))
	if len(input) == 0 {
		return out
	}
	table := make([]int, lz4HashSize)
	has := make([]bool, lz4HashSize)
	anchor := 0
	i := 0
	mflimit := 0
	if len(input) > 12+lz4LastLiterals {
		mflimit = len(input) - 12 - lz4LastLiterals
	}
	for i < mflimit {
		h := lz4Hash32(lz4Load32(input, i))
		ref := table[h]
		refSet := has[h]
		table[h] = i
		has[h] = true
		if !refSet || ref >= i || i-ref > 0xFFFF || lz4Load32(input, ref) != lz4Load32(input, i) {
			i++
			continue
		}
		litStart := i
		matchStart := ref
		for litStart > anchor && matchStart > 0 && input[litStart-1] == input[matchStart-1] {
			litStart--
			matchStart--
		}
		mlen := lz4MinMatch
		for i+mlen < len(input) && ref+mlen < len(input) && input[i+mlen] == input[ref+mlen] {
			mlen++
		}
		litLen := litStart - anchor
		totalMatch := (i - litStart) + mlen
		offset := litStart - matchStart
		tokLit := litLen
		if tokLit >= 15 {
			tokLit = 15
		}
		extraMatch := totalMatch - lz4MinMatch
		tokMat := extraMatch
		if tokMat >= 15 {
			tokMat = 15
		}
		out = append(out, byte((tokLit<<4)|tokMat))
		if litLen >= 15 {
			out = lz4WriteLen(out, 15, litLen)
		}
		out = append(out, input[anchor:litStart]...)
		out = append(out, byte(offset&0xFF), byte((offset>>8)&0xFF))
		if extraMatch >= 15 {
			out = lz4WriteLen(out, 15, extraMatch)
		}
		anchor = litStart + totalMatch
		i = anchor
		if i < mflimit {
			h2 := lz4Hash32(lz4Load32(input, i))
			table[h2] = i
			has[h2] = true
		}
	}
	remaining := len(input) - anchor
	tokLit := remaining
	if tokLit >= 15 {
		tokLit = 15
	}
	out = append(out, byte(tokLit<<4))
	if remaining >= 15 {
		out = lz4WriteLen(out, 15, remaining)
	}
	out = append(out, input[anchor:]...)
	return out
}

func lz4Decode(input []byte) ([]byte, error) {
	var pos int
	var uncompressedLen uint64
	var shift uint
	for {
		if pos >= len(input) {
			return nil, ErrCorruption
		}
		b := input[pos]
		pos++
		uncompressedLen |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
		if shift >= 35 {
			return nil, ErrCorruption
		}
	}
	if uncompressedLen > lz4MaxDecodeSize {
		return nil, ErrCorruption
	}
	out := make([]byte, int(uncompressedLen))
	written := 0
	for pos < len(input) {
		token := input[pos]
		pos++
		litLen := int(token >> 4)
		if litLen == 15 {
			for {
				if pos >= len(input) {
					return nil, ErrCorruption
				}
				b := input[pos]
				pos++
				litLen += int(b)
				if b != 0xFF {
					break
				}
				if litLen > len(out) {
					return nil, ErrCorruption
				}
			}
		}
		if pos+litLen > len(input) || written+litLen > len(out) {
			return nil, ErrCorruption
		}
		copy(out[written:written+litLen], input[pos:pos+litLen])
		pos += litLen
		written += litLen
		if pos >= len(input) {
			break
		}
		if pos+2 > len(input) {
			return nil, ErrCorruption
		}
		offset := int(binary.LittleEndian.Uint16(input[pos : pos+2]))
		pos += 2
		if offset == 0 || offset > written {
			return nil, ErrCorruption
		}
		matchLen := int(token&0x0F) + lz4MinMatch
		if matchLen == lz4MinMatch+15 {
			for {
				if pos >= len(input) {
					return nil, ErrCorruption
				}
				b := input[pos]
				pos++
				matchLen += int(b)
				if b != 0xFF {
					break
				}
				if written+matchLen > len(out) {
					return nil, ErrCorruption
				}
			}
		}
		if written+matchLen > len(out) {
			return nil, ErrCorruption
		}
		for k := 0; k < matchLen; k++ {
			out[written] = out[written-offset]
			written++
		}
	}
	if written != len(out) {
		return nil, ErrCorruption
	}
	return out, nil
}
