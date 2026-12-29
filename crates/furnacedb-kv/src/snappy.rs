//! Byte-compatible Snappy block codec (raw block, no stream header).
//!
//! 对应 Zig: `src/kv/snappy.zig`；对应 Go: `kv/snappy.go`。
//!
//! The encoder is a line-by-line port of the Zig reference implementation so
//! identical input yields identical output bytes (verified against
//! `testdata/zigvec/snappy_text.bin`).

use crate::errors::{Error, Result};
use crate::util::append_uvarint;

const SNAPPY_MAX_DECODE_BYTES: u64 = 64 << 20;
const SNAPPY_MAX_HASH_TABLE_BITS: u32 = 14;
const SNAPPY_MAX_HASH_TABLE_SIZE: usize = 1 << SNAPPY_MAX_HASH_TABLE_BITS;
const SNAPPY_INPUT_MARGIN: usize = 16 - 1;
const SNAPPY_MIN_NON_LITERAL_SIZE: usize = 1 + 4 + SNAPPY_INPUT_MARGIN;

fn snappy_hash4(u: u32, shift: u32) -> usize {
    (u.wrapping_mul(0x1e35_a7bd) >> shift) as usize
}

fn snappy_load32(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
}

fn snappy_emit_literal(out: &mut Vec<u8>, lit: &[u8]) {
    if lit.is_empty() {
        return;
    }
    let n = lit.len() - 1;
    if n < 60 {
        out.push((n << 2) as u8);
    } else if n < 256 {
        out.push(60 << 2);
        out.push(n as u8);
    } else if n < 65536 {
        out.push(61 << 2);
        out.push(n as u8);
        out.push((n >> 8) as u8);
    } else if n < 16_777_216 {
        out.push(62 << 2);
        out.push(n as u8);
        out.push((n >> 8) as u8);
        out.push((n >> 16) as u8);
    } else {
        out.push(63 << 2);
        out.push(n as u8);
        out.push((n >> 8) as u8);
        out.push((n >> 16) as u8);
        out.push((n >> 24) as u8);
    }
    out.extend_from_slice(lit);
}

fn snappy_emit_copy_less_than_64(out: &mut Vec<u8>, offset: usize, length: usize) {
    if length < 12 && offset < 2048 {
        let tag = (((length - 4) << 5) | (((offset >> 8) & 0x7) << 2) | 1) as u8;
        out.push(tag);
        out.push((offset & 0xff) as u8);
        return;
    }
    let tag = (((length - 1) << 2) | 2) as u8;
    out.push(tag);
    out.push((offset & 0xff) as u8);
    out.push(((offset >> 8) & 0xff) as u8);
}

fn snappy_emit_copy_long(out: &mut Vec<u8>, offset: usize, length: usize) {
    let mut remaining = length;
    while remaining >= 68 {
        snappy_emit_copy_less_than_64(out, offset, 64);
        remaining -= 64;
    }
    if remaining > 64 {
        snappy_emit_copy_less_than_64(out, offset, 60);
        remaining -= 60;
    }
    if remaining > 0 {
        snappy_emit_copy_less_than_64(out, offset, remaining);
    }
}

/// Encode `input` into the Snappy raw block format with a uvarint length
/// prefix.
pub fn snappy_encode(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() + input.len() / 6 + 8);
    append_uvarint(&mut out, input.len() as u64);
    if input.len() < SNAPPY_MIN_NON_LITERAL_SIZE {
        if !input.is_empty() {
            snappy_emit_literal(&mut out, input);
        }
        return out;
    }

    let shift = 32 - SNAPPY_MAX_HASH_TABLE_BITS;
    let mut table = vec![0u16; SNAPPY_MAX_HASH_TABLE_SIZE];
    let mut next_emit = 0usize;
    let mut skip = 32usize;
    let mut next_hash = 1usize;
    let mut s = 1usize;
    let limit = if input.len() > SNAPPY_INPUT_MARGIN {
        input.len() - SNAPPY_INPUT_MARGIN
    } else {
        0
    };

    while s < limit {
        let cur = snappy_load32(input, s);
        let h = snappy_hash4(cur, shift);
        let candidate = table[h] as usize;
        table[h] = s as u16;
        if candidate == 0 || snappy_load32(input, candidate) != cur {
            s += 1;
            if s >= next_hash {
                skip += skip >> 5;
                s = next_hash + skip;
                next_hash = s;
            }
            continue;
        }

        let orig_c = candidate;
        let mut a = s;
        let mut b = candidate;
        while a > next_emit && b > 0 && input[a - 1] == input[b - 1] {
            a -= 1;
            b -= 1;
        }
        if a > next_emit {
            snappy_emit_literal(&mut out, &input[next_emit..a]);
        }
        let mut fwd = 4usize;
        while s + fwd < input.len()
            && orig_c + fwd < input.len()
            && input[s + fwd] == input[orig_c + fwd]
        {
            fwd += 1;
            if fwd >= 1 << 20 {
                break;
            }
        }
        let match_len = (s - a) + fwd;
        let offset = s - orig_c;
        if offset == 0 || offset >= 65536 {
            snappy_emit_literal(&mut out, &input[a..a + match_len]);
            next_emit = a + match_len;
            s = next_emit + 1;
            skip = 32;
            next_hash = s;
            continue;
        }
        if match_len <= 64 {
            snappy_emit_copy_less_than_64(&mut out, offset, match_len);
        } else {
            snappy_emit_copy_long(&mut out, offset, match_len);
        }
        next_emit = a + match_len;
        s = next_emit;
        if s < limit {
            let h2 = snappy_hash4(snappy_load32(input, s - 1), shift);
            table[h2] = (s - 1) as u16;
        }
        skip = 32;
        next_hash = s + skip;
    }
    if next_emit < input.len() {
        snappy_emit_literal(&mut out, &input[next_emit..]);
    }
    out
}

/// Decode a Snappy raw block with uvarint length prefix.
///
/// Hostile inputs return `Err(TooLarge)` when the declared output exceeds the
/// 1 GiB safety bound, or `Err(Corruption)` for malformed/truncated data.
pub fn snappy_decode(input: &[u8]) -> Result<Vec<u8>> {
    let mut pos = 0usize;
    let mut uncompressed_len: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if pos >= input.len() {
            return Err(Error::Corruption);
        }
        let b = input[pos];
        pos += 1;
        if shift >= 32 && (b & 0x7f) != 0 {
            return Err(Error::Corruption);
        }
        uncompressed_len |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            break;
        }
        shift += 7;
        if shift >= 35 {
            return Err(Error::Corruption);
        }
    }
    if uncompressed_len > SNAPPY_MAX_DECODE_BYTES {
        return Err(Error::TooLarge);
    }
    let mut out = vec![0u8; uncompressed_len as usize];
    let mut written = 0usize;
    while pos < input.len() {
        let tag = input[pos];
        pos += 1;
        match tag & 3 {
            0 => {
                let mut length = usize::from(tag >> 2);
                if length < 60 {
                    length += 1;
                } else {
                    let extra = length - 59;
                    if extra > input.len() - pos {
                        return Err(Error::Corruption);
                    }
                    let mut len64: u64 = 0;
                    for i in 0..extra {
                        len64 |= u64::from(input[pos + i]) << (8 * i);
                    }
                    pos += extra;
                    len64 = len64.checked_add(1).ok_or(Error::Corruption)?;
                    if len64 > out.len() as u64 {
                        return Err(Error::Corruption);
                    }
                    length = len64 as usize;
                }
                if length > input.len() - pos || length > out.len() - written {
                    return Err(Error::Corruption);
                }
                out[written..written + length].copy_from_slice(&input[pos..pos + length]);
                pos += length;
                written += length;
            }
            1 => {
                let length = usize::from((tag >> 5) & 0x7) + 4;
                if pos >= input.len() {
                    return Err(Error::Corruption);
                }
                let offset = (usize::from((tag >> 2) & 0x7) << 8) | usize::from(input[pos]);
                pos += 1;
                if offset == 0 || offset > written || written + length > out.len() {
                    return Err(Error::Corruption);
                }
                for _ in 0..length {
                    out[written] = out[written - offset];
                    written += 1;
                }
            }
            2 => {
                let length = usize::from(tag >> 2) + 1;
                if pos + 2 > input.len() {
                    return Err(Error::Corruption);
                }
                let offset = usize::from(input[pos]) | (usize::from(input[pos + 1]) << 8);
                pos += 2;
                if offset == 0 || offset > written || written + length > out.len() {
                    return Err(Error::Corruption);
                }
                for _ in 0..length {
                    out[written] = out[written - offset];
                    written += 1;
                }
            }
            _ => {
                let length = usize::from(tag >> 2) + 1;
                if pos + 4 > input.len() {
                    return Err(Error::Corruption);
                }
                let offset = u32::from_le_bytes([
                    input[pos],
                    input[pos + 1],
                    input[pos + 2],
                    input[pos + 3],
                ]) as usize;
                pos += 4;
                if offset == 0 || offset > written || written + length > out.len() {
                    return Err(Error::Corruption);
                }
                for _ in 0..length {
                    out[written] = out[written - offset];
                    written += 1;
                }
            }
        }
    }
    if written != out.len() {
        return Err(Error::Corruption);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snappy_known_literal_vector_and_hostile() {
        let raw = [0x03, 0x08, b'f', b'o', b'o'];
        assert_eq!(snappy_decode(&raw).unwrap(), b"foo");
        assert_eq!(
            snappy_decode(&[0x80, 0x80, 0x80, 0x80, 0x08]),
            Err(Error::TooLarge)
        );
        assert_eq!(snappy_decode(&[0x05, 0x08, b'a']), Err(Error::Corruption));
        assert_eq!(snappy_decode(&[]), Err(Error::Corruption));
    }

    #[test]
    fn zig_vector_snappy_text() {
        const TEXT: &str = "hello world, hello world hello world 1234567890 abcdef abcdef abcdef";
        let path = format!(
            "{}/../../testdata/zigvec/snappy_text.bin",
            env!("CARGO_MANIFEST_DIR")
        );
        let want = std::fs::read(&path).unwrap();
        assert_eq!(
            snappy_encode(TEXT.as_bytes()),
            want,
            "snappy encode mismatch"
        );
        let dec = snappy_decode(&want).unwrap();
        assert_eq!(dec, TEXT.as_bytes());
    }

    #[test]
    fn snappy_roundtrip_various_inputs() {
        let inputs: Vec<Vec<u8>> = vec![
            vec![],
            b"a".to_vec(),
            b"hello world, hello world".to_vec(),
            b"abcdefgh".repeat(500),
            b"0123456789abcdef".repeat(800),
            (0..5000usize)
                .map(|i| ((i as u32).wrapping_mul(2246822519) >> 11) as u8)
                .collect(),
        ];
        for input in inputs {
            let enc = snappy_encode(&input);
            let dec = snappy_decode(&enc).unwrap();
            assert_eq!(dec, input);
        }
    }
}
