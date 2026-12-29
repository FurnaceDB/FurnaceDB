//! Byte-compatible LZ4 block codec with uvarint length prefix.
//!
//! 对应 Zig: `src/kv/lz4.zig`；对应 Go: `kv/lz4.go`。
//!
//! Frame layout: `varint(uncompressed_len) ++ raw LZ4 block sequence`.
//! The encoder is a line-by-line port of the Zig reference implementation.

use crate::errors::{Error, Result};
use crate::util::append_uvarint;

const LZ4_MIN_MATCH: usize = 4;
const LZ4_HASH_BITS: u32 = 14;
const LZ4_HASH_SIZE: usize = 1 << LZ4_HASH_BITS;
const LZ4_LAST_LITERALS: usize = 5;
const LZ4_MAX_DECODE_SIZE: u64 = 64 << 20;

fn lz4_hash32(u: u32) -> usize {
    (u.wrapping_mul(2_654_435_761) >> 18) as usize
}

fn lz4_load32(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]])
}

fn lz4_write_len(out: &mut Vec<u8>, initial: usize, length: usize) {
    let mut remaining = length - initial;
    while remaining >= 0xFF {
        out.push(0xFF);
        remaining -= 0xFF;
    }
    out.push(remaining as u8);
}

/// Encode `input` as uvarint length prefix plus a raw LZ4 block.
pub fn lz4_encode(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() + input.len() / 255 + 8);
    append_uvarint(&mut out, input.len() as u64);
    if input.is_empty() {
        return out;
    }
    let mut table = vec![0usize; LZ4_HASH_SIZE];
    let mut has = vec![false; LZ4_HASH_SIZE];
    let mut anchor = 0usize;
    let mut i = 0usize;
    let mflimit = if input.len() > 12 + LZ4_LAST_LITERALS {
        input.len() - 12 - LZ4_LAST_LITERALS
    } else {
        0
    };
    while i < mflimit {
        let h = lz4_hash32(lz4_load32(input, i));
        let reference = table[h];
        let ref_set = has[h];
        table[h] = i;
        has[h] = true;
        if !ref_set
            || reference >= i
            || i - reference > 0xFFFF
            || lz4_load32(input, reference) != lz4_load32(input, i)
        {
            i += 1;
            continue;
        }
        let mut lit_start = i;
        let mut match_start = reference;
        while lit_start > anchor
            && match_start > 0
            && input[lit_start - 1] == input[match_start - 1]
        {
            lit_start -= 1;
            match_start -= 1;
        }
        let mut mlen = LZ4_MIN_MATCH;
        while i + mlen < input.len()
            && reference + mlen < input.len()
            && input[i + mlen] == input[reference + mlen]
        {
            mlen += 1;
        }
        let lit_len = lit_start - anchor;
        let total_match = (i - lit_start) + mlen;
        let offset = lit_start - match_start;
        let tok_lit = lit_len.min(15);
        let extra_match = total_match - LZ4_MIN_MATCH;
        let tok_mat = extra_match.min(15);
        out.push(((tok_lit << 4) | tok_mat) as u8);
        if lit_len >= 15 {
            lz4_write_len(&mut out, 15, lit_len);
        }
        out.extend_from_slice(&input[anchor..lit_start]);
        out.push((offset & 0xFF) as u8);
        out.push(((offset >> 8) & 0xFF) as u8);
        if extra_match >= 15 {
            lz4_write_len(&mut out, 15, extra_match);
        }
        anchor = lit_start + total_match;
        i = anchor;
        if i < mflimit {
            let h2 = lz4_hash32(lz4_load32(input, i));
            table[h2] = i;
            has[h2] = true;
        }
    }
    let remaining = input.len() - anchor;
    let tok_lit = remaining.min(15);
    out.push((tok_lit << 4) as u8);
    if remaining >= 15 {
        lz4_write_len(&mut out, 15, remaining);
    }
    out.extend_from_slice(&input[anchor..]);
    out
}

/// Decode a uvarint-prefixed raw LZ4 block.
///
/// Hostile inputs return [`Error::Corruption`] without panicking.
pub fn lz4_decode(input: &[u8]) -> Result<Vec<u8>> {
    let mut pos = 0usize;
    let mut uncompressed_len: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if pos >= input.len() {
            return Err(Error::Corruption);
        }
        let b = input[pos];
        pos += 1;
        uncompressed_len |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            break;
        }
        shift += 7;
        if shift >= 35 {
            return Err(Error::Corruption);
        }
    }
    if uncompressed_len > LZ4_MAX_DECODE_SIZE {
        return Err(Error::Corruption);
    }
    let mut out = vec![0u8; uncompressed_len as usize];
    let mut written = 0usize;
    while pos < input.len() {
        let token = input[pos];
        pos += 1;
        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            loop {
                if pos >= input.len() {
                    return Err(Error::Corruption);
                }
                let b = input[pos];
                pos += 1;
                lit_len = lit_len
                    .checked_add(usize::from(b))
                    .ok_or(Error::Corruption)?;
                if lit_len > out.len() {
                    return Err(Error::Corruption);
                }
                if b != 0xFF {
                    break;
                }
            }
        }
        if lit_len > input.len() - pos || lit_len > out.len() - written {
            return Err(Error::Corruption);
        }
        out[written..written + lit_len].copy_from_slice(&input[pos..pos + lit_len]);
        pos += lit_len;
        written += lit_len;
        if pos >= input.len() {
            break;
        }
        if pos + 2 > input.len() {
            return Err(Error::Corruption);
        }
        let offset = usize::from(u16::from_le_bytes([input[pos], input[pos + 1]]));
        pos += 2;
        if offset == 0 || offset > written {
            return Err(Error::Corruption);
        }
        let mut match_len = usize::from(token & 0x0F) + LZ4_MIN_MATCH;
        if match_len == LZ4_MIN_MATCH + 15 {
            loop {
                if pos >= input.len() {
                    return Err(Error::Corruption);
                }
                let b = input[pos];
                pos += 1;
                match_len = match_len
                    .checked_add(usize::from(b))
                    .ok_or(Error::Corruption)?;
                if match_len > out.len() - written {
                    return Err(Error::Corruption);
                }
                if b != 0xFF {
                    break;
                }
            }
        }
        if match_len > out.len() - written {
            return Err(Error::Corruption);
        }
        for _ in 0..match_len {
            out[written] = out[written - offset];
            written += 1;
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
    fn lz4_hostile() {
        assert_eq!(
            lz4_decode(&[0x80, 0x80, 0x80, 0x80, 0x08]),
            Err(Error::Corruption)
        );
        assert_eq!(lz4_decode(&[0x05, 0xF0]), Err(Error::Corruption));
        assert_eq!(lz4_decode(&[]), Err(Error::Corruption));
    }

    #[test]
    fn zig_vector_lz4_text() {
        const TEXT: &str = "hello world, hello world hello world 1234567890 abcdef abcdef abcdef";
        let path = format!(
            "{}/../../testdata/zigvec/lz4_text.bin",
            env!("CARGO_MANIFEST_DIR")
        );
        let want = std::fs::read(&path).unwrap();
        assert_eq!(lz4_encode(TEXT.as_bytes()), want, "lz4 encode mismatch");
        let dec = lz4_decode(&want).unwrap();
        assert_eq!(dec, TEXT.as_bytes());
    }

    #[test]
    fn lz4_roundtrip_various_inputs() {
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
            let enc = lz4_encode(&input);
            let dec = lz4_decode(&enc).unwrap();
            assert_eq!(dec, input);
        }
    }
}
