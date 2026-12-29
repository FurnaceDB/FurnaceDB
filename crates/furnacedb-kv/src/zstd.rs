//! Zstd wrapper matching the FurnaceDB frame convention.
//!
//! 对应 Zig: `src/kv/zstd.zig`；对应 Go: `kv/zstd.go`。
//!
//! Frame layout: `varint(uncompressed_len) ++ standard zstd frame`.
//! The Rust port uses the `zstd` crate (libzstd); compressed byte streams are
//! not guaranteed byte-identical to Go's pure-Go encoder, but standard frames
//! interoperate both ways. Level 0 clamps to level 1, and decoding is capped
//! at the declared length so hostile frames cannot expand arbitrarily.

use crate::errors::{Error, Result};
use crate::util::append_uvarint;

const ZSTD_MAX_DECODE_BYTES: u64 = 64 << 20;

/// Zstd codec availability (always true when built with the `zstd` crate).
pub fn zstd_available() -> bool {
    true
}

/// Compress `input` with the given level (clamped to `[1, 22]`, where 0 -> 1).
pub fn zstd_encode_level(input: &[u8], level: i32) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    append_uvarint(&mut out, input.len() as u64);
    if input.is_empty() {
        return Ok(out);
    }
    let level = level.clamp(1, 22);
    let frame = zstd::bulk::compress(input, level).map_err(|_| Error::CompressionFailed)?;
    out.extend_from_slice(&frame);
    Ok(out)
}

/// Compress `input` at the default level 3.
pub fn zstd_encode(input: &[u8]) -> Result<Vec<u8>> {
    zstd_encode_level(input, 3)
}

/// Decode a uvarint-prefixed standard zstd frame.
///
/// The output buffer capacity is limited to the declared length, so a tiny
/// hostile frame claiming to expand beyond it fails cleanly with
/// [`Error::Corruption`].
pub fn zstd_decode(input: &[u8]) -> Result<Vec<u8>> {
    let mut want: u64 = 0;
    let mut shift: u32 = 0;
    let mut pos = 0usize;
    loop {
        if pos >= input.len() {
            return Err(Error::Corruption);
        }
        if pos >= 10 {
            return Err(Error::Corruption);
        }
        let b = input[pos];
        pos += 1;
        if shift > 56 {
            return Err(Error::Corruption);
        }
        want |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            break;
        }
        shift += 7;
    }
    if want == 0 {
        return Ok(Vec::new());
    }
    if want > ZSTD_MAX_DECODE_BYTES {
        return Err(Error::Corruption);
    }
    if pos >= input.len() {
        return Err(Error::Corruption);
    }
    let want_usize = want as usize;
    let out = zstd::bulk::decompress(&input[pos..], want_usize).map_err(|_| Error::Corruption)?;
    if out.len() != want_usize {
        return Err(Error::Corruption);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::Error;
    use crate::util::decode_uvarint;

    #[test]
    fn zstd_roundtrip_and_empty() {
        let payloads: Vec<Vec<u8>> = vec![
            vec![],
            b"a".to_vec(),
            b"hello world, hello world".to_vec(),
            b"compressible".repeat(100),
            (0..3000usize).map(|i| (i * 31 + 7) as u8).collect(),
        ];
        for p in payloads {
            let enc = zstd_encode(&p).unwrap();
            let dec = zstd_decode(&enc).unwrap();
            assert_eq!(dec, p);
        }
        // Empty input encodes to just varint(0); decode ignores trailing data.
        assert_eq!(zstd_encode(&[]).unwrap(), vec![0]);
        assert_eq!(zstd_decode(&[0]).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn zstd_level_zero_clamps_to_one() {
        let data = b"compressible".repeat(100);
        let a = zstd_encode_level(&data, 0).unwrap();
        let b = zstd_encode_level(&data, 1).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn zstd_decode_rejects_output_beyond_declared_length() {
        let payload = vec![b'a'; 2 << 20];
        let comp = zstd_encode(&payload).unwrap();
        let (n, vlen) = decode_uvarint(&comp).unwrap();
        assert_eq!(n as usize, payload.len());
        let mut evil = Vec::with_capacity(1 + comp.len() - vlen);
        evil.push(1);
        evil.extend_from_slice(&comp[vlen..]);
        assert_eq!(zstd_decode(&evil), Err(Error::Corruption));
    }

    #[test]
    fn zstd_rejects_truncated_and_overflow_prefixes() {
        assert_eq!(zstd_decode(&[]), Err(Error::Corruption));
        assert_eq!(zstd_decode(&[0x80]), Err(Error::Corruption));
        assert_eq!(
            zstd_decode(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 1]),
            Err(Error::Corruption)
        );
        assert_eq!(zstd_decode(&[1]), Err(Error::Corruption));
        assert_eq!(
            zstd_decode(&[0xFF, 0xFF, 0xFF, 0xFF, 0x04]),
            Err(Error::Corruption)
        );
    }
}
