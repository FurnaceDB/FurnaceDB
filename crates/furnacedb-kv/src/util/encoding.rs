//! Little-endian scalar reads, varints, checked slices and CRC32C.

use crate::errors::{Error, Result};

/// Read a little-endian `u16` at `off`, returning `None` when out of bounds.
pub fn get_u16_le(data: &[u8], off: usize) -> Option<u16> {
    let end = off.checked_add(2)?;
    let bytes: [u8; 2] = data.get(off..end)?.try_into().ok()?;
    Some(u16::from_le_bytes(bytes))
}

/// Read a little-endian `u32` at `off`, returning `None` when out of bounds.
pub fn get_u32_le(data: &[u8], off: usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let bytes: [u8; 4] = data.get(off..end)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

/// Read a little-endian `u64` at `off`, returning `None` when out of bounds.
pub fn get_u64_le(data: &[u8], off: usize) -> Option<u64> {
    let end = off.checked_add(8)?;
    let bytes: [u8; 8] = data.get(off..end)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

/// Append an unsigned LEB128 varint to `dst`.
pub fn append_uvarint(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

/// Number of bytes needed to encode `v` as an unsigned LEB128 varint.
pub fn varint_len(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

/// Decode an unsigned LEB128 varint from the start of `buf`.
///
/// Fail-closed against hostile input: at most 10 bytes, and the 10th byte may
/// only carry bit 0. Returns `(value, consumed)`.
pub fn decode_uvarint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut x: u64 = 0;
    let mut s: u32 = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i >= 10 {
            return Err(Error::Overflow);
        }
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(Error::Overflow);
            }
            x |= u64::from(b) << s;
            return Ok((x, i + 1));
        }
        if i == 9 {
            return Err(Error::Overflow);
        }
        x |= u64::from(b & 0x7f) << s;
        s += 7;
    }
    Err(Error::Truncated)
}

/// Bounds/overflow-checked slice returning `data[pos..pos+length]`.
///
/// `pos` is a byte offset. Returns [`Error::Corruption`] when out of range or
/// when `length` does not fit the remaining bytes.
pub fn checked_slice(data: &[u8], pos: usize, length: u64) -> Result<&[u8]> {
    if pos > data.len() {
        return Err(Error::Corruption);
    }
    let rem = (data.len() - pos) as u64;
    if length > rem {
        return Err(Error::Corruption);
    }
    let end = pos + length as usize;
    Ok(&data[pos..end])
}

const CRC32C_POLY: u32 = 0x82F6_3B78;

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut j = 0;
        while j < 8 {
            if c & 1 != 0 {
                c = CRC32C_POLY ^ (c >> 1);
            } else {
                c >>= 1;
            }
            j += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// CRC32C (Castagnoli), chained from `prev`.
pub fn crc32c(data: &[u8], prev: u32) -> u32 {
    let mut c = !prev;
    for &b in data {
        c = CRC32C_TABLE[((c as u8) ^ b) as usize] ^ (c >> 8);
    }
    !c
}

/// LevelDB-style CRC mask.
pub fn mask_crc(c: u32) -> u32 {
    c.rotate_right(15).wrapping_add(0xa282_ead8)
}

/// Inverse of [`mask_crc`].
pub fn unmask_crc(m: u32) -> u32 {
    let rot = m.wrapping_sub(0xa282_ead8);
    rot.rotate_left(15)
}
