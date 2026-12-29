//! SST block handles, CRC/compression trailer verification and block decoding.

use super::*;

/// Position of a block inside an SST file `(offset, size)` excluding the
/// 5-byte block trailer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u64,
}

impl BlockHandle {
    /// Append two uvarints (offset, size) to `dst`.
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        append_uvarint(dst, self.offset);
        append_uvarint(dst, self.size);
    }

    /// Encode into a new buffer.
    pub fn encode(&self) -> Vec<u8> {
        let mut dst = Vec::new();
        self.encode_into(&mut dst);
        dst
    }
}

/// Decode a handle from the start of `buf`, returning `(handle, consumed)`.
pub fn decode_block_handle(buf: &[u8]) -> Result<(BlockHandle, usize)> {
    let (a, an) = decode_uvarint(buf)?;
    let (b, bn) = decode_uvarint(&buf[an..])?;
    Ok((BlockHandle { offset: a, size: b }, an + bn))
}

pub(super) fn write_block_with_trailer_compressed(
    file: &mut Vec<u8>,
    block_data: &[u8],
    comp: Compression,
    zstd_level: i32,
) -> Result<BlockHandle> {
    let off = file.len() as u64;
    let payload = compress_level(comp, block_data, zstd_level)?;
    file.extend_from_slice(&payload);
    let ctype = comp.to_u8();
    file.push(ctype);
    let mut c = crc32c(&payload, 0);
    c = crc32c(&[ctype], c);
    file.extend_from_slice(&mask_crc(c).to_le_bytes());
    Ok(BlockHandle {
        offset: off,
        size: payload.len() as u64,
    })
}

/// Verify a block with its 5-byte trailer and decompress it.
pub fn verify_block(data: &[u8]) -> Result<Vec<u8>> {
    if data.len() < 5 {
        return Err(Error::Corruption);
    }
    let stored = &data[..data.len() - 5];
    let ctype = data[data.len() - 5];
    let want = get_u32_le(data, data.len() - 4).ok_or(Error::Corruption)?;
    let mut c = crc32c(stored, 0);
    c = crc32c(&[ctype], c);
    if mask_crc(c) != want {
        return Err(Error::Corruption);
    }
    if ctype != COMPRESSION_NONE_TAG
        && ctype != COMPRESSION_SNAPPY_TAG
        && ctype != COMPRESSION_ZSTD_TAG
        && ctype != COMPRESSION_LZ4_TAG
    {
        return Err(Error::UnsupportedCompression);
    }
    let comp = Compression::from_u8(ctype);
    decompress(comp, stored)
}

/// Decoded key/value arrays from one data/index block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DecodedBlock {
    pub keys: Vec<Vec<u8>>,
    pub values: Vec<Vec<u8>>,
}

/// Decode a restart-point prefix-compressed data/index block.
pub fn decode_block(block_data: &[u8]) -> Result<DecodedBlock> {
    if block_data.len() < 4 {
        return Err(Error::Corruption);
    }
    let num_restarts = get_u32_le(block_data, block_data.len() - 4).ok_or(Error::Corruption)?;
    let restarts_bytes = u64::from(num_restarts) * 4;
    if restarts_bytes + 4 > block_data.len() as u64 {
        return Err(Error::Corruption);
    }
    let restarts_off = block_data.len() - 4 - restarts_bytes as usize;
    let mut out = DecodedBlock::default();
    let mut pos = 0usize;
    let mut last_key: Vec<u8> = Vec::new();
    let mut entry_starts: Vec<usize> = Vec::new();
    while pos < restarts_off {
        entry_starts.push(pos);
        let (s, sn) = decode_uvarint(&block_data[pos..]).map_err(|_| Error::Corruption)?;
        pos += sn;
        if pos > restarts_off {
            return Err(Error::Corruption);
        }
        let (ns, nsn) = decode_uvarint(&block_data[pos..]).map_err(|_| Error::Corruption)?;
        pos += nsn;
        if pos > restarts_off {
            return Err(Error::Corruption);
        }
        let (vl, vln) = decode_uvarint(&block_data[pos..]).map_err(|_| Error::Corruption)?;
        pos += vln;
        if pos > restarts_off {
            return Err(Error::Corruption);
        }
        if s > usize::MAX as u64 || ns > usize::MAX as u64 || vl > usize::MAX as u64 {
            return Err(Error::Corruption);
        }
        let shared = s as usize;
        let non_shared = ns as usize;
        let vlen = vl as usize;
        if shared > last_key.len() {
            return Err(Error::Corruption);
        }
        let remaining = restarts_off - pos;
        if non_shared > remaining || vlen > remaining - non_shared {
            return Err(Error::Corruption);
        }
        let mut key = Vec::with_capacity(shared + non_shared);
        key.extend_from_slice(&last_key[..shared]);
        key.extend_from_slice(&block_data[pos..pos + non_shared]);
        pos += non_shared;
        let val = block_data[pos..pos + vlen].to_vec();
        pos += vlen;
        if !out.keys.is_empty()
            && compare_encoded_strict(last_key.as_slice(), key.as_slice())
                .map_err(|_| Error::Corruption)?
                .is_gt()
        {
            return Err(Error::Corruption);
        }
        out.keys.push(key.clone());
        out.values.push(val);
        last_key = key;
    }
    if pos != restarts_off {
        return Err(Error::Corruption);
    }
    let count = num_restarts as usize;
    let mut prev_restart: Option<usize> = None;
    for i in 0..count {
        let at = restarts_off + i * 4;
        let off = get_u32_le(block_data, at).ok_or(Error::Corruption)? as usize;
        if off >= restarts_off {
            return Err(Error::Corruption);
        }
        if out.keys.is_empty() || entry_starts.binary_search(&off).is_err() {
            return Err(Error::Corruption);
        }
        if let Some(prev) = prev_restart {
            if off <= prev {
                return Err(Error::Corruption);
            }
        } else if off != 0 {
            return Err(Error::Corruption);
        }
        prev_restart = Some(off);
    }
    if !out.keys.is_empty() && count == 0 {
        return Err(Error::Corruption);
    }
    Ok(out)
}
