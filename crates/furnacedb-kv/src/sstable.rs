//! SSTable block codec and table builder.
//!
//! 对应 Zig: `src/kv/sstable.zig`；对应 Go: `kv/sstable.go`。
//!
//! Output is byte-compatible with the Zig reference builder (verified against
//! `testdata/zigvec/sst_{none,snappy,lz4}.bin`).

use crate::compression::{compress_level, decompress, Compression};
use crate::errors::{Error, Result};
use crate::keys::{compare_encoded_strict, decode_internal_parts};
use crate::util::{append_uvarint, crc32c, decode_uvarint, get_u32_le, mask_crc, wyhash_with_seed};

/// Default target block size.
pub const DEFAULT_BLOCK_SIZE: usize = 4096;
/// Restart point interval inside data/index blocks.
pub const RESTART_INTERVAL: usize = 16;
/// Fixed footer length: index handle + filter handle + magic.
pub const FOOTER_LEN: usize = 8 + 8 + 8 + 8 + 8;
/// SSTable magic number.
pub const SST_MAGIC: u64 = 0x5a47_454c_4242_4550;
pub const COMPRESSION_NONE_TAG: u8 = 0;
pub const COMPRESSION_SNAPPY_TAG: u8 = 1;
pub const COMPRESSION_ZSTD_TAG: u8 = 2;
pub const COMPRESSION_LZ4_TAG: u8 = 3;
/// Serialized Bloom filter byte length.
pub const FILTER_BYTES: usize = 1024;
/// Serialized Bloom filter probe count.
pub const FILTER_PROBES: u8 = 7;

fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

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

fn write_block_with_trailer_compressed(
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

/// One decoded table entry (owned key/value).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableEntry {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Decoded block index entry: last internal key in block + handle.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexEntry {
    pub last_key: Vec<u8>,
    pub handle: BlockHandle,
}

/// Table builder producing a complete SST file image from ordered internal
/// keys.
pub struct TableBuilder {
    pub block_size: usize,
    pub compression: Compression,
    pub zstd_level: i32,
    file: Vec<u8>,
    block_buf: Vec<u8>,
    restarts: Vec<u32>,
    block_entries: usize,
    last_key: Vec<u8>,
    block_last: Option<Vec<u8>>,
    index_keys: Vec<Vec<u8>>,
    index_vals: Vec<Vec<u8>>,
    filter_bits: Vec<u8>,
    pub num_entries: usize,
    smallest: Option<Vec<u8>>,
    largest: Option<Vec<u8>>,
    last_added: Option<Vec<u8>>,
    finished: bool,
}

impl TableBuilder {
    /// Create an uncompressed builder.
    pub fn new(block_size: usize) -> Self {
        Self::with_compression(block_size, Compression::None)
    }

    /// Create a compressed builder with zstd level 3.
    pub fn with_compression(block_size: usize, comp: Compression) -> Self {
        Self::with_level(block_size, comp, 3)
    }

    /// Create a builder with explicit zstd level.
    pub fn with_level(block_size: usize, comp: Compression, zstd_level: i32) -> Self {
        let block_size = if block_size == 0 {
            DEFAULT_BLOCK_SIZE
        } else {
            block_size
        };
        TableBuilder {
            block_size,
            compression: comp,
            zstd_level,
            file: Vec::new(),
            block_buf: Vec::new(),
            restarts: Vec::new(),
            block_entries: 0,
            last_key: Vec::new(),
            block_last: None,
            index_keys: Vec::new(),
            index_vals: Vec::new(),
            filter_bits: vec![0u8; FILTER_BYTES],
            num_entries: 0,
            smallest: None,
            largest: None,
            last_added: None,
            finished: false,
        }
    }

    fn filter_add(&mut self, user_key: &[u8]) {
        let nbits = (FILTER_BYTES * 8) as u32;
        let h64 = wyhash_with_seed(0, user_key);
        let mut h = (h64 as u32) ^ ((h64 >> 32) as u32);
        let delta = h.rotate_left(15);
        for _ in 0..FILTER_PROBES {
            let bitpos = h % nbits;
            self.filter_bits[(bitpos >> 3) as usize] |= 1 << (bitpos & 7);
            h = h.wrapping_add(delta);
        }
    }

    fn encode_entry(&mut self, enc_key: &[u8], value: &[u8]) {
        let shared = if self.block_entries % RESTART_INTERVAL == 0 {
            self.restarts.push(self.block_buf.len() as u32);
            0
        } else {
            shared_prefix(&self.last_key, enc_key)
        };
        let non_shared = enc_key.len() - shared;
        append_uvarint(&mut self.block_buf, shared as u64);
        append_uvarint(&mut self.block_buf, non_shared as u64);
        append_uvarint(&mut self.block_buf, value.len() as u64);
        self.block_buf.extend_from_slice(&enc_key[shared..]);
        self.block_buf.extend_from_slice(value);
        self.last_key.clear();
        self.last_key.extend_from_slice(enc_key);
        self.block_entries += 1;
    }

    /// Append one entry; keys must arrive in internal-key order.
    ///
    /// All validation happens before builder state is mutated, so a rejected
    /// entry leaves the builder usable for valid subsequent entries.
    pub fn add(&mut self, enc_key: &[u8], value: &[u8]) -> Result<()> {
        if self.finished {
            return Err(Error::Corruption);
        }
        let (user_key, _, _) = decode_internal_parts(enc_key)?;
        if let Some(last) = &self.last_added {
            if compare_encoded_strict(last, enc_key)?.is_gt() {
                return Err(Error::InvalidOrder);
            }
        }
        if self.smallest.is_none() {
            self.smallest = Some(enc_key.to_vec());
        }
        self.largest = Some(enc_key.to_vec());
        self.last_added = Some(enc_key.to_vec());
        self.block_last = Some(enc_key.to_vec());
        self.encode_entry(enc_key, value);
        self.filter_add(user_key);
        self.num_entries += 1;
        if self.block_buf.len() >= self.block_size {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block_entries == 0 {
            return Ok(());
        }
        for r in &self.restarts {
            self.block_buf.extend_from_slice(&r.to_le_bytes());
        }
        self.block_buf
            .extend_from_slice(&(self.restarts.len() as u32).to_le_bytes());
        let h = write_block_with_trailer_compressed(
            &mut self.file,
            &self.block_buf,
            self.compression,
            self.zstd_level,
        )?;
        let last = self.block_last.clone().unwrap_or_default();
        self.index_keys.push(last);
        self.index_vals.push(h.encode());
        self.block_buf.clear();
        self.restarts.clear();
        self.block_entries = 0;
        self.last_key.clear();
        self.block_last = None;
        Ok(())
    }

    /// Finish the table and return the complete file image.
    pub fn finish(&mut self) -> Result<Vec<u8>> {
        if self.finished {
            return Err(Error::Corruption);
        }
        self.flush_block()?;
        // Filter block: bits_len u32 + bits + probes u8.
        let mut fbuf = Vec::with_capacity(4 + FILTER_BYTES + 1);
        fbuf.extend_from_slice(&(FILTER_BYTES as u32).to_le_bytes());
        fbuf.extend_from_slice(&self.filter_bits);
        fbuf.push(FILTER_PROBES);
        let fhandle = write_block_with_trailer_compressed(
            &mut self.file,
            &fbuf,
            self.compression,
            self.zstd_level,
        )?;

        // Index block (prefix compressed with restart points).
        let mut ibuf: Vec<u8> = Vec::new();
        let mut irestarts: Vec<u32> = Vec::new();
        let mut last: Vec<u8> = Vec::new();
        for (i, ik) in self.index_keys.iter().enumerate() {
            let iv = &self.index_vals[i];
            let shared = if i % RESTART_INTERVAL == 0 {
                irestarts.push(ibuf.len() as u32);
                0
            } else {
                shared_prefix(&last, ik)
            };
            append_uvarint(&mut ibuf, shared as u64);
            append_uvarint(&mut ibuf, (ik.len() - shared) as u64);
            append_uvarint(&mut ibuf, iv.len() as u64);
            ibuf.extend_from_slice(&ik[shared..]);
            ibuf.extend_from_slice(iv);
            last.clear();
            last.extend_from_slice(ik);
        }
        for r in &irestarts {
            ibuf.extend_from_slice(&r.to_le_bytes());
        }
        ibuf.extend_from_slice(&(irestarts.len() as u32).to_le_bytes());
        let ihandle = write_block_with_trailer_compressed(
            &mut self.file,
            &ibuf,
            self.compression,
            self.zstd_level,
        )?;

        let mut footer = [0u8; FOOTER_LEN];
        footer[0..8].copy_from_slice(&ihandle.offset.to_le_bytes());
        footer[8..16].copy_from_slice(&ihandle.size.to_le_bytes());
        footer[16..24].copy_from_slice(&fhandle.offset.to_le_bytes());
        footer[24..32].copy_from_slice(&fhandle.size.to_le_bytes());
        footer[32..40].copy_from_slice(&SST_MAGIC.to_le_bytes());
        self.file.extend_from_slice(&footer);
        self.finished = true;
        Ok(std::mem::take(&mut self.file))
    }

    /// First encoded key added (if any).
    pub fn smallest(&self) -> Option<&[u8]> {
        self.smallest.as_deref()
    }

    /// Last encoded key added (if any).
    pub fn largest(&self) -> Option<&[u8]> {
        self.largest.as_deref()
    }
}

/// Create an uncompressed table builder.
pub fn new_table_builder(block_size: usize) -> TableBuilder {
    TableBuilder::new(block_size)
}

/// Create a compressed table builder (zstd level 3).
pub fn new_table_builder_with_compression(block_size: usize, comp: Compression) -> TableBuilder {
    TableBuilder::with_compression(block_size, comp)
}

/// Create a table builder with an explicit zstd level.
pub fn new_table_builder_with_level(
    block_size: usize,
    comp: Compression,
    zstd_level: i32,
) -> TableBuilder {
    TableBuilder::with_level(block_size, comp, zstd_level)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind, SequenceNum};

    fn build_zig_vector_table(comp: Compression) -> Vec<u8> {
        let mut tb = TableBuilder::with_compression(64, comp);
        let defs: [(&str, SequenceNum, Kind, &str); 7] = [
            ("a", 5, Kind::SET, "a5"),
            ("a", 3, Kind::SET, "a3"),
            ("b", 3, Kind::MERGE, "m3"),
            ("b", 2, Kind::SET, "b2"),
            ("c", 4, Kind::DEL, ""),
            ("c", 1, Kind::SET, "c1"),
            (
                "d",
                9,
                Kind::SET,
                "d9-long-value-for-compression-compressible-compressible",
            ),
        ];
        for (k, seq, kind, v) in defs {
            tb.add(&encode_key(k.as_bytes(), seq, kind), v.as_bytes())
                .unwrap();
        }
        tb.finish().unwrap()
    }

    #[test]
    fn sst_matches_zig_vectors() {
        for (name, comp) in [
            ("sst_none.bin", Compression::None),
            ("sst_snappy.bin", Compression::Snappy),
            ("sst_lz4.bin", Compression::Lz4),
        ] {
            let got = build_zig_vector_table(comp);
            let fixture = format!(
                "{}/../../testdata/zigvec/{}",
                env!("CARGO_MANIFEST_DIR"),
                name
            );
            let want = std::fs::read(&fixture).unwrap();
            assert_eq!(got, want, "{name} mismatch");
        }
    }

    #[test]
    fn hostile_restart_count_and_order() {
        let mut bad = [0u8; 16];
        bad[12..16].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        assert_eq!(decode_block(&bad), Err(Error::Corruption));
        let mut b = TableBuilder::new(64);
        b.add(&encode_key(b"b", 1, Kind::SET), b"1").unwrap();
        assert_eq!(
            b.add(&encode_key(b"a", 1, Kind::SET), b"1"),
            Err(Error::InvalidOrder)
        );
        let _ = b.finish().unwrap();
        assert_eq!(b.finish(), Err(Error::Corruption));
        assert_eq!(
            b.add(&encode_key(b"c", 1, Kind::SET), b"1"),
            Err(Error::Corruption)
        );
        // Short/unknown compression blocks fail cleanly.
        assert_eq!(verify_block(&[]), Err(Error::Corruption));
        let mut raw = vec![0u8; 5];
        raw[0] = 9;
        raw[4] = 9;
        // Fix CRC for ctype 9 so we reach codec validation.
        let mut c = crc32c(&raw[..0], 0);
        c = crc32c(&[9u8], c);
        raw[1..5].copy_from_slice(&mask_crc(c).to_le_bytes());
        assert_eq!(verify_block(&raw), Err(Error::UnsupportedCompression));
    }

    #[test]
    fn failed_add_does_not_poison_builder() {
        let mut b = TableBuilder::new(128);
        b.add(&encode_key(b"b", 1, Kind::SET), b"vb").unwrap();
        assert_eq!(b.add(b"bad", b"v"), Err(Error::Corruption));
        b.add(&encode_key(b"c", 1, Kind::SET), b"vc").unwrap();
        let img = b.finish().unwrap();
        let r = crate::table_reader::open_table_reader(&img).unwrap();
        assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"vb");
        assert_eq!(r.get(b"c", u64::MAX).unwrap(), b"vc");
        assert_eq!(r.get(b"bad", u64::MAX), Err(Error::NotFound));
    }

    #[test]
    fn block_handle_roundtrip() {
        let h = BlockHandle {
            offset: 300,
            size: 4096,
        };
        let enc = h.encode();
        let (got, n) = decode_block_handle(&enc).unwrap();
        assert_eq!(got, h);
        assert_eq!(n, enc.len());
        assert!(decode_block_handle(&[]).is_err());
    }
}
