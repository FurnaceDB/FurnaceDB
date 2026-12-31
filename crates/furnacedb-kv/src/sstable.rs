//! SSTable block codec and table builder.
//!
//! 对应 Zig: `src/kv/sstable.zig`；对应 Go: `kv/sstable.go`。
//!
//! Output is byte-compatible with the Zig reference builder (verified against
//! `testdata/zigvec/sst_{none,snappy,lz4}.bin`).

use std::sync::Arc;

use crate::blockprop::{BlockPropertyCollectorInstance, BlockPropertyFactory};
use crate::compression::{compress_level, decompress, Compression};
use crate::errors::{Error, Result};
use crate::keys::{compare_encoded_strict, decode_internal_parts};
use crate::sst_stats::{SstBlockProperty, SstTableSummary};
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

mod block;
use block::write_block_with_trailer_compressed;
pub use block::{decode_block, decode_block_handle, verify_block, BlockHandle, DecodedBlock};

fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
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
    data_bytes: u64,
    block_bytes: u64,
    block_entries_meta: Vec<u32>,
    block_data_bytes_meta: Vec<u64>,
    property_names: Vec<String>,
    property_collectors: Vec<Box<dyn BlockPropertyCollectorInstance>>,
    block_properties_meta: Vec<Vec<SstBlockProperty>>,
    finished: bool,
}

/// Complete built table image plus its cheap sidecar summary.
pub struct BuiltTable {
    pub bytes: Vec<u8>,
    pub summary: SstTableSummary,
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
            data_bytes: 0,
            block_bytes: 0,
            block_entries_meta: Vec::new(),
            block_data_bytes_meta: Vec::new(),
            property_names: Vec::new(),
            property_collectors: Vec::new(),
            block_properties_meta: Vec::new(),
            finished: false,
        }
    }

    /// Create a builder with registered persistent block-property collectors.
    pub fn with_level_properties(
        block_size: usize,
        comp: Compression,
        zstd_level: i32,
        factories: Arc<[Arc<dyn BlockPropertyFactory>]>,
    ) -> Result<TableBuilder> {
        let mut b = Self::with_level(block_size, comp, zstd_level);
        if factories.len() > 32 {
            return Err(Error::TooLarge);
        }
        for f in factories.iter() {
            let name = f.name();
            if name.is_empty() || name.len() > 128 || b.property_names.iter().any(|n| n == name) {
                return Err(Error::InvalidOptions);
            }
            b.property_names.push(name.to_string());
            b.property_collectors.push(f.new_collector());
        }
        Ok(b)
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
        let (user_key, _, kind) = decode_internal_parts(enc_key)?;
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
        for c in &mut self.property_collectors {
            c.observe(user_key, kind, value);
        }
        let entry_bytes = (enc_key.len() + value.len()) as u64;
        self.encode_entry(enc_key, value);
        self.filter_add(user_key);
        self.num_entries += 1;
        self.data_bytes = self.data_bytes.saturating_add(entry_bytes);
        self.block_bytes = self.block_bytes.saturating_add(entry_bytes);
        if self.block_buf.len() >= self.block_size {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block_entries == 0 {
            return Ok(());
        }
        self.block_entries_meta.push(self.block_entries as u32);
        self.block_data_bytes_meta.push(self.block_bytes);
        self.block_bytes = 0;
        let mut props = Vec::new();
        for (name, collector) in self
            .property_names
            .iter()
            .zip(self.property_collectors.iter_mut())
        {
            let data = collector.finish_block();
            collector.reset();
            if !data.is_empty() && data.len() <= 64 * 1024 {
                props.push(SstBlockProperty {
                    name: name.clone(),
                    data,
                });
            }
        }
        self.block_properties_meta.push(props);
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

    /// Finish the table and return image plus cheap metadata summary.
    pub fn finish_with_meta(&mut self) -> Result<BuiltTable> {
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

        let smallest_user = match &self.smallest {
            Some(k) => Some(decode_internal_parts(k)?.0.to_vec()),
            None => None,
        };
        let largest_user = match &self.largest {
            Some(k) => Some(decode_internal_parts(k)?.0.to_vec()),
            None => None,
        };
        // Keep block metadata aligned with the SST index.
        if self.block_entries_meta.len() != self.index_keys.len()
            || self.block_properties_meta.len() != self.index_keys.len()
        {
            return Err(Error::Corruption);
        }
        let summary = SstTableSummary {
            num_entries: self.num_entries as u64,
            data_bytes: self.data_bytes,
            num_blocks: self.index_keys.len() as u32,
            smallest_user,
            largest_user,
            block_entries: std::mem::take(&mut self.block_entries_meta),
            block_data_bytes: std::mem::take(&mut self.block_data_bytes_meta),
            block_properties: std::mem::take(&mut self.block_properties_meta),
        };
        Ok(BuiltTable {
            bytes: std::mem::take(&mut self.file),
            summary,
        })
    }

    /// Finish the table and return the complete file image.
    pub fn finish(&mut self) -> Result<Vec<u8>> {
        Ok(self.finish_with_meta()?.bytes)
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
mod tests;
