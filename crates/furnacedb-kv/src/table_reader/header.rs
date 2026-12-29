//! SST header parsing: positional range reads, footer/filter/index decoding.

use std::fs::File;
#[cfg(not(any(unix, windows)))]
use std::io::{Read, Seek, SeekFrom};

use crate::errors::{Error, Result};
use crate::sstable::{
    decode_block, decode_block_handle, verify_block, IndexEntry, FOOTER_LEN, SST_MAGIC,
};
use crate::util::{get_u32_le, get_u64_le};

pub(super) fn range_in(total: usize, off: usize, size: usize, trailer: usize) -> bool {
    if off > total {
        return false;
    }
    let rem = total - off;
    if size > rem {
        return false;
    }
    trailer <= rem - size
}

#[cfg(unix)]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let pos = off.checked_add(done as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "file offset overflow")
        })?;
        match file.read_at(&mut buf[done..], pos) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "short positional read",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let pos = off.checked_add(done as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "file offset overflow")
        })?;
        match file.seek_read(&mut buf[done..], pos) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "short positional read",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(off))?;
    clone.read_exact(buf)
}

pub(super) fn read_range_copy(
    data: Option<&[u8]>,
    file: Option<&File>,
    total: usize,
    off: usize,
    length: usize,
) -> Result<Vec<u8>> {
    if !range_in(total, off, length, 0) {
        return Err(Error::Corruption);
    }
    if length == 0 {
        return Ok(Vec::new());
    }
    if let Some(data) = data {
        return Ok(data[off..off + length].to_vec());
    }
    let Some(file) = file else {
        return Err(Error::Corruption);
    };
    let mut buf = vec![0u8; length];
    read_file_range(file, off as u64, &mut buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corruption
        } else {
            Error::from_io(&e)
        }
    })?;
    Ok(buf)
}

pub(super) struct ParsedHeader {
    pub(super) filter_bits: Vec<u8>,
    pub(super) filter_probes: u8,
    pub(super) index: Vec<IndexEntry>,
}

pub(super) fn parse_header(
    data: Option<&[u8]>,
    file: Option<&File>,
    total: usize,
) -> Result<ParsedHeader> {
    if total < FOOTER_LEN {
        return Err(Error::Corruption);
    }
    let footer = read_range_copy(data, file, total, total - FOOTER_LEN, FOOTER_LEN)
        .map_err(|_| Error::Corruption)?;
    let ioff64 = get_u64_le(&footer, 0).ok_or(Error::Corruption)?;
    let ilen64 = get_u64_le(&footer, 8).ok_or(Error::Corruption)?;
    let foff64 = get_u64_le(&footer, 16).ok_or(Error::Corruption)?;
    let flen64 = get_u64_le(&footer, 24).ok_or(Error::Corruption)?;
    let mg = get_u64_le(&footer, 32).ok_or(Error::Corruption)?;
    if mg != SST_MAGIC {
        return Err(Error::Corruption);
    }
    let max_int = usize::MAX as u64;
    if ioff64 > max_int || ilen64 > max_int || foff64 > max_int || flen64 > max_int {
        return Err(Error::Corruption);
    }
    let (ioff, ilen) = (ioff64 as usize, ilen64 as usize);
    let (foff, flen) = (foff64 as usize, flen64 as usize);
    if !range_in(total, foff, flen, 5) {
        return Err(Error::Corruption);
    }
    let fraw = read_range_copy(data, file, total, foff, flen + 5).map_err(|_| Error::Corruption)?;
    let fdata = verify_block(&fraw)?;
    if fdata.len() < 5 {
        return Err(Error::Corruption);
    }
    let blen64 = u64::from(get_u32_le(&fdata, 0).ok_or(Error::Corruption)?);
    if blen64 > max_int {
        return Err(Error::Corruption);
    }
    let blen = blen64 as usize;
    if 4 + blen + 1 != fdata.len() {
        return Err(Error::Corruption);
    }
    let filter_bits = fdata[4..4 + blen].to_vec();
    let filter_probes = fdata[4 + blen];
    if filter_probes == 0 {
        return Err(Error::Corruption);
    }
    if !range_in(total, ioff, ilen, 5) {
        return Err(Error::Corruption);
    }
    let iraw = read_range_copy(data, file, total, ioff, ilen + 5).map_err(|_| Error::Corruption)?;
    let idata = verify_block(&iraw)?;
    let idx = decode_block(&idata).map_err(|_| Error::Corruption)?;
    if idx.keys.len() != idx.values.len() {
        return Err(Error::Corruption);
    }
    let mut index = Vec::new();
    for (i, key) in idx.keys.iter().enumerate() {
        let (dh, used) = decode_block_handle(&idx.values[i]).map_err(|_| Error::Corruption)?;
        if used != idx.values[i].len() {
            return Err(Error::Corruption);
        }
        let off = usize::try_from(dh.offset).map_err(|_| Error::Corruption)?;
        let size = usize::try_from(dh.size).map_err(|_| Error::Corruption)?;
        if !range_in(total, off, size, 5) {
            return Err(Error::Corruption);
        }
        index.push(IndexEntry {
            last_key: key.clone(),
            handle: dh,
        });
    }
    Ok(ParsedHeader {
        filter_bits,
        filter_probes,
        index,
    })
}
