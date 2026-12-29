//! Shared bounded binary primitives for protocol payloads.
//!
//! Every decoded length is checked against the remaining payload before
//! slicing, and every encoded field checks the current maximum frame size
//! before growing the output buffer.

use crate::error::{Error, Result};
use crate::limits::MAX_ERROR_MESSAGE_BYTES;

pub(super) fn push_uvarint(dst: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        dst.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    dst.push(value as u8);
}

pub(super) fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// Cursor over a frame body; all reads are bounds-checked and lengths come
/// from canonical uvarint encodings.
pub(super) struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(super) fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }

    pub(super) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(Error::Protocol("truncated payload".into()));
        }
        let start = self.pos;
        self.pos += n;
        Ok(&self.buf[start..self.pos])
    }

    pub(super) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(super) fn u32_le(&mut self) -> Result<u32> {
        let mut bytes = [0u8; 4];
        bytes.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(bytes))
    }

    pub(super) fn u64_le(&mut self) -> Result<u64> {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(bytes))
    }

    pub(super) fn varint(&mut self) -> Result<u64> {
        let mut out = 0u64;
        for shift in 0..10 {
            let byte = self.u8()?;
            if shift == 9 && byte > 1 {
                return Err(Error::Protocol("varint overflow".into()));
            }
            out |= u64::from(byte & 0x7f) << (7 * shift);
            if byte < 0x80 {
                // Multi-byte uvarints must not end in a zero group.
                if shift > 0 && byte == 0 {
                    return Err(Error::Protocol("non-canonical varint".into()));
                }
                return Ok(out);
            }
        }
        Err(Error::Protocol("varint too long".into()))
    }

    pub(super) fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.varint()?;
        let len = usize::try_from(len).map_err(|_| Error::Protocol("length overflow".into()))?;
        Ok(self.take(len)?.to_vec())
    }

    pub(super) fn rest(&mut self) -> Vec<u8> {
        let out = self.buf[self.pos..].to_vec();
        self.pos = self.buf.len();
        out
    }

    pub(super) fn finish(self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(Error::Protocol("trailing payload bytes".into()));
        }
        Ok(())
    }
}

pub(super) fn ensure_cap(out: &[u8], add: usize, max: usize) -> Result<()> {
    match out.len().checked_add(add) {
        Some(next) if next <= max => Ok(()),
        _ => Err(Error::FrameTooLarge),
    }
}

pub(super) fn push_bytes_capped(out: &mut Vec<u8>, bytes: &[u8], max: usize) -> Result<()> {
    let need = varint_len(bytes.len() as u64)
        .checked_add(bytes.len())
        .ok_or(Error::FrameTooLarge)?;
    ensure_cap(out, need, max)?;
    push_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn encode_u64_body(value: u64) -> Vec<u8> {
    value.to_le_bytes().to_vec()
}

pub(crate) fn decode_u64_body(body: &[u8]) -> Result<u64> {
    let mut reader = Reader::new(body);
    let value = reader.u64_le()?;
    reader.finish()?;
    Ok(value)
}

pub(crate) fn encode_error_body(message: &str) -> Vec<u8> {
    encode_error_body_limited(message, MAX_ERROR_MESSAGE_BYTES)
}

/// Clip an error message to `max` bytes (and never above the protocol error
/// limit) on a UTF-8 character boundary so even a tiny configured frame limit
/// still permits a best-effort error response.
pub(crate) fn encode_error_body_limited(message: &str, max: usize) -> Vec<u8> {
    let mut end = message.len().min(max).min(MAX_ERROR_MESSAGE_BYTES);
    while end > 0 && !message.is_char_boundary(end) {
        end -= 1;
    }
    message.as_bytes()[..end].to_vec()
}

pub(crate) fn decode_error_body(body: &[u8]) -> Result<String> {
    if body.len() > MAX_ERROR_MESSAGE_BYTES {
        return Err(Error::Protocol("error message exceeds limit".into()));
    }
    String::from_utf8(body.to_vec()).map_err(|_| Error::Protocol("non-UTF-8 error message".into()))
}

pub(crate) fn decode_utf8_body(body: &[u8]) -> Result<String> {
    if body.is_empty() {
        return Err(Error::Protocol("SQL payload is empty".into()));
    }
    std::str::from_utf8(body)
        .map(str::to_owned)
        .map_err(|_| Error::Protocol("SQL payload is not valid UTF-8".into()))
}
