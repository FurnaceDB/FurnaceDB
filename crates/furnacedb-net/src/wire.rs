//! Bounded frame transport shared by client and server.
//!
//! Frame layout (all integers little-endian):
//!
//! ```text
//! magic[4] = FDBQ (request) / FDBR (response)
//! version u8 (= 1)
//! code u8 (Op or Status)
//! flags u16 (= 0, reserved)
//! request_id u64
//! body_len u32
//! body[body_len]
//! ```
//!
//! The fixed 20-byte header keeps framing allocation-free; [`read_frame`]
//! validates magic/version/flags/length before allocating the body and fails
//! closed on truncation, bad flags or oversized bodies.

use std::io::{self, Read, Write};

use crate::error::{Error, Result};
use crate::limits::PROTOCOL_VERSION;

pub(crate) const REQUEST_MAGIC: [u8; 4] = *b"FDBQ";
pub(crate) const RESPONSE_MAGIC: [u8; 4] = *b"FDBR";
pub(crate) const HEADER_LEN: usize = 20;

/// Decoded frame shared by client and server.
#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) code: u8,
    pub(crate) request_id: u64,
    pub(crate) body: Vec<u8>,
}

struct Header {
    code: u8,
    request_id: u64,
    body_len: usize,
}

fn encode_header(magic: [u8; 4], code: u8, request_id: u64, body_len: u32) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&magic);
    header[4] = PROTOCOL_VERSION;
    header[5] = code;
    // Bytes 6..8 stay zero: flags are reserved and must be zero on the wire.
    header[8..16].copy_from_slice(&request_id.to_le_bytes());
    header[16..20].copy_from_slice(&body_len.to_le_bytes());
    header
}

fn parse_header(raw: [u8; HEADER_LEN], magic: [u8; 4], max_body: usize) -> Result<Header> {
    if raw[0..4] != magic {
        return Err(Error::Protocol("bad frame magic".into()));
    }
    if raw[4] != PROTOCOL_VERSION {
        return Err(Error::Protocol("unsupported protocol version".into()));
    }
    if raw[6] != 0 || raw[7] != 0 {
        return Err(Error::Protocol("unsupported frame flags".into()));
    }
    let mut id_bytes = [0u8; 8];
    id_bytes.copy_from_slice(&raw[8..16]);
    let mut len_bytes = [0u8; 4];
    len_bytes.copy_from_slice(&raw[16..20]);
    let body_len = u32::from_le_bytes(len_bytes) as usize;
    if body_len > max_body {
        return Err(Error::FrameTooLarge);
    }
    Ok(Header {
        code: raw[5],
        request_id: u64::from_le_bytes(id_bytes),
        body_len,
    })
}

/// Write one framed message; rejects bodies above `max_body` before writing.
pub(crate) fn write_frame<W: Write>(
    writer: &mut W,
    magic: [u8; 4],
    code: u8,
    request_id: u64,
    body: &[u8],
    max_body: usize,
) -> Result<()> {
    if body.len() > max_body {
        return Err(Error::FrameTooLarge);
    }
    let len = u32::try_from(body.len()).map_err(|_| Error::FrameTooLarge)?;
    let header = encode_header(magic, code, request_id, len);
    writer.write_all(&header).map_err(Error::Io)?;
    writer.write_all(body).map_err(Error::Io)?;
    writer.flush().map_err(Error::Io)
}

fn read_first_byte<R: Read>(reader: &mut R) -> Result<Option<u8>> {
    let mut byte = [0u8; 1];
    loop {
        match reader.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(byte[0])),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::Io(e)),
        }
    }
}

fn read_exact_protocol<R: Read>(
    reader: &mut R,
    buf: &mut [u8],
    truncated_message: &'static str,
) -> Result<()> {
    reader.read_exact(buf).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            Error::Protocol(truncated_message.into())
        } else {
            Error::Io(e)
        }
    })
}

/// Read one framed message.
///
/// Clean EOF before the first header byte returns `Ok(None)`; partial or
/// truncated frames, bad magic/version/flags and oversized bodies fail closed
/// with a protocol/frame error.
pub(crate) fn read_frame<R: Read>(
    reader: &mut R,
    magic: [u8; 4],
    max_body: usize,
) -> Result<Option<Frame>> {
    let Some(first) = read_first_byte(reader)? else {
        return Ok(None);
    };
    let mut raw = [0u8; HEADER_LEN];
    raw[0] = first;
    read_exact_protocol(reader, &mut raw[1..], "truncated frame header")?;
    let header = parse_header(raw, magic, max_body)?;
    let mut body = Vec::new();
    body.try_reserve_exact(header.body_len)
        .map_err(|_| Error::Protocol("frame body allocation failed".into()))?;
    body.resize(header.body_len, 0);
    if header.body_len > 0 {
        read_exact_protocol(reader, &mut body, "truncated frame body")?;
    }
    Ok(Some(Frame {
        code: header.code,
        request_id: header.request_id,
        body,
    }))
}

#[cfg(test)]
mod tests;
