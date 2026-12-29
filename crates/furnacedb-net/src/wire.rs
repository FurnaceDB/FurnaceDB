//! Bounded length-prefixed frame transport shared by client and server.
//!
//! Frame layout (all integers little-endian):
//! `magic[4] = FDBQ/FDBR | version u8 | code u8 | flags u16 (=0) |
//!  request_id u64 | body_len u32 | body[body_len]`.

use std::io::{self, Read, Write};

use crate::error::{Error, Result};

pub(crate) const PROTOCOL_VERSION: u8 = 1;
pub(crate) const REQUEST_MAGIC: [u8; 4] = *b"FDBQ";
pub(crate) const RESPONSE_MAGIC: [u8; 4] = *b"FDBR";
const HEADER_LEN: usize = 20;

#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) code: u8,
    pub(crate) request_id: u64,
    pub(crate) body: Vec<u8>,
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
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&magic);
    header[4] = PROTOCOL_VERSION;
    header[5] = code;
    // flags = 0 (bytes 6..8 already zero)
    header[8..16].copy_from_slice(&request_id.to_le_bytes());
    header[16..20].copy_from_slice(&len.to_le_bytes());
    writer.write_all(&header).map_err(Error::Io)?;
    writer.write_all(body).map_err(Error::Io)?;
    writer.flush().map_err(Error::Io)
}

fn read_first_byte<R: Read>(reader: &mut R) -> Result<Option<u8>> {
    let mut b = [0u8; 1];
    loop {
        match reader.read(&mut b) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(b[0])),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::Io(e)),
        }
    }
}

/// Read one framed message. Clean EOF before the first header byte returns
/// `Ok(None)`; partial/truncated frames, bad magic/version/flags and oversized
/// bodies fail closed with a protocol/frame error.
pub(crate) fn read_frame<R: Read>(
    reader: &mut R,
    magic: [u8; 4],
    max_body: usize,
) -> Result<Option<Frame>> {
    let Some(first) = read_first_byte(reader)? else {
        return Ok(None);
    };
    let mut header = [0u8; HEADER_LEN];
    header[0] = first;
    reader.read_exact(&mut header[1..]).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            Error::Protocol("truncated frame header".into())
        } else {
            Error::Io(e)
        }
    })?;
    if header[0..4] != magic {
        return Err(Error::Protocol("bad frame magic".into()));
    }
    if header[4] != PROTOCOL_VERSION {
        return Err(Error::Protocol("unsupported protocol version".into()));
    }
    if u16::from_le_bytes([header[6], header[7]]) != 0 {
        return Err(Error::Protocol("unsupported frame flags".into()));
    }
    let code = header[5];
    let mut id_bytes = [0u8; 8];
    id_bytes.copy_from_slice(&header[8..16]);
    let request_id = u64::from_le_bytes(id_bytes);
    let len = u32::from_le_bytes(header[16..20].try_into().unwrap_or([0; 4])) as usize;
    if len > max_body {
        return Err(Error::FrameTooLarge);
    }
    let mut body = Vec::new();
    body.try_reserve_exact(len)
        .map_err(|_| Error::Protocol("frame body allocation failed".into()))?;
    body.resize(len, 0);
    if len > 0 {
        reader.read_exact(&mut body).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                Error::Protocol("truncated frame body".into())
            } else {
                Error::Io(e)
            }
        })?;
    }
    Ok(Some(Frame {
        code,
        request_id,
        body,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip_and_hostile_headers() {
        let mut buf = Vec::new();
        write_frame(&mut buf, REQUEST_MAGIC, 7, 42, b"hello", 16).unwrap();
        let f = read_frame(&mut std::io::Cursor::new(&buf), REQUEST_MAGIC, 16)
            .unwrap()
            .unwrap();
        assert_eq!(f.code, 7);
        assert_eq!(f.request_id, 42);
        assert_eq!(f.body, b"hello");

        // Clean EOF is not an error.
        assert!(read_frame(
            &mut std::io::Cursor::new(Vec::<u8>::new()),
            REQUEST_MAGIC,
            16
        )
        .unwrap()
        .is_none());
        // Truncated header/body.
        for cut in 1..buf.len() {
            assert!(matches!(
                read_frame(&mut std::io::Cursor::new(&buf[..cut]), REQUEST_MAGIC, 16),
                Err(Error::Protocol(_))
            ));
        }
        // Wrong magic/version/flags and oversize length fail closed.
        let mut bad = buf.clone();
        bad[0] = b'X';
        assert!(matches!(
            read_frame(&mut std::io::Cursor::new(&bad), REQUEST_MAGIC, 16),
            Err(Error::Protocol(_))
        ));
        let mut bad = buf.clone();
        bad[4] = 2;
        assert!(matches!(
            read_frame(&mut std::io::Cursor::new(&bad), REQUEST_MAGIC, 16),
            Err(Error::Protocol(_))
        ));
        let mut bad = buf.clone();
        bad[6] = 1;
        assert!(matches!(
            read_frame(&mut std::io::Cursor::new(&bad), REQUEST_MAGIC, 16),
            Err(Error::Protocol(_))
        ));
        let mut bad = buf.clone();
        bad[16..20].copy_from_slice(&17u32.to_le_bytes());
        assert!(matches!(
            read_frame(&mut std::io::Cursor::new(&bad), REQUEST_MAGIC, 16),
            Err(Error::FrameTooLarge)
        ));
        // Body limit on write.
        let mut sink = Vec::new();
        assert!(matches!(
            write_frame(&mut sink, REQUEST_MAGIC, 1, 1, &[0u8; 17], 16),
            Err(Error::FrameTooLarge)
        ));
    }
}
