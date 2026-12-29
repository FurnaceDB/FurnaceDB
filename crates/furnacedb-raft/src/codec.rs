//! Raft wire codec (v1 envelopes + chunked transfer frames).
//!
//! 对应 Zig: `src/raft/raft_codec.zig`；对应 Go: `raft/raft_codec.go`。
//!
//! Wire format v1 (all integers little-endian; lengths are uvarints):
//!
//! ```text
//! envelope := version:u8(=2) from:u64 to:u64 term:u64 message
//! message  := tag:u8 body
//! ```
//!
//! Tags 1..=12 mirror the [`crate::Message`] variants in declaration order; scalars
//! are fixed `u64`, blobs are uvarint length + bytes, enums are single bytes.
//! Unknown version/tag/kind fails closed with [`Error::Corruption`]; trailing
//! bytes after one envelope are also corruption because framing is the
//! transport's job.
//!
//! Oversize envelopes are split into chunk frames ([`chunk_encode`] /
//! [`Assembler`]) under a 17-byte header (`tag u8 ++ total u64 LE ++ offset
//! u64 LE`). [`CHUNK_TAG`] (`0xFF`) can never start a v1 envelope (those start
//! with [`WIRE_VERSION`] == 2), so the receiver peeks one byte to route without
//! a format bump.

use crate::message::Envelope;
use crate::types::{Error, Result};

mod wire;

pub use wire::{decode_conf_change_payload, encode_conf_change};
use wire::{decode_message_wire, encode_message_wire, wire_put_u64, WireReader};

/// Envelope version byte written and required by v1 frames.
pub const WIRE_VERSION: u8 = 2;
/// Transport frame cap (64 MiB). Larger envelopes travel as chunk frames.
pub const MAX_FRAME_BYTES: usize = 64 << 20;
/// Leading byte of a chunked-transfer frame.
pub const CHUNK_TAG: u8 = 0xFF;
/// Payload size of each chunk frame emitted by the sender (the final chunk
/// may be shorter).
pub const CHUNK_BYTES: usize = 1 << 20;
/// Fixed chunk header size: tag u8 + total u64 LE + offset u64 LE.
pub const CHUNK_HEADER_LEN: usize = 1 + 8 + 8;
/// Fail-closed cap on one reassembled transfer.
pub const MAX_REASSEMBLY_BYTES: u64 = 256 << 20;

/// Absurd append batch cap mirroring the Zig codec.
const MAX_APPEND_ENTRIES_PER_MESSAGE: u64 = 1 << 20;
/// Membership sanity bound for wire voter lists.
const MAX_WIRE_VOTERS: u64 = 4096;

/// Split an encoded envelope into chunk frames of at most `chunk_size`
/// payload bytes (clamped to >= 1).
///
/// Empty input is rejected with [`Error::Corruption`] (matching the Zig
/// assertion without panicking).
pub fn chunk_encode(data: &[u8], chunk_size: usize) -> Result<Vec<Vec<u8>>> {
    if data.is_empty() {
        return Err(Error::Corruption);
    }
    let step = chunk_size.max(1);
    let total = data.len() as u64;
    let mut out = Vec::with_capacity(data.len().div_ceil(step));
    let mut off = 0usize;
    while off < data.len() {
        let l = (data.len() - off).min(step);
        let mut f = Vec::with_capacity(CHUNK_HEADER_LEN + l);
        f.push(CHUNK_TAG);
        f.extend_from_slice(&total.to_le_bytes());
        f.extend_from_slice(&(off as u64).to_le_bytes());
        f.extend_from_slice(&data[off..off + l]);
        out.push(f);
        off += l;
    }
    Ok(out)
}

/// CamelCase alias for [`chunk_encode`] matching older API mentions.
pub fn chunk_encode_frames(data: &[u8], chunk_size: usize) -> Result<Vec<Vec<u8>>> {
    chunk_encode(data, chunk_size)
}

/// Incremental reassembly state for one chunked transfer.
///
/// A reader owns one `Assembler`; frames of one transfer arrive back-to-back.
#[derive(Debug, Default, Clone)]
pub struct Assembler {
    total: u64,
    buf: Vec<u8>,
    received: usize,
    active: bool,
}

impl Assembler {
    /// Creates an idle assembler.
    pub fn new() -> Self {
        Self::default()
    }

    /// Aborts any in-progress transfer (idempotent).
    pub fn reset(&mut self) {
        self.total = 0;
        self.buf.clear();
        self.buf.shrink_to_fit();
        self.received = 0;
        self.active = false;
    }

    fn abort(&mut self) {
        self.reset();
    }

    /// Consumes one chunk frame.
    ///
    /// Returns `Ok(None)` while the transfer is still in progress and
    /// `Ok(Some(envelope))` exactly once when the final chunk arrives. Any
    /// violation (bad tag, gap, overlap, size lie, over-cap) fails closed with
    /// [`Error::Corruption`]; in-progress violations abort the transfer so the
    /// sender retries the snapshot at Raft level.
    pub fn feed(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>> {
        self.feed_with_limit(frame, MAX_REASSEMBLY_BYTES)
    }

    /// Like [`Assembler::feed`] but with an explicit reassembly byte cap.
    pub fn feed_with_limit(&mut self, frame: &[u8], max_total: u64) -> Result<Option<Vec<u8>>> {
        if frame.len() < CHUNK_HEADER_LEN + 1 || frame[0] != CHUNK_TAG {
            self.abort();
            return Err(Error::Corruption);
        }
        let total = u64::from_le_bytes([
            frame[1], frame[2], frame[3], frame[4], frame[5], frame[6], frame[7], frame[8],
        ]);
        let offset = u64::from_le_bytes([
            frame[9], frame[10], frame[11], frame[12], frame[13], frame[14], frame[15], frame[16],
        ]);
        let payload = &frame[CHUNK_HEADER_LEN..];
        if total == 0 || total > max_total || total > MAX_REASSEMBLY_BYTES {
            self.abort();
            return Err(Error::Corruption);
        }
        if !self.active {
            if offset != 0 {
                self.abort();
                return Err(Error::Corruption);
            }
            // Grow lazily as chunks arrive so a hostile header claiming a
            // huge (but in-cap) total cannot force a giant allocation before
            // the payload actually shows up.
            self.buf = Vec::new();
            self.buf.reserve(total.min(64 * 1024) as usize);
            self.total = total;
            self.received = 0;
            self.active = true;
        }
        if total != self.total {
            self.abort();
            return Err(Error::Corruption);
        }
        if offset != self.received as u64 {
            self.abort();
            return Err(Error::Corruption);
        }
        if payload.len() as u64 > total - offset {
            self.abort();
            return Err(Error::Corruption);
        }
        self.buf.extend_from_slice(payload);
        self.received += payload.len();
        if self.received as u64 == self.total {
            let done = std::mem::take(&mut self.buf);
            self.total = 0;
            self.received = 0;
            self.active = false;
            return Ok(Some(done));
        }
        Ok(None)
    }
}

/// Bounds-checked cursor over one envelope buffer.
/// Encodes one envelope into owned wire bytes.
///
/// Returns [`Error::Corruption`] for invalid entries/conf changes/voters.
pub fn encode_envelope(env: &Envelope) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    out.push(WIRE_VERSION);
    wire_put_u64(&mut out, env.from);
    wire_put_u64(&mut out, env.to);
    wire_put_u64(&mut out, env.term);
    encode_message_wire(&mut out, &env.message)?;
    Ok(out)
}

/// Decodes exactly one envelope from `buf`.
///
/// Trailing bytes after one envelope are corruption, as is any unknown
/// version/tag/kind; truncated fixed fields fail with [`Error::Corruption`]
/// and truncated varints with [`Error::Truncated`]/[`Error::Overflow`].
pub fn decode_envelope(buf: &[u8]) -> Result<Envelope> {
    let mut r = WireReader::new(buf);
    let version = r.u8().map_err(|_| Error::Corruption)?;
    if version != WIRE_VERSION {
        return Err(Error::Corruption);
    }
    let from = r.u64()?;
    let to = r.u64()?;
    let term = r.u64()?;
    let message = decode_message_wire(&mut r)?;
    if r.pos != buf.len() {
        return Err(Error::Corruption);
    }
    Ok(Envelope {
        from,
        to,
        term,
        message,
    })
}

/// Convenience alias for [`encode_envelope`].
pub fn encode(env: &Envelope) -> Result<Vec<u8>> {
    encode_envelope(env)
}

/// Convenience alias for [`decode_envelope`].
pub fn decode(buf: &[u8]) -> Result<Envelope> {
    decode_envelope(buf)
}
#[cfg(test)]
mod tests;
