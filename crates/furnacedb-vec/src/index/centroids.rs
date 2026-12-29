//! Centroids image encode/decode with structural validation.

use crate::codec::{check_dims, sq8_decode_view, sq8_encode, Quant, MAX_DIMS};
use crate::error::{Error, Result};

use super::keys::append_uvarint;

/// Encodes centroids (each a `dims`-long f32 row) to the image layout:
/// `nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload`.
///
/// The quantization tag is self-describing; [`decode_centroids`] cross-checks
/// it against the catalog definition.
///
/// # Errors
/// Returns [`Error::DimensionMismatch`] for a row whose length differs from
/// `dims`, [`Error::BadVector`] for invalid dims, and [`Error::NonFinite`]
/// for NaN/Inf rows or SQ8 span overflow.
///
/// 对应 Zig: `vec_index.zig::encodeCentroids`;
/// 对应 Go: `vec_index.go EncodeCentroids`
pub fn encode_centroids(dims: u16, centroids: &[Vec<f32>], quant: Quant) -> Result<Vec<u8>> {
    for c in centroids {
        if c.len() != dims as usize {
            return Err(Error::DimensionMismatch);
        }
    }
    let dims_checked = check_dims(dims as usize)?;
    let capacity = 16usize
        .saturating_add(centroids.len().saturating_mul(dims as usize))
        .saturating_mul(4);
    let mut out = Vec::with_capacity(capacity);
    append_uvarint(centroids.len() as u64, &mut out);
    out.extend_from_slice(&dims_checked.to_le_bytes());
    out.push(quant.to_u8());
    match quant {
        Quant::None => {
            for c in centroids {
                for &x in c {
                    if !x.is_finite() {
                        return Err(Error::NonFinite);
                    }
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
        }
        Quant::SQ8 => {
            for c in centroids {
                let row = sq8_encode(c)?;
                out.extend_from_slice(&row);
            }
        }
    }
    Ok(out)
}

/// Decodes a centroids image with full structural validation into a matrix of
/// f32 rows.
///
/// Quantized rows dequantize on load, so training and assignment always see
/// f32. All structural failures, including catalog/image divergence in dims,
/// count, or quantization, return [`Error::Corruption`].
///
/// 对应 Zig: `vec_index.zig::decodeCentroids`;
/// 对应 Go: `vec_index.go DecodeCentroids`
pub fn decode_centroids(
    buf: &[u8],
    expect_dims: u16,
    expect_lists: u32,
    expect_quant: Quant,
) -> Result<Vec<Vec<f32>>> {
    let mut pos = 0usize;
    let mut n: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if pos >= buf.len() {
            return Err(Error::Corruption);
        }
        let b = buf[pos];
        pos += 1;
        n |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            break;
        }
        // u32 needs at most 5 bytes: a continuation past shift 28 means
        // overflow (checked BEFORE incrementing: the shift itself would wrap).
        if shift == 28 {
            return Err(Error::Corruption);
        }
        shift += 7;
    }
    if n != expect_lists as u64 {
        return Err(Error::Corruption);
    }
    if buf.len() - pos < 2 {
        return Err(Error::Corruption);
    }
    let dims = u16::from_le_bytes([buf[pos], buf[pos + 1]]);
    pos += 2;
    if dims != expect_dims {
        return Err(Error::Corruption);
    }
    if dims == 0 || dims as usize > MAX_DIMS {
        return Err(Error::Corruption);
    }
    if buf.len() - pos < 1 {
        return Err(Error::Corruption);
    }
    let quant = Quant::from_u8(buf[pos]).map_err(|_| Error::Corruption)?;
    pos += 1;
    if quant != expect_quant {
        return Err(Error::Corruption);
    }
    // Exact-size images are length-checked upfront (trailing garbage is
    // corruption); SQ8 rows have fixed size (10 + dims), checked upfront too
    // so hostile counts never trigger a huge allocation.
    match quant {
        Quant::None => {
            let need = n
                .checked_mul(dims as u64)
                .and_then(|v| v.checked_mul(4))
                .ok_or(Error::Corruption)?;
            if (buf.len() - pos) as u64 != need {
                return Err(Error::Corruption);
            }
        }
        Quant::SQ8 => {
            let row_size = 10u64 + dims as u64;
            let need = n.checked_mul(row_size).ok_or(Error::Corruption)?;
            if (buf.len() - pos) as u64 != need {
                return Err(Error::Corruption);
            }
        }
    }
    let count = usize::try_from(n).map_err(|_| Error::Corruption)?;
    let mut out: Vec<Vec<f32>> = Vec::with_capacity(count);
    for _ in 0..count {
        let mut row = Vec::with_capacity(dims as usize);
        match quant {
            Quant::None => {
                for _ in 0..dims as usize {
                    if buf.len() - pos < 4 {
                        return Err(Error::Corruption);
                    }
                    let bits =
                        u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
                    pos += 4;
                    row.push(f32::from_bits(bits));
                }
            }
            Quant::SQ8 => {
                let row_size = 10 + dims as usize;
                if buf.len() - pos < row_size {
                    return Err(Error::Corruption);
                }
                let view =
                    sq8_decode_view(&buf[pos..pos + row_size]).map_err(|_| Error::Corruption)?;
                if view.dims != dims {
                    return Err(Error::Corruption);
                }
                pos += row_size;
                for j in 0..dims as usize {
                    row.push(view.at(j));
                }
            }
        }
        out.push(row);
    }
    if pos != buf.len() {
        return Err(Error::Corruption);
    }
    Ok(out)
}
