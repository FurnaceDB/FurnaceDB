//! Escaped centroids/posting keyspace key builders.

use super::VEC_PFX;

fn append_escaped_component(out: &mut Vec<u8>, value: &str) {
    // Escape '%' and '/' so (table, index) pairs cannot collide through a
    // separator embedded in either name; plain names keep their old bytes.
    for &b in value.as_bytes() {
        match b {
            b'%' => out.extend_from_slice(b"%25"),
            b'/' => out.extend_from_slice(b"%2F"),
            _ => out.push(b),
        }
    }
}

/// Returns the `c/<table>/<iname>` centroids-image key (names escaped).
///
/// 对应 Zig: `vec_index.zig::centroidsKey`;
/// 对应 Go: `vec_index.go CentroidsKey`
pub fn centroids_key(table: &str, iname: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(VEC_PFX.len() + 2 + table.len() + 1 + iname.len());
    out.extend_from_slice(VEC_PFX);
    out.extend_from_slice(b"c/");
    append_escaped_component(&mut out, table);
    out.push(b'/');
    append_escaped_component(&mut out, iname);
    out
}

/// Returns the `p/<table>/<iname>/` posting-list family prefix.
///
/// 对应 Zig: `vec_index.zig::postingFamily`;
/// 对应 Go: `vec_index.go PostingFamily`
pub fn posting_family(table: &str, iname: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(VEC_PFX.len() + 2 + table.len() + 1 + iname.len() + 1);
    out.extend_from_slice(VEC_PFX);
    out.extend_from_slice(b"p/");
    append_escaped_component(&mut out, table);
    out.push(b'/');
    append_escaped_component(&mut out, iname);
    out.push(b'/');
    out
}

/// Returns one list's scan prefix: family + `list` big-endian u32 + `'/'`.
///
/// 对应 Zig: `vec_index.zig::postingPrefix`;
/// 对应 Go: `vec_index.go PostingPrefix`
pub fn posting_prefix(table: &str, iname: &str, list: u32) -> Vec<u8> {
    let mut out = posting_family(table, iname);
    out.extend_from_slice(&list.to_be_bytes());
    out.push(b'/');
    out
}

/// Returns the full posting key: list prefix + `pkenc`.
///
/// The returned key owns its bytes and never aliases `pkenc`.
///
/// 对应 Zig: `vec_index.zig::postingKey`;
/// 对应 Go: `vec_index.go PostingKey`
pub fn posting_key(table: &str, iname: &str, list: u32, pkenc: &[u8]) -> Vec<u8> {
    let mut out = posting_prefix(table, iname, list);
    out.extend_from_slice(pkenc);
    out
}

pub(super) fn append_uvarint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}
