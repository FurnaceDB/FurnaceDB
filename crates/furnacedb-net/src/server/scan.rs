//! Bounded prefix scan page assembly for the KV scan operation.

use furnacedb_kv::{IterOptions, Kv, DB};

use super::response::Response;
use crate::protocol::{decode_scan_body, encode_scan_page, Status};

pub(super) fn handle(db: &DB, body: &[u8], max_frame_bytes: usize) -> Response {
    let (prefix, limit) = match decode_scan_body(body) {
        Ok(decoded) => decoded,
        Err(_) => return Response::error(Status::InvalidRequest, "invalid scan payload"),
    };
    let opts = IterOptions {
        prefix: Some(prefix),
        ..IterOptions::default()
    };
    let mut iterator = match db.new_iter(opts) {
        Ok(iterator) => iterator,
        Err(e) => return Response::from_kv_error(e),
    };
    if let Err(e) = iterator.seek_to_first() {
        return Response::from_kv_error(e);
    }
    let mut entries: Vec<Kv> = Vec::new();
    let mut has_more = false;
    let mut approx_bytes = 1usize;
    while iterator.valid() {
        if entries.len() == limit as usize {
            // `iterator.valid()` is true here, so at least one more key exists.
            has_more = true;
            break;
        }
        let key = iterator.key();
        let value = iterator.value();
        let entry_bytes = key.len().saturating_add(value.len()).saturating_add(20);
        if approx_bytes.saturating_add(entry_bytes) > max_frame_bytes {
            return Response::error(Status::TooLarge, "scan response exceeds max frame bytes");
        }
        approx_bytes = approx_bytes.saturating_add(entry_bytes);
        entries.push(Kv {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        if let Err(e) = iterator.next() {
            return Response::from_kv_error(e);
        }
    }
    if let Some(e) = iterator.err().cloned() {
        return Response::from_kv_error(e);
    }
    Response::from_encode_result(
        encode_scan_page(&entries, has_more, max_frame_bytes),
        "scan response exceeds max frame bytes",
        "failed to encode scan response",
    )
}
