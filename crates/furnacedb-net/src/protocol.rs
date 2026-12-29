//! Wire operations, status codes and bounded payload codecs.
//!
//! # Layering
//! - `op.rs`: [`Op`] / [`Status`] enums and status-to-error classification;
//! - `codec.rs`: bounded binary primitives (`Reader`, uvarint, capped bytes,
//!   error/UTF-8/u64 bodies);
//! - `kv.rs`: KV put/delete keys and bounded scan request/page codecs;
//! - `sql.rs`: SQL text payloads and typed `ResultSet`/`Value` codecs;
//! - `tests.rs`: codec roundtrips, hostile counts and malformed payloads.
//!
//! `server` and `client` share these codecs so both sides enforce identical
//! limits and byte layouts.

mod codec;
mod kv;
mod op;
mod sql;
#[cfg(test)]
mod tests;

pub(crate) use codec::{
    decode_error_body, decode_u64_body, decode_utf8_body, encode_error_body,
    encode_error_body_limited, encode_u64_body,
};
pub(crate) use kv::{
    decode_put_body, decode_scan_body, decode_scan_page, encode_put_body, encode_scan_body,
    encode_scan_page,
};
pub(crate) use op::{Op, Status};
pub(crate) use sql::{decode_result_set, encode_result_set};
