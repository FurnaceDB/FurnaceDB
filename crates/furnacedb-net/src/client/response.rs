//! Decoding helpers for server replies and application-error mapping.

use crate::error::{Error, Result, ServerErrorKind};
use crate::protocol::{decode_error_body, decode_u64_body, Status};

pub(super) fn require_ok(status: Status, body: &[u8]) -> Result<()> {
    if status == Status::Ok {
        Ok(())
    } else {
        Err(remote_error(status, body))
    }
}

pub(super) fn expect_ok_empty(status: Status, body: &[u8]) -> Result<()> {
    require_ok(status, body)?;
    if body.is_empty() {
        Ok(())
    } else {
        Err(Error::Protocol(
            "unexpected payload in empty response".into(),
        ))
    }
}

pub(super) fn decode_count_reply(status: Status, body: Vec<u8>) -> Result<u64> {
    require_ok(status, &body)?;
    decode_u64_body(&body)
}

pub(super) fn remote_error(status: Status, body: &[u8]) -> Error {
    let message =
        decode_error_body(body).unwrap_or_else(|_| "malformed server error payload".into());
    let kind = status.kind().unwrap_or(ServerErrorKind::Internal);
    Error::Server { kind, message }
}
