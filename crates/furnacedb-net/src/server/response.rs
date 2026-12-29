//! Server response construction, application error mapping and frame clamping.

use furnacedb_kv::Error as KvError;

use crate::error::Error;
use crate::protocol::{encode_error_body, encode_error_body_limited, Status};

#[derive(Debug)]
pub(super) struct Response {
    pub(super) status: Status,
    pub(super) body: Vec<u8>,
}

impl Response {
    pub(super) fn ok(body: Vec<u8>) -> Self {
        Response {
            status: Status::Ok,
            body,
        }
    }

    pub(super) fn empty() -> Self {
        Self::ok(Vec::new())
    }

    pub(super) fn error(status: Status, message: &str) -> Self {
        Response {
            status,
            body: encode_error_body(message),
        }
    }

    pub(super) fn from_kv_error(err: KvError) -> Self {
        match err {
            KvError::NotFound => Response {
                status: Status::NotFound,
                body: Vec::new(),
            },
            KvError::TooLarge => Self::error(Status::TooLarge, &err.to_string()),
            other => Self::error(Status::Kv, &other.to_string()),
        }
    }

    pub(super) fn from_encode_result(
        result: std::result::Result<Vec<u8>, Error>,
        too_large_message: &str,
        internal_message: &str,
    ) -> Self {
        match result {
            Ok(body) => Self::ok(body),
            Err(Error::FrameTooLarge) => Self::error(Status::TooLarge, too_large_message),
            Err(_) => Self::error(Status::Internal, internal_message),
        }
    }
}

/// Clamp any response to `max_frame_bytes` before it reaches the wire.
///
/// Successful payloads that no longer fit become `TooLarge`; error bodies are
/// clipped on a UTF-8 boundary so even tiny configured limits get a reply.
pub(super) fn fit_limit(response: Response, max_frame_bytes: usize) -> Response {
    if response.body.len() <= max_frame_bytes {
        return response;
    }
    if response.status == Status::Ok {
        return limited_error(
            Status::TooLarge,
            "response exceeds configured max frame bytes",
            max_frame_bytes,
        );
    }
    let message = std::str::from_utf8(&response.body).unwrap_or("protocol error");
    limited_error(response.status, message, max_frame_bytes)
}

fn limited_error(status: Status, message: &str, max_frame_bytes: usize) -> Response {
    Response {
        status,
        body: encode_error_body_limited(message, max_frame_bytes),
    }
}
