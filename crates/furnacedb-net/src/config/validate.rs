//! Shared configuration validation and secret redaction.

use std::time::Duration;

use crate::error::{Error, Result};
use crate::limits::{MAX_CONNECTIONS_LIMIT, MAX_FRAME_BYTES_LIMIT, MAX_TOKEN_BYTES};

pub(super) fn validate_common(
    token: Option<&[u8]>,
    max_frame_bytes: usize,
    io_timeout: Duration,
) -> Result<()> {
    validate_token(token)?;
    validate_max_frame_bytes(max_frame_bytes)?;
    validate_positive_duration("io_timeout", io_timeout)
}

pub(super) fn validate_token(token: Option<&[u8]>) -> Result<()> {
    let Some(token) = token else {
        return Ok(());
    };
    if token.is_empty() {
        return Err(Error::InvalidConfig("auth_token must not be empty".into()));
    }
    if token.len() > MAX_TOKEN_BYTES {
        return Err(Error::InvalidConfig(format!(
            "auth_token exceeds {MAX_TOKEN_BYTES} bytes"
        )));
    }
    Ok(())
}

pub(super) fn validate_max_frame_bytes(max_frame_bytes: usize) -> Result<()> {
    if max_frame_bytes == 0 || max_frame_bytes > MAX_FRAME_BYTES_LIMIT {
        return Err(Error::InvalidConfig(format!(
            "max_frame_bytes must be in 1..={MAX_FRAME_BYTES_LIMIT}"
        )));
    }
    Ok(())
}

pub(super) fn validate_positive_duration(name: &str, value: Duration) -> Result<()> {
    if value.is_zero() {
        return Err(Error::InvalidConfig(format!("{name} must be positive")));
    }
    Ok(())
}

pub(super) fn validate_max_connections(max: usize) -> Result<()> {
    if max == 0 || max > MAX_CONNECTIONS_LIMIT {
        return Err(Error::InvalidConfig(format!(
            "max_connections must be in 1..={MAX_CONNECTIONS_LIMIT}"
        )));
    }
    Ok(())
}

pub(super) fn redacted(token: Option<&[u8]>) -> &'static str {
    if token.is_some() {
        "<redacted>"
    } else {
        "None"
    }
}
