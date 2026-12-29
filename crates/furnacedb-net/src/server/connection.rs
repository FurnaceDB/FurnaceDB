//! Per-connection socket setup and request/response loop.

use std::net::TcpStream;

use furnacedb_kv::DB;

use super::dispatch::ConnectionState;
use super::response;
use crate::config::ServerConfig;
use crate::error::{Error, Result};
use crate::wire;

pub(super) fn serve(mut stream: TcpStream, db: DB, config: ServerConfig) -> Result<()> {
    configure_stream(&stream, &config)?;
    let mut state = ConnectionState::new(db, config.auth_token.is_some());
    loop {
        let frame = match wire::read_frame(&mut stream, wire::REQUEST_MAGIC, config.max_frame_bytes)
        {
            Ok(Some(frame)) => frame,
            // Clean EOF, idle timeout, malformed framing or oversized body:
            // close without trusting any partially received frame.
            Ok(None) | Err(_) => return Ok(()),
        };
        let response = state.handle(&frame, &config);
        let response = response::fit_limit(response, config.max_frame_bytes);
        if wire::write_frame(
            &mut stream,
            wire::RESPONSE_MAGIC,
            response.status.as_u8(),
            frame.request_id,
            &response.body,
            config.max_frame_bytes,
        )
        .is_err()
        {
            return Ok(());
        }
        if state.should_close() {
            return Ok(());
        }
    }
}

fn configure_stream(stream: &TcpStream, config: &ServerConfig) -> Result<()> {
    stream.set_nodelay(true).map_err(Error::Io)?;
    stream
        .set_read_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    stream
        .set_write_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    Ok(())
}
