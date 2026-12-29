//! TCP connection setup, request-id tracking and framed exchange engine.

use std::io;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};

use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::protocol::{Op, Status};
use crate::wire;

pub(super) struct Transport {
    stream: Option<TcpStream>,
    max_frame_bytes: usize,
    next_id: u64,
}

impl Transport {
    pub(super) fn connect(addr: impl ToSocketAddrs, config: &ClientConfig) -> Result<Self> {
        let stream = connect_stream(addr, config)?;
        configure_stream(&stream, config)?;
        Ok(Transport {
            stream: Some(stream),
            max_frame_bytes: config.max_frame_bytes,
            next_id: 1,
        })
    }

    /// Send one request and receive its matching response. Any I/O, framing or
    /// protocol error desynchronizes the stream, so it is shut down immediately.
    pub(super) fn request(&mut self, op: Op, body: Vec<u8>) -> Result<(Status, Vec<u8>)> {
        let id = self.next_id;
        let Some(next) = self.next_id.checked_add(1) else {
            self.close_now();
            return Err(Error::Protocol("request id space exhausted".into()));
        };
        self.next_id = next;
        let Some(stream) = self.stream.as_mut() else {
            return Err(Error::Protocol("connection is closed".into()));
        };
        let result = exchange(stream, op, id, &body, self.max_frame_bytes);
        if result.is_err() {
            self.close_now();
        }
        result
    }

    pub(super) fn close_now(&mut self) {
        if let Some(stream) = self.stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    pub(super) fn close(mut self) -> Result<()> {
        if let Some(stream) = self.stream.take() {
            stream.shutdown(Shutdown::Both).map_err(Error::Io)?;
        }
        Ok(())
    }
}

fn connect_stream(addr: impl ToSocketAddrs, config: &ClientConfig) -> Result<TcpStream> {
    let addresses: Vec<_> = addr.to_socket_addrs().map_err(Error::Io)?.collect();
    if addresses.is_empty() {
        return Err(Error::InvalidInput(
            "address resolved to no endpoints".into(),
        ));
    }
    let mut last_err = None;
    for addr in addresses {
        match TcpStream::connect_timeout(&addr, config.connect_timeout) {
            Ok(stream) => return Ok(stream),
            Err(e) => last_err = Some(e),
        }
    }
    Err(Error::Io(
        last_err.unwrap_or_else(|| io::Error::other("connect failed")),
    ))
}

fn configure_stream(stream: &TcpStream, config: &ClientConfig) -> Result<()> {
    stream.set_nodelay(true).map_err(Error::Io)?;
    stream
        .set_read_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    stream
        .set_write_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    Ok(())
}

fn exchange(
    stream: &mut TcpStream,
    op: Op,
    id: u64,
    body: &[u8],
    max_frame_bytes: usize,
) -> Result<(Status, Vec<u8>)> {
    wire::write_frame(
        stream,
        wire::REQUEST_MAGIC,
        op.as_u8(),
        id,
        body,
        max_frame_bytes,
    )?;
    let frame = wire::read_frame(stream, wire::RESPONSE_MAGIC, max_frame_bytes)?
        .ok_or_else(|| Error::Protocol("server closed connection before responding".into()))?;
    if frame.request_id != id {
        return Err(Error::Protocol(format!(
            "response id {} does not match request id {id}",
            frame.request_id
        )));
    }
    let status = Status::from_u8(frame.code)?;
    Ok((status, frame.body))
}
