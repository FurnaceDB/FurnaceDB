//! Bounded threaded TCP server exposing KV and SQL over the FurnaceDB protocol.
//!
//! # Layering
//! - `accept.rs`: non-blocking accept loop, connection cap RAII and worker threads;
//! - `connection.rs`: per-connection socket setup, frame loop and close policy;
//! - `dispatch.rs`: auth gate and KV/SQL operation routing;
//! - `auth.rs`: pre-shared token state, constant-time compare and attempt cap;
//! - `response.rs`: response construction, error mapping and max-frame clamping;
//! - `scan.rs`: bounded prefix scan page assembly;
//! - `tests.rs`: end-to-end server/client behavior, hostile frames and limits.
//!
//! Public lifecycle lives in this facade ([`Server`], [`ServerHandle`]);
//! workers own only their socket, a cloned [`DB`] and a validated config.

mod accept;
mod auth;
mod connection;
mod dispatch;
mod response;
mod scan;
#[cfg(test)]
mod tests;

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use furnacedb_kv::DB;

use crate::config::ServerConfig;
use crate::error::{Error, Result};

/// Bound TCP server; call [`Server::serve`] or [`Server::spawn`] to accept.
pub struct Server {
    listener: TcpListener,
    addr: SocketAddr,
    config: ServerConfig,
    db: DB,
}

/// Handle to a background server thread.
pub struct ServerHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<Result<()>>>,
}

impl Server {
    /// Validate `config`, bind the listener and prepare the server.
    ///
    /// The listener is set non-blocking so the accept loop can observe the
    /// shutdown flag without an extra wake-up socket.
    pub fn bind(db: DB, config: ServerConfig) -> Result<Self> {
        config.validate()?;
        let listener = TcpListener::bind(config.bind).map_err(Error::Io)?;
        listener.set_nonblocking(true).map_err(Error::Io)?;
        let addr = listener.local_addr().map_err(Error::Io)?;
        Ok(Server {
            listener,
            addr,
            config,
            db,
        })
    }

    /// Actual bound address (useful with port `0`).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Run the accept loop until a fatal listener error occurs.
    pub fn serve(self) -> Result<()> {
        let Server {
            listener,
            config,
            db,
            ..
        } = self;
        let stop = AtomicBool::new(false);
        accept::run(&listener, &db, &config, &stop)
    }

    /// Spawn the accept loop on a dedicated thread.
    pub fn spawn(self) -> Result<ServerHandle> {
        let Server {
            listener,
            addr,
            config,
            db,
        } = self;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let join = thread::Builder::new()
            .name("furnacedb-net-accept".into())
            .spawn(move || accept::run(&listener, &db, &config, stop_thread.as_ref()))
            .map_err(Error::Io)?;
        Ok(ServerHandle {
            addr,
            stop,
            join: Some(join),
        })
    }
}

impl ServerHandle {
    /// Actual bound server address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Signal shutdown, wait for the accept loop to exit and report its result.
    ///
    /// Existing connection workers are detached and finish on EOF or their
    /// socket timeout; this only stops admitting new connections.
    pub fn shutdown(mut self) -> Result<()> {
        self.stop.store(true, Ordering::Release);
        self.join_accept()
    }

    fn join_accept(&mut self) -> Result<()> {
        match self.join.take() {
            Some(join) => match join.join() {
                Ok(result) => result,
                Err(_) => Err(Error::Protocol("server thread panicked".into())),
            },
            None => Ok(()),
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        // The accept loop polls every few milliseconds, so joining in Drop
        // prevents a stopped handle from leaking its accept thread.
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}
