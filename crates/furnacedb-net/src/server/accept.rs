//! Non-blocking accept loop, bounded admission and worker thread startup.

use std::io;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use furnacedb_kv::DB;

use super::connection;
use crate::config::ServerConfig;
use crate::error::{Error, Result};

const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(2);

pub(super) fn run(
    listener: &TcpListener,
    db: &DB,
    config: &ServerConfig,
    stop: &AtomicBool,
) -> Result<()> {
    let limiter = Arc::new(ConnectionLimiter::new(config.max_connections));
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _peer)) => spawn_worker(stream, db, config, &limiter),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(ACCEPT_POLL_INTERVAL);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                ) =>
            {
                continue;
            }
            Err(e) => return Err(Error::Io(e)),
        }
    }
    Ok(())
}

fn spawn_worker(
    stream: TcpStream,
    db: &DB,
    config: &ServerConfig,
    limiter: &Arc<ConnectionLimiter>,
) {
    // Accepted sockets may inherit non-blocking mode on some platforms;
    // restore blocking I/O so socket timeouts apply.
    if stream.set_nonblocking(false).is_err() {
        return;
    }
    let Some(guard) = limiter.try_acquire() else {
        let _ = stream.shutdown(Shutdown::Both);
        return;
    };
    let db = db.clone();
    let config = config.clone();
    // If spawning fails, std drops the closure (and with it `guard` and
    // `stream`); ActiveGuard::drop releases the connection slot.
    let _ = thread::Builder::new()
        .name("furnacedb-net-conn".into())
        .spawn(move || {
            let _guard = guard;
            let _ = connection::serve(stream, db, config);
        });
}

struct ConnectionLimiter {
    active: AtomicUsize,
    max: usize,
}

impl ConnectionLimiter {
    fn new(max: usize) -> Self {
        ConnectionLimiter {
            active: AtomicUsize::new(0),
            max,
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<ActiveGuard> {
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= self.max {
                return None;
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(ActiveGuard(Arc::clone(self))),
                Err(actual) => current = actual,
            }
        }
    }
}

struct ActiveGuard(Arc<ConnectionLimiter>);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}
