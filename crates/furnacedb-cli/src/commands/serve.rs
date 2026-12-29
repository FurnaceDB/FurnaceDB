//! Network server verb: expose KV and SQL over the framed TCP protocol.

use std::io::Write;
use std::net::SocketAddr;

use furnacedb_net::{Server, ServerConfig};

use crate::session::DbSession;
use crate::CliError;

/// Serve `dir` until a fatal listener error occurs. The optional token argument
/// falls back to `FURNACEDB_NET_TOKEN`; non-loopback addresses require one.
pub(crate) fn run(
    dir: &str,
    addr: SocketAddr,
    token: Option<&str>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let mut config = ServerConfig::new(addr);
    if let Some(token) = token {
        config = config.with_auth_token(token.as_bytes().to_vec());
    } else if let Ok(env_token) = std::env::var("FURNACEDB_NET_TOKEN") {
        config = config.with_auth_token(env_token.into_bytes());
    }
    let server =
        Server::bind(session.db().clone(), config).map_err(|e| CliError::Message(e.to_string()))?;
    writeln!(out, "listening on {}", server.local_addr())?;
    out.flush()?;
    // Keep the session guard alive so a fatal server error still closes the DB.
    let _session = session;
    server.serve().map_err(|e| CliError::Message(e.to_string()))
}
