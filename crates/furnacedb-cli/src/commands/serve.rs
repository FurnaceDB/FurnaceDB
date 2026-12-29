//! Network server verb: expose KV and SQL over the framed TCP protocol.

use std::io::Write;
use std::net::SocketAddr;

use furnacedb_net::{Error as NetError, Server, ServerConfig};

use crate::session::DbSession;
use crate::CliError;

const TOKEN_ENV: &str = "FURNACEDB_NET_TOKEN";

/// Serve `dir` until a fatal listener error occurs. The optional token argument
/// falls back to `FURNACEDB_NET_TOKEN`; non-loopback addresses require one.
pub(crate) fn run(
    dir: &str,
    addr: SocketAddr,
    token: Option<&str>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let server =
        Server::bind(session.db().clone(), server_config(addr, token)).map_err(cli_net_error)?;
    writeln!(out, "listening on {}", server.local_addr())?;
    out.flush()?;
    // `serve` consumes/drops the listener before we sync and close the DB.
    let served = server.serve().map_err(cli_net_error);
    let finished = session.finish();
    served.and(finished)
}

fn server_config(addr: SocketAddr, token: Option<&str>) -> ServerConfig {
    let mut config = ServerConfig::new(addr);
    if let Some(token) = token {
        return config.with_auth_token(token.as_bytes().to_vec());
    }
    if let Ok(env_token) = std::env::var(TOKEN_ENV) {
        config = config.with_auth_token(env_token.into_bytes());
    }
    config
}

fn cli_net_error(error: NetError) -> CliError {
    CliError::Message(error.to_string())
}
