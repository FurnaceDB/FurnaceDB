//! Validated server and client configuration; secrets are redacted in Debug.
//!
//! # Layering
//! - `server.rs`: [`ServerConfig`] fields, builders and binding policy;
//! - `client.rs`: [`ClientConfig`] fields, builders and connect timeout;
//! - `validate.rs`: shared token/frame/timeout checks and secret redaction;
//! - `tests.rs`: validation and `Debug` redaction coverage.

mod client;
mod server;
#[cfg(test)]
mod tests;
mod validate;

pub use client::ClientConfig;
pub use server::ServerConfig;
