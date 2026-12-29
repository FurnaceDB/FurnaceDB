use std::net::SocketAddr;
use std::time::Duration;

use super::{ClientConfig, ServerConfig};
use crate::error::Error;
use crate::limits::{MAX_CONNECTIONS_LIMIT, MAX_FRAME_BYTES_LIMIT, MAX_TOKEN_BYTES};
use crate::Client;

#[test]
fn config_validation_and_debug_redaction() {
    let loopback: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let public: SocketAddr = "0.0.0.0:7070".parse().unwrap();

    let cfg = ServerConfig::new(loopback).with_auth_token(b"secret".to_vec());
    assert!(!format!("{cfg:?}").contains("secret"));
    assert!(format!("{cfg:?}").contains("redacted"));
    assert!(cfg.validate().is_ok());
    assert!(ServerConfig::new(loopback).validate().is_ok());

    assert!(matches!(
        ServerConfig::new(public).validate(),
        Err(Error::InvalidConfig(_))
    ));
    for bad in [
        ServerConfig::new(loopback).with_max_connections(0),
        ServerConfig::new(loopback).with_max_connections(MAX_CONNECTIONS_LIMIT + 1),
        ServerConfig::new(loopback).with_max_frame_bytes(0),
        ServerConfig::new(loopback).with_max_frame_bytes(MAX_FRAME_BYTES_LIMIT + 1),
        ServerConfig::new(loopback).with_auth_token(Vec::new()),
        ServerConfig::new(loopback).with_auth_token(vec![0u8; MAX_TOKEN_BYTES + 1]),
        ServerConfig::new(loopback).with_io_timeout(Duration::ZERO),
    ] {
        assert!(matches!(bad.validate(), Err(Error::InvalidConfig(_))));
    }
    assert!(ServerConfig::new(public)
        .with_auth_token(b"token".to_vec())
        .validate()
        .is_ok());

    let ccfg = ClientConfig::new().with_auth_token(b"secret".to_vec());
    assert!(!format!("{ccfg:?}").contains("secret"));
    assert!(format!("{ccfg:?}").contains("redacted"));
    assert!(ClientConfig::new().validate().is_ok());
    for bad in [
        ClientConfig::new().with_max_frame_bytes(0),
        ClientConfig::new().with_max_frame_bytes(MAX_FRAME_BYTES_LIMIT + 1),
        ClientConfig::new().with_auth_token(Vec::new()),
        ClientConfig::new().with_auth_token(vec![0u8; MAX_TOKEN_BYTES + 1]),
        ClientConfig::new().with_connect_timeout(Duration::ZERO),
        ClientConfig::new().with_io_timeout(Duration::ZERO),
    ] {
        assert!(matches!(bad.validate(), Err(Error::InvalidConfig(_))));
    }
    assert!(matches!(
        Client::connect("127.0.0.1:1", ClientConfig::new().with_max_frame_bytes(0)),
        Err(Error::InvalidConfig(_))
    ));
}
