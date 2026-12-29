use std::io::Read;
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use super::Client;
use crate::config::ClientConfig;
use crate::error::Error;
use crate::wire::{self, REQUEST_MAGIC, RESPONSE_MAGIC};

#[test]
fn malformed_response_payload_closes_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let request = wire::read_frame(&mut stream, REQUEST_MAGIC, 1024)
            .unwrap()
            .expect("request frame");
        assert_eq!(request.code, 7); // SqlQuery
        wire::write_frame(
            &mut stream,
            RESPONSE_MAGIC,
            0, // Status::Ok
            request.request_id,
            &[0xff], // truncated ResultSet varint
            16,
        )
        .unwrap();
        let mut probe = [0u8; 1];
        let read = stream.read(&mut probe).expect("read EOF after close");
        assert_eq!(read, 0, "client must close after malformed reply payload");
    });

    let mut client = Client::connect(addr, ClientConfig::new()).unwrap();
    assert!(matches!(client.query("SELECT 1;"), Err(Error::Protocol(_))));
    assert!(matches!(client.ping(), Err(Error::Protocol(_))));
    server.join().unwrap();
}
