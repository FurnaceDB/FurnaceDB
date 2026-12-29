use std::io::Cursor;

use super::*;
use crate::error::Error;

#[test]
fn frame_roundtrip_and_hostile_headers() {
    let mut buf = Vec::new();
    write_frame(&mut buf, REQUEST_MAGIC, 7, 42, b"hello", 16).unwrap();
    let frame = read_frame(&mut Cursor::new(&buf), REQUEST_MAGIC, 16)
        .unwrap()
        .unwrap();
    assert_eq!(frame.code, 7);
    assert_eq!(frame.request_id, 42);
    assert_eq!(frame.body, b"hello");

    // Response magic + empty payload.
    let mut response = Vec::new();
    write_frame(&mut response, RESPONSE_MAGIC, 3, 99, b"", 16).unwrap();
    let frame = read_frame(&mut Cursor::new(&response), RESPONSE_MAGIC, 16)
        .unwrap()
        .unwrap();
    assert_eq!(frame.code, 3);
    assert_eq!(frame.request_id, 99);
    assert!(frame.body.is_empty());
    assert!(matches!(
        read_frame(&mut Cursor::new(&response), REQUEST_MAGIC, 16),
        Err(Error::Protocol(_))
    ));

    // Clean EOF is not an error.
    assert!(
        read_frame(&mut Cursor::new(Vec::<u8>::new()), REQUEST_MAGIC, 16)
            .unwrap()
            .is_none()
    );
    // Truncated header/body.
    for cut in 1..buf.len() {
        assert!(matches!(
            read_frame(&mut Cursor::new(&buf[..cut]), REQUEST_MAGIC, 16),
            Err(Error::Protocol(_))
        ));
    }
    // Wrong magic/version/flags (both bytes) and oversize length fail closed.
    let mut bad = buf.clone();
    bad[0] = b'X';
    assert!(matches!(
        read_frame(&mut Cursor::new(&bad), REQUEST_MAGIC, 16),
        Err(Error::Protocol(_))
    ));
    let mut bad = buf.clone();
    bad[4] = 2;
    assert!(matches!(
        read_frame(&mut Cursor::new(&bad), REQUEST_MAGIC, 16),
        Err(Error::Protocol(_))
    ));
    let mut bad = buf.clone();
    bad[6] = 1;
    assert!(matches!(
        read_frame(&mut Cursor::new(&bad), REQUEST_MAGIC, 16),
        Err(Error::Protocol(_))
    ));
    let mut bad = buf.clone();
    bad[7] = 1;
    assert!(matches!(
        read_frame(&mut Cursor::new(&bad), REQUEST_MAGIC, 16),
        Err(Error::Protocol(_))
    ));
    let mut bad = buf.clone();
    bad[16..20].copy_from_slice(&17u32.to_le_bytes());
    assert!(matches!(
        read_frame(&mut Cursor::new(&bad), REQUEST_MAGIC, 16),
        Err(Error::FrameTooLarge)
    ));
    // Body limit on write.
    let mut sink = Vec::new();
    assert!(matches!(
        write_frame(&mut sink, REQUEST_MAGIC, 1, 1, &[0u8; 17], 16),
        Err(Error::FrameTooLarge)
    ));
}
