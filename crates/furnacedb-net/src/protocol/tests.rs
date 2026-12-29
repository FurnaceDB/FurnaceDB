use furnacedb_kv::Kv;
use furnacedb_sql::{Column, OutType, ResultSet, Value};

use super::codec::push_uvarint;
use super::*;
use crate::limits::{MAX_ERROR_MESSAGE_BYTES, MAX_RESULT_ROWS, MAX_SCAN_LIMIT};

#[test]
fn payload_codecs_reject_malformed_and_roundtrip() {
    let put = encode_put_body(b"k", b"value");
    assert_eq!(
        decode_put_body(&put).unwrap(),
        (b"k".to_vec(), b"value".to_vec())
    );
    assert!(decode_put_body(&[0x80]).is_err());
    // Overlong/non-canonical uvarint must be rejected.
    assert!(decode_put_body(&[0x80, 0x00]).is_err());

    let scan = encode_scan_body(b"p/", 10).unwrap();
    assert_eq!(decode_scan_body(&scan).unwrap(), (b"p/".to_vec(), 10));
    assert!(decode_scan_body(&scan[..scan.len() - 1]).is_err());
    assert!(encode_scan_body(b"", 0).is_err());
    assert!(encode_scan_body(b"", MAX_SCAN_LIMIT + 1).is_err());
    assert!(decode_u64_body(&[0u8; 7]).is_err());
    assert!(decode_utf8_body(b"").is_err());
    assert!(decode_utf8_body(&[0xff]).is_err());
    assert!(
        encode_error_body(&"x".repeat(MAX_ERROR_MESSAGE_BYTES + 1)).len()
            <= MAX_ERROR_MESSAGE_BYTES
    );
    assert!(
        encode_error_body_limited(&"x".repeat(MAX_ERROR_MESSAGE_BYTES + 100), usize::MAX).len()
            <= MAX_ERROR_MESSAGE_BYTES
    );
    assert_eq!(encode_error_body_limited("hello", 2), b"he");
    assert_eq!(encode_error_body_limited("é", 1), b"");
    assert_eq!(decode_error_body(b"ok").unwrap(), "ok");
    assert!(decode_error_body(&[0xff]).is_err());
}

#[test]
fn result_set_codec_covers_all_types_and_rejects_bad_shapes() {
    let rs = ResultSet {
        cols: vec![
            Column {
                name: "i".into(),
                otype: OutType::Integer,
            },
            Column {
                name: "r".into(),
                otype: OutType::Real,
            },
            Column {
                name: "t".into(),
                otype: OutType::Text,
            },
            Column {
                name: "b".into(),
                otype: OutType::Blob,
            },
            Column {
                name: "v".into(),
                otype: OutType::Vec,
            },
            Column {
                name: "n".into(),
                otype: OutType::Null,
            },
        ],
        rows: vec![
            vec![
                Value::Integer(-7),
                Value::Real(1.5),
                Value::Text(b"hi".to_vec()),
                Value::Blob(vec![0, 1]),
                Value::Vec({
                    let mut vector = 2u16.to_le_bytes().to_vec();
                    vector.extend_from_slice(&1.0f32.to_le_bytes());
                    vector.extend_from_slice(&2.0f32.to_le_bytes());
                    vector
                }),
                Value::Null,
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ],
    };
    let bytes = encode_result_set(&rs, 1024).unwrap();
    assert_eq!(decode_result_set(&bytes).unwrap(), rs);
    // Trailing bytes, truncated body, bad tags, oversized encoding.
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode_result_set(&trailing).is_err());
    assert!(decode_result_set(&bytes[..bytes.len() - 1]).is_err());
    assert!(encode_result_set(&rs, 4).is_err());
    // Hostile counts: columns without room, rows without columns or
    // cells, and counts beyond the hard row cap must fail without huge
    // allocations.
    assert!(decode_result_set(&[1]).is_err());
    assert!(decode_result_set(&[0, 1, 0]).is_err());
    assert!(decode_result_set(&[1, 0, 0, 1]).is_err());
    let mut too_many_rows = vec![1, 0, 0];
    push_uvarint(&mut too_many_rows, MAX_RESULT_ROWS as u64 + 1);
    assert!(decode_result_set(&too_many_rows).is_err());
    assert_eq!(
        decode_result_set(&[0, 0]).unwrap(),
        ResultSet {
            cols: Vec::new(),
            rows: Vec::new()
        }
    );

    let page_entries = vec![Kv {
        key: b"a".to_vec(),
        value: b"1".to_vec(),
    }];
    let page = encode_scan_page(&page_entries, false, 64).unwrap();
    let (entries, has_more) = decode_scan_page(&page, 10).unwrap();
    assert_eq!(entries, page_entries);
    assert!(!has_more);
    assert!(decode_scan_page(&page, 0).is_err());
    assert!(decode_scan_page(&[2], 4).is_err());
    let too_many_entries = vec![
        Kv {
            key: Vec::new(),
            value: Vec::new(),
        };
        MAX_SCAN_LIMIT as usize + 1
    ];
    assert!(encode_scan_page(&too_many_entries, false, 1024 * 1024).is_err());
}
