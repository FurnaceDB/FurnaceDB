use super::*;

#[test]
fn blob_record_verification_checks_len_key_and_seq() {
    let h = BlobHandle {
        file_num: 1,
        offset: 7,
        len: 3,
    };
    let good = BlobRecord {
        key: b"k".to_vec(),
        seq: 9,
        value: b"val".to_vec(),
    };
    assert_eq!(verify_blob_record(b"k", &good, &h, 9).unwrap(), b"val");
    assert_eq!(
        verify_blob_record(b"k", &good, &h, 8),
        Err(Error::Corruption),
        "seq mismatch"
    );
    assert_eq!(
        verify_blob_record(b"other", &good, &h, 9),
        Err(Error::Corruption),
        "key mismatch"
    );
    let mut wrong_len = good.clone();
    wrong_len.value = b"longer".to_vec();
    assert_eq!(
        verify_blob_record(b"k", &wrong_len, &h, 9),
        Err(Error::Corruption),
        "length mismatch"
    );
}
