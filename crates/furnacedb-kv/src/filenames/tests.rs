use super::*;

#[test]
fn filename_parse_and_format() {
    assert_eq!(parse_filename("MANIFEST").file_type, FileType::Manifest);
    assert_eq!(parse_filename("CURRENT").file_type, FileType::Current);
    assert_eq!(parse_filename("OPTIONS").file_type, FileType::Options);
    let p = parse_filename("42.sst");
    assert_eq!(p.file_type, FileType::Sstable);
    assert_eq!(p.file_num, 42);
    let p = parse_filename("0007.log");
    assert_eq!(p.file_type, FileType::WalLog);
    assert_eq!(p.file_num, 7);
    assert_eq!(parse_filename(".log").file_type, FileType::Unknown);
    assert_eq!(parse_filename("x.log").file_type, FileType::Unknown);
    assert_eq!(
        parse_filename("999999999999999999999999.sst").file_type,
        FileType::Unknown
    );
    assert_eq!(format_sst(7), "7.sst");
    let p = parse_filename("42.sst.stats");
    assert_eq!(p.file_type, FileType::SstableStats);
    assert_eq!(p.file_num, 42);
    assert_eq!(format_sst_stats(42), "42.sst.stats");
    assert_eq!(parse_filename("x.sst.stats").file_type, FileType::Unknown);
    assert_eq!(format_log(9), "9.log");
}
