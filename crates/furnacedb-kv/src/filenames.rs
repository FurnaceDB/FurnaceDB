//! Database filename classification and formatting.
//!
//! 对应 Zig: `src/kv/filenames.zig`；对应 Go: `kv/filenames.go`。

/// Database file kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum FileType {
    Manifest,
    Current,
    WalLog,
    Sstable,
    Options,
    #[default]
    Unknown,
}

/// Result of parsing a database basename.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct ParsedFile {
    pub file_type: FileType,
    pub file_num: u64,
}

/// Classify a database basename (never fails; unknown names map to
/// [`FileType::Unknown`]).
pub fn parse_filename(basename: &str) -> ParsedFile {
    match basename {
        "MANIFEST" => {
            return ParsedFile {
                file_type: FileType::Manifest,
                file_num: 0,
            }
        }
        "CURRENT" => {
            return ParsedFile {
                file_type: FileType::Current,
                file_num: 0,
            }
        }
        "OPTIONS" => {
            return ParsedFile {
                file_type: FileType::Options,
                file_num: 0,
            }
        }
        _ => {}
    }
    for (suffix, kind) in [(".log", FileType::WalLog), (".sst", FileType::Sstable)] {
        if let Some(stem) = basename.strip_suffix(suffix) {
            if basename.len() > suffix.len()
                && !stem.is_empty()
                && stem.bytes().all(|b| b.is_ascii_digit())
            {
                if let Ok(n) = stem.parse::<u64>() {
                    return ParsedFile {
                        file_type: kind,
                        file_num: n,
                    };
                }
            }
            return ParsedFile {
                file_type: FileType::Unknown,
                file_num: 0,
            };
        }
    }
    ParsedFile {
        file_type: FileType::Unknown,
        file_num: 0,
    }
}

/// Format `"<num>.sst"`.
pub fn format_sst(file_num: u64) -> String {
    format!("{file_num}.sst")
}

/// Format `"<num>.log"`.
pub fn format_log(file_num: u64) -> String {
    format!("{file_num}.log")
}

#[cfg(test)]
mod tests {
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
        assert_eq!(format_log(9), "9.log");
    }
}
