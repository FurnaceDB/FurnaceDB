// filenames.go 对应 Zig: src/kv/filenames.zig
package kv

import (
	"strconv"
	"strings"
)

// FileType 是数据库文件类型。
type FileType int

const (
	FileTypeManifest FileType = iota
	FileTypeCurrent
	FileTypeWalLog
	FileTypeSSTable
	FileTypeOptions
	FileTypeUnknown
)

// ParsedFile 是 basename 解析结果。
type ParsedFile struct {
	Type    FileType
	FileNum uint64
}

// ParseFilename 分类数据库文件 basename（不失败，未知为 FileTypeUnknown）。
func ParseFilename(basename string) ParsedFile {
	switch basename {
	case "MANIFEST":
		return ParsedFile{Type: FileTypeManifest}
	case "CURRENT":
		return ParsedFile{Type: FileTypeCurrent}
	case "OPTIONS":
		return ParsedFile{Type: FileTypeOptions}
	}
	if strings.HasSuffix(basename, ".log") && len(basename) > 4 {
		n, err := strconv.ParseUint(basename[:len(basename)-4], 10, 64)
		if err != nil {
			return ParsedFile{Type: FileTypeUnknown}
		}
		return ParsedFile{Type: FileTypeWalLog, FileNum: n}
	}
	if strings.HasSuffix(basename, ".sst") && len(basename) > 4 {
		n, err := strconv.ParseUint(basename[:len(basename)-4], 10, 64)
		if err != nil {
			return ParsedFile{Type: FileTypeUnknown}
		}
		return ParsedFile{Type: FileTypeSSTable, FileNum: n}
	}
	return ParsedFile{Type: FileTypeUnknown}
}

// FormatSst 返回 "<num>.sst"。
func FormatSst(fileNum uint64) string { return strconv.FormatUint(fileNum, 10) + ".sst" }

// FormatLog 返回 "<num>.log"。
func FormatLog(fileNum uint64) string { return strconv.FormatUint(fileNum, 10) + ".log" }
