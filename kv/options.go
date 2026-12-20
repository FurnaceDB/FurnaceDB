// options.go 对应 Zig: src/kv/options.zig
package kv

// WriteOptions 是逐次写入的持久性选项。
type WriteOptions struct {
	// Sync=true 表示返回前 fsync WAL；零值 false 表示 no-sync（对应 Zig
	// 显式传 .{.sync=false}）。DB.Set 等便捷方法默认使用 sync=true。
	Sync bool
}

// DefaultWriteOptions 是默认（落盘确认）写选项。
var DefaultWriteOptions = WriteOptions{Sync: true}

// ExciseSpan 是半开区间 [Start, End)。
type ExciseSpan struct {
	Start []byte
	End   []byte
}

// CompactionStyle selects the compaction strategy.
type CompactionStyle int

// Compaction strategies.
const (
	CompactionStyleLeveled CompactionStyle = iota
	CompactionStyleUniversal
	CompactionStyleFIFO
)

// MemtableOptions configures the in-memory write buffer backend and size.
type MemtableOptions struct {
	Backend   MemtableBackend
	SizeBytes int
}

// CompactionOptions configures leveled/universal/FIFO compaction.
type CompactionOptions struct {
	Style                    CompactionStyle
	L0CompactionThreshold    int
	L0StopWritesThreshold    int
	TargetFileSize           int
	SubcompactionConcurrency int
	FifoMaxFiles             int
	FifoMaxBytes             uint64
}

// BlobOptions configures large-value separation into blob files.
type BlobOptions struct {
	ThresholdBytes int
	Compression    Compression
}

// WalOptions configures the write-ahead log.
type WalOptions struct {
	Disabled bool
	Dir      string // "" 表示未配置独立 WAL 目录
}

// CacheOptions configures block and table-reader cache capacities.
type CacheOptions struct {
	BlockCacheCapacity int
	FileCacheCapacity  int
}

// Options 是数据库配置（Pebble options.go 类比）。
type Options struct {
	MemtableSizeBytes        int
	BlockSize                int
	L0CompactionThreshold    int
	L0StopWritesThreshold    int
	TargetFileSize           int
	CreateIfMissing          bool
	ErrorIfExists            bool
	ParanoidChecks           bool
	BlockCacheCapacity       int
	FileCacheCapacity        int
	FormatMajorVersion       FormatMajorVersion
	ComparerName             string
	MergerName               string
	Compression              Compression
	Listener                 EventListener
	CompactionStyle          CompactionStyle
	MemtableBackend          MemtableBackend
	FifoMaxFiles             int
	FifoMaxBytes             uint64
	DisableWAL               bool
	WALDir                   string
	ReadOnly                 bool
	SubcompactionConcurrency int
	BlobThresholdBytes       int
	BlobCompression          Compression
	ZstdLevel                int32
}

// DefaultOptions 返回生产向默认值。
func DefaultOptions() Options {
	return Options{
		MemtableSizeBytes:        4 * 1024 * 1024,
		BlockSize:                4096,
		L0CompactionThreshold:    4,
		L0StopWritesThreshold:    12,
		TargetFileSize:           2 * 1024 * 1024,
		CreateIfMissing:          true,
		ErrorIfExists:            false,
		ParanoidChecks:           true,
		BlockCacheCapacity:       8 * 1024 * 1024,
		FileCacheCapacity:        32,
		FormatMajorVersion:       FormatFlushableIngest,
		ComparerName:             "leveldb.BytewiseComparator",
		MergerName:               "furnace.DefaultAppend",
		Compression:              CompressionNone,
		CompactionStyle:          CompactionStyleLeveled,
		MemtableBackend:          MemtableBackendSkiplist,
		FifoMaxFiles:             8,
		FifoMaxBytes:             64 * 1024 * 1024,
		SubcompactionConcurrency: 1,
		BlobCompression:          CompressionNone,
		ZstdLevel:                3,
	}
}

// TestOptions 返回小阈值快速确定性测试配置。
func TestOptions() Options {
	o := DefaultOptions()
	o.MemtableSizeBytes = 32 * 1024
	o.BlockSize = 1024
	o.L0CompactionThreshold = 4
	o.TargetFileSize = 16 * 1024
	return o
}

// Comparer 返回当前配置解析出的比较器。
func (o *Options) Comparer() *Comparer { return ResolveComparer(o.ComparerName) }

// Merger 返回当前配置解析出的合并符。
func (o *Options) Merger() *Merger { return ResolveMerger(o.MergerName) }

func (o *Options) MemtableOptions() MemtableOptions {
	return MemtableOptions{Backend: o.MemtableBackend, SizeBytes: o.MemtableSizeBytes}
}

func (o *Options) CompactionOptions() CompactionOptions {
	return CompactionOptions{
		Style:                    o.CompactionStyle,
		L0CompactionThreshold:    o.L0CompactionThreshold,
		L0StopWritesThreshold:    o.L0StopWritesThreshold,
		TargetFileSize:           o.TargetFileSize,
		SubcompactionConcurrency: o.SubcompactionConcurrency,
		FifoMaxFiles:             o.FifoMaxFiles,
		FifoMaxBytes:             o.FifoMaxBytes,
	}
}

func (o *Options) BlobOptions() BlobOptions {
	return BlobOptions{ThresholdBytes: o.BlobThresholdBytes, Compression: o.BlobCompression}
}

func (o *Options) WalOptions() WalOptions {
	return WalOptions{Disabled: o.DisableWAL, Dir: o.WALDir}
}

func (o *Options) CacheOptions() CacheOptions {
	return CacheOptions{BlockCacheCapacity: o.BlockCacheCapacity, FileCacheCapacity: o.FileCacheCapacity}
}

// Validate 是 fail-loud 配置校验（未知 merger/comparer、不支持压缩、非法尺寸）。
func (o *Options) Validate() error {
	if TryResolveMerger(o.MergerName) == nil {
		return ErrUnknownMerger
	}
	if TryResolveComparer(o.ComparerName) == nil {
		return ErrUnknownComparer
	}
	if !o.Compression.IsSupported() {
		return ErrUnsupportedCompression
	}
	if !o.BlobCompression.IsSupported() {
		return ErrUnsupportedCompression
	}
	if o.MemtableSizeBytes == 0 || o.BlockSize == 0 || o.TargetFileSize == 0 || o.SubcompactionConcurrency == 0 {
		return ErrInvalidOptions
	}
	return nil
}

// Metrics 是累计计数器；GetMetrics 填实时 gauge。
type Metrics struct {
	MemtableHits      uint64
	MemtableMisses    uint64
	SSTReads          uint64
	FileCacheHits     uint64
	FileCacheMisses   uint64
	BlockCacheHits    uint64
	BlockCacheMisses  uint64
	Flushes           uint64
	Compactions       uint64
	WalBytes          uint64
	LiveSSTFiles      uint64
	LiveMemtableBytes uint64
	KeysWritten       uint64
	KeysRead          uint64
	Ingests           uint64
	Excises           uint64
	RangeDels         uint64
	RangeKeys         uint64
	LogDataBytes      uint64
	WriteConflicts    uint64
	PinnedSnapshots   uint64
	VecIndexScans     uint64
	VecCandidates     uint64
}

// Snapshot 是钉住的读时间戳；用 ReleaseSnapshot 释放。
type Snapshot struct {
	Seq    SequenceNum
	Closed bool
}

// SstableInfo 是 sstables() 返回的单表摘要。
type SstableInfo struct {
	FileNum      uint64
	Level        int
	SizeBytes    uint64
	NumEntries   int
	SmallestUser []byte
	LargestUser  []byte
}

// Deinit 是兼容释放方法（Go 由 GC 回收，无操作）。
func (s *SstableInfo) Deinit() {}

// CheckLevelsStats 是 CheckLevels 的结果计数。
type CheckLevelsStats struct {
	LevelsChecked  int
	FilesChecked   int
	EntriesChecked int
}

// IngestStats 是 ingestWithStats 的结果计数。
type IngestStats struct {
	Files int
	Bytes uint64
}
