// events.go 对应 Zig: src/kv/events.zig
package kv

// FlushInfo 是 flush 开始/结束事件参数。
type FlushInfo struct {
	FileNum    uint64
	NumEntries int
	SizeBytes  int
}

// CompactionInfo 是压缩开始/结束事件参数。
type CompactionInfo struct {
	LevelFrom   int
	LevelTo     int
	NumInputs   int
	NumOutputs  int
	InputBytes  uint64
	OutputBytes uint64
}

// WalInfo 是 WAL 创建事件参数。
type WalInfo struct {
	FileNum uint64
	Bytes   int
}

// EventListener 是 flush/compaction/WAL/manifest 回调集合；零值全部 noop。
type EventListener struct {
	OnFlushBegin      func(info *FlushInfo)
	OnFlushEnd        func(info *FlushInfo)
	OnCompactionBegin func(info *CompactionInfo)
	OnCompactionEnd   func(info *CompactionInfo)
	OnWalCreated      func(info *WalInfo)
	OnManifestCreated func(nextFile uint64)
}

// FlushBegin 触发 flush 开始钩子。
func (l *EventListener) FlushBegin(info *FlushInfo) {
	if l.OnFlushBegin != nil {
		l.OnFlushBegin(info)
	}
}

// FlushEnd 触发 flush 结束钩子。
func (l *EventListener) FlushEnd(info *FlushInfo) {
	if l.OnFlushEnd != nil {
		l.OnFlushEnd(info)
	}
}

// CompactionBegin 触发压缩开始钩子。
func (l *EventListener) CompactionBegin(info *CompactionInfo) {
	if l.OnCompactionBegin != nil {
		l.OnCompactionBegin(info)
	}
}

// CompactionEnd 触发压缩结束钩子。
func (l *EventListener) CompactionEnd(info *CompactionInfo) {
	if l.OnCompactionEnd != nil {
		l.OnCompactionEnd(info)
	}
}
