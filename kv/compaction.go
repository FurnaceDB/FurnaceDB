// compaction.go 对应 Zig: src/kv/compaction.zig
package kv

// Entry 是一条压缩条目（内部键 + 值）。
type Entry struct {
	Enc []byte
	Val []byte
}

// CompactEntry 是 Entry 的别名（对应 Zig db.zig 的 CompactEntry 别名）。
type CompactEntry = Entry

// BuiltFile 是一张建好的 SST 镜像与其边界元数据。
type BuiltFile struct {
	Bytes    []byte
	Smallest []byte
	Largest  []byte
	Sseq     SequenceNum
	Lseq     SequenceNum
}

// Deinit 兼容释放（Go GC）。
func (f *BuiltFile) Deinit() {}

// BuildOptions 是建表滚动参数。
type BuildOptions struct {
	BlockSize      int
	Compression    Compression
	ZstdLevel      int32
	TargetFileSize int
}

func (o BuildOptions) toBuilderOptions() (int, int) {
	// Leave 0 raw: zstdEncodeLevel clamps [1,22] consistently with flushes.
	return o.BlockSize, int(o.ZstdLevel)
}

// EmitFunc 接收一个刚滚满的 SST 文件（调用方拥有切片；返回 error 中止）。
type EmitFunc func(file BuiltFile) error

// FileRoller 是增量 SST 输出流水线：每次只打开一个 TableBuilder，
// 凑满 target_file_size 就 finish 并回调，内存不随总输出增长。
type FileRoller struct {
	opts        BuildOptions
	emit        EmitFunc
	builder     *TableBuilder
	curSize     int
	firstInFile bool
	fileSmall   []byte
	fileLarge   []byte
	fileSseq    SequenceNum
	fileLseq    SequenceNum
}

// NewFileRoller 创建滚动输出器。
func NewFileRoller(opts BuildOptions, emit EmitFunc) *FileRoller {
	return &FileRoller{opts: opts, emit: emit, firstInFile: true, fileSseq: MaxSequenceNum}
}

// Deinit 兼容释放（Go GC）。
func (r *FileRoller) Deinit() {}

func (r *FileRoller) rollFile() error {
	if r.builder == nil {
		return nil
	}
	fb, err := r.builder.Finish()
	if err != nil {
		return err
	}
	r.builder = nil
	built := BuiltFile{
		Bytes:    fb,
		Smallest: r.fileSmall,
		Largest:  r.fileLarge,
		Sseq:     r.fileSseq,
		Lseq:     r.fileLseq,
	}
	r.fileSmall = nil
	r.fileLarge = nil
	r.curSize = 0
	r.firstInFile = true
	r.fileSseq = MaxSequenceNum
	r.fileLseq = 0
	if r.emit != nil {
		return r.emit(built)
	}
	return nil
}

// Add 追加一条条目（内部键序），达到大小阈值时滚动回调。
func (r *FileRoller) Add(encKey, value []byte) error {
	if r.builder == nil {
		bs, lvl := r.opts.toBuilderOptions()
		r.builder = NewTableBuilderWithLevel(bs, r.opts.Compression, lvl)
	}
	if err := r.builder.Add(encKey, value); err != nil {
		return err
	}
	r.curSize += len(encKey) + len(value)
	d, err := DecodeInternalKeyBorrowed(encKey)
	if err != nil {
		return ErrCorruption
	}
	if r.firstInFile {
		r.fileSmall = append([]byte(nil), encKey...)
		r.fileSseq = d.Seq
		r.firstInFile = false
	}
	r.fileLarge = append(r.fileLarge[:0], encKey...)
	if d.Seq < r.fileSseq {
		r.fileSseq = d.Seq
	}
	if d.Seq > r.fileLseq {
		r.fileLseq = d.Seq
	}
	if r.opts.TargetFileSize <= 0 || r.curSize >= r.opts.TargetFileSize {
		return r.rollFile()
	}
	return nil
}

// Finish 刷出最后一张未满的文件（若有条目）。
func (r *FileRoller) Finish() error {
	if !r.firstInFile {
		return r.rollFile()
	}
	return nil
}

// BuildChunkFiles 把 kept 索引指向的条目构建为大小滚动的 SST 镜像列表。
func BuildChunkFiles(opts BuildOptions, owned []Entry, kept []int) ([]BuiltFile, error) {
	if len(kept) == 0 {
		return nil, nil
	}
	var out []BuiltFile
	roller := NewFileRoller(opts, func(f BuiltFile) error {
		out = append(out, f)
		return nil
	})
	for _, idx := range kept {
		e := owned[idx]
		if err := roller.Add(e.Enc, e.Val); err != nil {
			return nil, err
		}
	}
	if err := roller.Finish(); err != nil {
		return nil, err
	}
	return out, nil
}

// ChunkBounds 把已排序幸存者索引切成 <= parts 个连续块，切点向前吸附到
// user 边界（不让同一 user 组跨块）。返回以 0 开头、kept.len 结尾的偏移表。
func ChunkBounds(owned []Entry, kept []int, parts int) []int {
	bounds := []int{0}
	want := parts
	if want > len(kept) {
		want = len(kept)
	}
	if want < 1 {
		want = 1
	}
	for c := 1; c < want; c++ {
		pos := (len(kept) * c) / want
		for pos < len(kept) {
			cur, err1 := DecodeInternalKeyBorrowed(owned[kept[pos]].Enc)
			prev, err2 := DecodeInternalKeyBorrowed(owned[kept[pos-1]].Enc)
			if err1 == nil && err2 == nil && string(cur.UserKey) != string(prev.UserKey) {
				break
			}
			if err1 != nil || err2 != nil {
				break
			}
			pos++
		}
		if pos < len(kept) {
			bounds = append(bounds, pos)
		}
	}
	return append(bounds, len(kept))
}

// GcGroupWithSnap 对一组 user key 版本链做 snapshot 感知 GC，把保留索引追加到 keptIdx。
func GcGroupWithSnap(owned []Entry, keptIdx *[]int, i, j int, oldest SequenceNum) error {
	return gcGroupWithSnapFree(owned, keptIdx, i, j, oldest)
}

// GcGroupNoSnaps 对一组版本链做无快照 GC。
func GcGroupNoSnaps(owned []Entry, keptIdx *[]int, i, j int) error {
	t := i
	for t < j {
		d, err := DecodeInternalKeyBorrowed(owned[t].Enc)
		if err != nil {
			return ErrCorruption
		}
		switch d.Kind {
		case KindMerge:
			t++
			continue
		case KindSet, KindDel, KindSingleDel, KindDeleteSized:
		default:
			t++
			continue
		}
		break
	}
	if t >= j {
		for k := i; k < j; k++ {
			*keptIdx = append(*keptIdx, k)
		}
	} else {
		d, err := DecodeInternalKeyBorrowed(owned[t].Enc)
		if err != nil {
			return ErrCorruption
		}
		if d.Kind == KindDel || d.Kind == KindSingleDel || d.Kind == KindDeleteSized {
			*keptIdx = append(*keptIdx, t)
		} else {
			for k := i; k <= t; k++ {
				*keptIdx = append(*keptIdx, k)
			}
		}
	}
	return nil
}

// GcGroupWithSnapFree 是 snapshot 感知组 GC 的实现（对应 Zig 同名函数）。
func gcGroupWithSnapFree(owned []Entry, keptIdx *[]int, i, j int, oldest SequenceNum) error {
	k := i
	for k < j {
		d, err := DecodeInternalKeyBorrowed(owned[k].Enc)
		if err != nil {
			return ErrCorruption
		}
		if d.Seq <= oldest {
			break
		}
		k++
	}
	for t := i; t < k; t++ {
		*keptIdx = append(*keptIdx, t)
	}
	t := k
	for t < j {
		d, err := DecodeInternalKeyBorrowed(owned[t].Enc)
		if err != nil {
			return ErrCorruption
		}
		switch d.Kind {
		case KindMerge:
			t++
			continue
		case KindSet, KindDel, KindSingleDel, KindDeleteSized:
		default:
			t++
			continue
		}
		break
	}
	if t >= j {
		for x := k; x < j; x++ {
			*keptIdx = append(*keptIdx, x)
		}
	} else {
		d, err := DecodeInternalKeyBorrowed(owned[t].Enc)
		if err != nil {
			return ErrCorruption
		}
		if d.Kind == KindDel || d.Kind == KindSingleDel || d.Kind == KindDeleteSized {
			*keptIdx = append(*keptIdx, t)
		} else {
			for x := k; x <= t; x++ {
				*keptIdx = append(*keptIdx, x)
			}
		}
	}
	return nil
}
