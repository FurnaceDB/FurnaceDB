package kv

import "errors"

// Sentinel errors shared across the storage engine. Callers use errors.Is.
var (
	// ErrNotFound 表示键在请求的快照下不存在（Get/GetAt 返回）。
	ErrNotFound = errors.New("furnacedb: not found")

	// ErrCorruption 表示磁盘/块数据损坏、校验失败或格式非法。
	ErrCorruption = errors.New("furnacedb: corruption")

	// ErrUnsupportedCompression 表示压缩类型未知，或 zstd 在运行环境不可用。
	ErrUnsupportedCompression = errors.New("furnacedb: unsupported compression")

	// ErrInvalidOptions 表示 Options 校验失败。
	ErrInvalidOptions = errors.New("furnacedb: invalid options")

	// ErrReadOnly 表示只读句柄拒绝了写操作。
	ErrReadOnly = errors.New("furnacedb: read-only")

	// ErrClosed 表示数据库句柄已经关闭。
	ErrClosed = errors.New("furnacedb: closed")

	// ErrTooLarge 表示解压声明的输出超过安全上限。
	ErrTooLarge = errors.New("furnacedb: too large")

	// ErrTruncated 表示 varint 在缓冲区末尾被截断。
	ErrTruncated = errors.New("furnacedb: truncated")

	// ErrOverflow 表示 varint 编码溢出 u64 或超过最大字节数。
	ErrOverflow = errors.New("furnacedb: varint overflow")

	// ErrCompressionFailed 表示底层压缩库报告失败。
	ErrCompressionFailed = errors.New("furnacedb: compression failed")

	// ErrBadLimit 表示分页扫描 limit == 0。
	ErrBadLimit = errors.New("furnacedb: bad limit")

	// ErrLockConflict 表示行锁被另一个活跃事务持有（NOWAIT 冲突）。
	ErrLockConflict = errors.New("furnacedb: lock conflict")

	// ErrUniqueConflict 表示唯一索引前缀正被其他待提交事务占用。
	ErrUniqueConflict = errors.New("furnacedb: unique pending conflict")

	// ErrTxnClosed 表示事务已提交或回滚。
	ErrTxnClosed = errors.New("furnacedb: transaction closed")

	// ErrUnsupported 表示当前路径不支持该操作（例如未索引 batch 迭代）。
	ErrUnsupported = errors.New("furnacedb: unsupported")

	// ErrUnknownMerger / ErrUnknownComparer 表示 Options 校验发现未知名称。
	ErrUnknownMerger   = errors.New("furnacedb: unknown merger")
	ErrUnknownComparer = errors.New("furnacedb: unknown comparer")

	// ErrEmptyRange 表示 range op 的 [start,end) 为空。
	ErrEmptyRange = errors.New("furnacedb: empty range")
	// ErrTxnConflict 表示原子事务提交时点/范围/读依赖/表栅栏/schema 冲突。
	ErrTxnConflict = errors.New("furnacedb: transaction conflict")
)

// ErrRBInvariant 表示红黑树内部不变量校验失败（测试/诊断用）。
var ErrRBInvariant = errors.New("furnacedb: rbtree invariant")

// ErrInvalidOrder 表示建表/写入时内部键未按序到达（调用方 bug）。
var ErrInvalidOrder = errors.New("furnacedb: invalid key order")

// ErrNotIndexed 表示对非 indexed batch 调用 Iter/GetInBatch 等读操作。
var ErrNotIndexed = errors.New("furnacedb: batch not indexed")
