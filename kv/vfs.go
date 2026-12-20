// vfs.go 对应 Zig: src/kv/vfs.zig（VFS 抽象：磁盘 + 内存文件系统）
package kv

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// VFSKind 是文件系统类型。
type VFSKind int

const (
	VFSDisk VFSKind = iota
	VFSMem
)

// MemFS 是内存文件系统（测试用）。
type MemFS struct {
	Files map[string][]byte
	Dirs  map[string]struct{}
}

// NewMemFS 创建空内存文件系统。
func NewMemFS() *MemFS {
	return &MemFS{Files: make(map[string][]byte), Dirs: make(map[string]struct{})}
}

// Deinit 兼容释放（Go GC）。
func (m *MemFS) Deinit() {}

// MkdirAll 记录目录。
func (m *MemFS) MkdirAll(path string) error {
	m.Dirs[path] = struct{}{}
	return nil
}

// WriteFile 创建或替换文件内容。
func (m *MemFS) WriteFile(path string, data []byte) error {
	m.Files[path] = cloneBytesPresent(data)
	return nil
}

// ReadFile 返回文件内容拷贝；不存在返回 os.ErrNotExist。
func (m *MemFS) ReadFile(path string) ([]byte, error) {
	v, ok := m.Files[path]
	if !ok {
		return nil, os.ErrNotExist
	}
	return cloneBytesPresent(v), nil
}

// DeleteFile 删除一个文件。
func (m *MemFS) DeleteFile(path string) error {
	if _, ok := m.Files[path]; !ok {
		return os.ErrNotExist
	}
	delete(m.Files, path)
	return nil
}

// Exists 返回文件是否存在。
func (m *MemFS) Exists(path string) bool {
	_, ok := m.Files[path]
	return ok
}

// VFS 是统一文件系统句柄。
type VFS struct {
	Kind  VFSKind
	MemFS *MemFS
}

// DiskVFS 返回磁盘文件系统。
func DiskVFS() *VFS { return &VFS{Kind: VFSDisk} }

// MemVFS 返回内存文件系统包装。
func MemVFS(fs *MemFS) *VFS { return &VFS{Kind: VFSMem, MemFS: fs} }

func (v *VFS) MkdirAll(path string) error {
	if v.Kind == VFSMem {
		return v.MemFS.MkdirAll(path)
	}
	return os.MkdirAll(path, 0o777)
}

func (v *VFS) WriteFile(path string, data []byte) error {
	if v.Kind == VFSMem {
		return v.MemFS.WriteFile(path, data)
	}
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		_ = os.MkdirAll(dir, 0o777)
	}
	return os.WriteFile(path, data, 0o666)
}

func (v *VFS) ReadFile(path string) ([]byte, error) {
	if v.Kind == VFSMem {
		return v.MemFS.ReadFile(path)
	}
	return os.ReadFile(path)
}

func (v *VFS) DeleteFile(path string) error {
	if v.Kind == VFSMem {
		return v.MemFS.DeleteFile(path)
	}
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return err
	}
	return err
}

func (v *VFS) DeleteTree(path string) error {
	if v.Kind == VFSMem {
		for k := range v.MemFS.Files {
			if k == path || strings.HasPrefix(k, path+"/") {
				delete(v.MemFS.Files, k)
			}
		}
		for k := range v.MemFS.Dirs {
			if k == path || strings.HasPrefix(k, path+"/") {
				delete(v.MemFS.Dirs, k)
			}
		}
		return nil
	}
	return os.RemoveAll(path)
}
