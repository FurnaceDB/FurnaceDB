// merger.go 对应 Zig: src/kv/merger.zig
package kv

// Merger 是合并运算符：把一条 merge 链折叠为可见值。
// base == nil 表示链上没有 SET 基值；merges 按 newest-first 传入。
// 返回 (nil,nil) 表示该键当前不可见。实现必须确定性。
type Merger struct {
	Name     string
	Assemble func(base []byte, mergesNewestFirst [][]byte) ([]byte, error)
}

func appendComma(base []byte, merges [][]byte) ([]byte, error) {
	if base != nil {
		if len(merges) == 0 {
			out := make([]byte, len(base))
			copy(out, base)
			return out, nil
		}
		total := len(base)
		for _, p := range merges {
			total += 1 + len(p)
		}
		out := make([]byte, 0, total)
		out = append(out, base...)
		for i := len(merges) - 1; i >= 0; i-- {
			out = append(out, ',')
			out = append(out, merges[i]...)
		}
		return out, nil
	}
	if len(merges) == 0 {
		return nil, nil
	}
	total := 0
	for i, p := range merges {
		total += len(p)
		if i+1 < len(merges) {
			total++
		}
	}
	out := make([]byte, 0, total)
	for i := len(merges) - 1; i >= 0; i-- {
		out = append(out, merges[i]...)
		if i > 0 {
			out = append(out, ',')
		}
	}
	return out, nil
}

func appendSemicolon(base []byte, merges [][]byte) ([]byte, error) {
	out, err := appendComma(base, merges)
	if err != nil || out == nil {
		return out, err
	}
	for i := range out {
		if out[i] == ',' {
			out[i] = ';'
		}
	}
	return out, nil
}

// DefaultMerger 是默认逗号追加合并符 (`base,m1,m2`)。
var DefaultMerger = &Merger{Name: "furnace.DefaultAppend", Assemble: appendComma}

// SemicolonMerger 是分号分隔的示例/测试合并符。
var SemicolonMerger = &Merger{Name: "test.SemicolonAppend", Assemble: appendSemicolon}

// ResolveMerger 按名称解析合并符；未知名称 fail-open 到默认。
func ResolveMerger(name string) *Merger {
	if m := TryResolveMerger(name); m != nil {
		return m
	}
	return DefaultMerger
}

// TryResolveMerger 严格按名称查找，未知返回 nil。
func TryResolveMerger(name string) *Merger {
	switch name {
	case SemicolonMerger.Name:
		return SemicolonMerger
	case DefaultMerger.Name:
		return DefaultMerger
	default:
		return nil
	}
}

// AssembleDefault 用默认合并符折叠一条 merge 链（merges 为 newest-first）。
func AssembleDefault(base []byte, mergesNewestFirst [][]byte) ([]byte, error) {
	return DefaultMerger.Assemble(base, mergesNewestFirst)
}
