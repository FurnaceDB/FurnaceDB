// Package vec implements FurnaceDB's canonical vector codec, distance
// metrics, scalar quantization (SQ8), and the pure IVF vector-index layout,
// training, and assignment logic.
//
// Every stored vector, query literal, and index payload uses the canonical
// byte layout: dims u16 little-endian followed by dims float32 values in
// little-endian order. All operations are deterministic and use only the Go
// standard library.
//
// 对应 Zig: src/vec/vec_codec.zig, src/vec/vec_index.zig
package vec
