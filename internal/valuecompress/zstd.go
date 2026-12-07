package valuecompress

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

// One lazy writer per setting, shared by value packets and the TSDB. EncodeAll
// supports concurrent calls. A program using one setting creates one writer.
var standardZstd = sync.OnceValue(func() *zstd.Encoder { return newZstdEncoder(false) })
var literalZstd = sync.OnceValue(func() *zstd.Encoder { return newZstdEncoder(true) })

func newZstdEncoder(compressLiterals bool) *zstd.Encoder {
	encoder, err := zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(1<<20),
		zstd.WithLowerEncoderMem(true),
		zstd.WithZeroFrames(true),
		zstd.WithAllLitEntropyCompression(compressLiterals),
	)
	if err != nil {
		panic(err)
	}
	return encoder
}

// AppendZstdFrame appends a standard frame. With compressLiterals enabled,
// skewed bytes can use Huffman coding even when substring matches are scarce.
// This is the frame-only entry point for callers that own the outer framing.
// Use separate backing storage for src and dst.
func AppendZstdFrame(dst, src []byte, compressLiterals bool) []byte {
	if compressLiterals {
		return literalZstd().EncodeAll(src, dst)
	}
	return standardZstd().EncodeAll(src, dst)
}
