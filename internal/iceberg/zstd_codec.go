package icebergstore

import (
	"sync"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/zstd"

	"github.com/bored-engineer/icekube/internal/bufpool"
)

// fixedZstdCodec replaces arrow-go's zstdCodec whose EncodeLevel uses a sync.Pool
// of *zstd.Encoder and calls enc.Reset(nil) on every put, allocating a fresh streaming
// encoder state (~1-4 MiB) per column chunk/page that EncodeAll never uses.
// klauspost/compress/zstd's Encoder.EncodeAll is already concurrency-safe with its
// own internal state pool, so one shared *zstd.Encoder per compression level suffices.
type fixedZstdCodec struct {
	compress.Codec
}

var (
	zstdEncodersMu sync.RWMutex
	zstdEncoders   = make(map[zstd.EncoderLevel]*zstd.Encoder)
)

func sharedZstdEncoder(level zstd.EncoderLevel) *zstd.Encoder {
	zstdEncodersMu.RLock()
	enc := zstdEncoders[level]
	zstdEncodersMu.RUnlock()
	if enc != nil {
		return enc
	}
	zstdEncodersMu.Lock()
	defer zstdEncodersMu.Unlock()
	if enc = zstdEncoders[level]; enc != nil {
		return enc
	}
	enc, _ = zstd.NewWriter(nil,
		zstd.WithZeroFrames(true),
		zstd.WithEncoderLevel(level),
		zstd.WithAllLitEntropyCompression(true),
	)
	zstdEncoders[level] = enc
	return enc
}

func (c fixedZstdCodec) Encode(dst, src []byte) []byte {
	return sharedZstdEncoder(zstd.SpeedDefault).EncodeAll(src, dst[:0])
}

func (c fixedZstdCodec) EncodeLevel(dst, src []byte, level int) []byte {
	compressLevel := zstd.SpeedDefault
	if level != compress.DefaultCompressionLevel {
		compressLevel = zstd.EncoderLevelFromZstd(level)
	}
	return sharedZstdEncoder(compressLevel).EncodeAll(src, dst[:0])
}

func (c fixedZstdCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	if ec, ok := c.Codec.(compress.ErrorCodec); ok {
		return ec.DecodeWithError(dst, src)
	}
	return c.Codec.Decode(dst, src), nil
}

func init() {
	// Pool Arrow/Parquet temporary buffers through bufpool instead of GoAllocator
	// to avoid hundreds of MiB of transient allocations and madvise churn per write.
	memory.DefaultAllocator = bufpool.Default
	if base, err := compress.GetCodec(compress.Codecs.Zstd); err == nil {
		compress.RegisterCodec(compress.Codecs.Zstd, fixedZstdCodec{Codec: base})
	}
}
