// Package bufpool reuses the memory of Arrow buffers. Encoding a full list otherwise allocates
// several times its size, all of it garbage moments later.
package bufpool

import (
	"math/bits"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Only sizes for which it is worth it. Buffers are powers of two, which Go aligns to at least
// the 64 bytes that Arrow recommends.
const (
	minBits = 10 // 1 KiB
	maxBits = 26 // 64 MiB
)

// Allocator is a memory.Allocator whose freed buffers are used again, unless the garbage
// collector gets to them first. As with memory allocated in C, a buffer must not be accessed
// after it was released. Those that are never released are garbage collected.
//
// Whatever still points into a released buffer sees the data of other rows. iceberg-go did so
// for the names of clusters in manifests (apache/iceberg-go#3021), which hid their rows. Tests
// therefore use Poisoned.
type Allocator struct {
	pools [maxBits + 1]sync.Pool // of *byte, by the logarithm of the size
	freed func([]byte)           // for tests
}

// Default is shared by the whole process.
var Default = new(Allocator)

var _ memory.Allocator = (*Allocator)(nil)

func (a *Allocator) Allocate(size int) []byte {
	b, reused := a.get(size)
	if reused {
		clear(b)
	}
	return b
}

func (a *Allocator) get(size int) (b []byte, reused bool) {
	if size > 1<<maxBits {
		return make([]byte, size), false
	}
	if size <= 1<<(minBits-1) {
		return make([]byte, size, (size+63)&^63), false
	}
	class := max(bits.Len(uint(size-1)), minBits)
	if p, _ := a.pools[class].Get().(*byte); p != nil {
		return unsafe.Slice(p, 1<<class)[:size], true
	}
	return make([]byte, size, 1<<class), false
}

func (a *Allocator) Reallocate(size int, b []byte) []byte {
	if size <= cap(b) {
		grown := b[:size]
		if size > len(b) {
			clear(grown[len(b):])
		}
		return grown
	}
	grown, reused := a.get(size)
	n := copy(grown, b)
	if reused {
		clear(grown[n:])
	}
	a.Free(b)
	return grown
}

func (a *Allocator) Free(b []byte) {
	size := cap(b)
	b = b[:size]
	if a.freed != nil {
		a.freed(b)
	}
	if size < 1<<minBits || size > 1<<maxBits || size&(size-1) != 0 {
		return
	}
	a.pools[bits.Len(uint(size-1))].Put(unsafe.SliceData(b))
}

// Poisoned returns an Allocator that overwrites all buffers when they are freed, also those too
// small to be used again, so that tests notice if they are still in use.
func Poisoned() *Allocator {
	return &Allocator{freed: func(b []byte) {
		for i := range b {
			b[i] = 0xDB
		}
	}}
}
