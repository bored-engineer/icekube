package bufpool

import (
	"bytes"
	"testing"
	"unsafe"
)

func TestBuffersAreZeroedAndAligned(t *testing.T) {
	a := Poisoned()
	for _, size := range []int{0, 1, 63, 64, 511, 512, 513, 1023, 1024, 1025, 100_000, 1 << 20, 1<<26 + 1} {
		for range 3 { // the later ones may be reused
			b := a.Allocate(size)
			if len(b) != size || !bytes.Equal(b, make([]byte, size)) {
				t.Fatalf("Allocate(%d) returned %d bytes, or not only zeros", size, len(b))
			}
			if size > 0 && uintptr(unsafe.Pointer(&b[0]))%64 != 0 {
				t.Errorf("Allocate(%d) is not aligned", size)
			}
			a.Free(b)
			if size > 0 && b[0] != 0xDB {
				t.Errorf("a freed buffer of %d bytes was not overwritten", size)
			}
		}
	}
}

func TestReallocateKeepsContent(t *testing.T) {
	a := Poisoned()
	for range 3 {
		b := a.Allocate(3)
		copy(b, "abc")
		for _, size := range []int{70, 600, 1500, 1200, 2048, 5000, 300_000} {
			before := len(b)
			b = a.Reallocate(size, b)
			if len(b) != size || string(b[:3]) != "abc" || !bytes.Equal(b[3:], make([]byte, size-3)) {
				t.Fatalf("Reallocate to %d from %d changed the content", size, before)
			}
		}
		// What was cut off must not come back.
		for i := range b {
			b[i] = 1
		}
		b = a.Reallocate(300_000, a.Reallocate(10, b))
		if !bytes.Equal(b[10:], make([]byte, len(b)-10)) {
			t.Fatal("Reallocate returned old content")
		}
		a.Free(b)
	}
}

func TestFreeIgnoresForeignSizes(t *testing.T) {
	a := new(Allocator)
	a.Free(nil)
	a.Free(make([]byte, 1000, 1500))
	if b := a.Allocate(1500); cap(b) != 2048 {
		t.Errorf("got a buffer of %d bytes", cap(b))
	}
}
