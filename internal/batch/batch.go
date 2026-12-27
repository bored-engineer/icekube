package batch

import (
	"math"
	"strconv"
)

const (
	OpList     = "LIST"
	OpAdded    = "ADDED"
	OpModified = "MODIFIED"
	OpDeleted  = "DELETED"
	// OpSnapshot marks the rows describing every live object at the start of a day.
	OpSnapshot = "SNAPSHOT"

	ContentTypeProtobuf = "application/vnd.kubernetes.protobuf"
	ContentTypeJSON     = "application/json"
)

// Event represents a single raw Kubernetes List or Watch event ready to be
// buffered and encoded into Arrow/Parquet.
type Event struct {
	UID             string
	ResourceVersion string
	Op              string
	Synthetic       bool
	ContentType     string
	Raw             []byte
}

// ParseRV parses a Kubernetes resourceVersion string (etcd modRevision) into
// an int64. Returns 0 for tokens without a positive numeric revision.
func ParseRV(rv string) int64 {
	if rv == "" {
		return 0
	}
	n, err := strconv.ParseInt(rv, 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// OrderedRV returns the storage key for a numeric revision, or zero when
// the token (including its epoch offset) requires timestamp ordering.
func OrderedRV(token string, offset int64) int64 {
	n := ParseRV(token)
	if n == 0 || n > math.MaxInt64-offset {
		return 0
	}
	return n + offset
}

// Buffer accumulates Events for a single (cluster, GVK) stream before flushing
// to Iceberg. When coalesce is true, multiple events for the same UID within a
// single micro-batch are collapsed to the latest state.
type Buffer struct {
	coalesce bool
	maxBytes int64

	events []Event
	byUID  map[string]int
	bytes  int64
	lastRV string
	opaque bool
}

// NewBuffer creates a new micro-batch Buffer.
func NewBuffer(coalesce bool, maxBytes int64) *Buffer {
	b := &Buffer{
		coalesce: coalesce,
		maxBytes: maxBytes,
	}
	if coalesce {
		b.byUID = make(map[string]int)
	}
	return b
}

// Add inserts an event into the buffer, coalescing by UID if enabled.
func (b *Buffer) Add(ev Event) {
	b.SetBookmarkRV(ev.ResourceVersion)

	if b.coalesce && ev.UID != "" {
		if idx, exists := b.byUID[ev.UID]; exists {
			old := &b.events[idx]
			b.bytes -= int64(len(old.Raw))
			b.bytes += int64(len(ev.Raw))
			// If an object was ADDED and then DELETED in the same batch, preserve DELETED.
			// Otherwise, keep the newest event payload and op.
			*old = ev
			return
		}
		b.byUID[ev.UID] = len(b.events)
	}

	b.events = append(b.events, ev)
	b.bytes += int64(len(ev.Raw))
}

// SetBookmarkRV advances the latest observed resourceVersion without adding a row.
func (b *Buffer) SetBookmarkRV(rv string) {
	if rv != "" {
		b.lastRV = rv
		b.opaque = b.opaque || ParseRV(rv) == 0
	}
}

// Opaque survives coalescing, bookmarks and drains.
func (b *Buffer) Opaque() bool { return b.opaque }

// ShouldFlush reports whether the buffered byte size has reached maxBytes.
func (b *Buffer) ShouldFlush() bool {
	return b.maxBytes > 0 && b.bytes >= b.maxBytes
}

// Len returns the number of buffered events.
func (b *Buffer) Len() int { return len(b.events) }

// Bytes returns the approximate raw payload byte size currently buffered.
func (b *Buffer) Bytes() int64 { return b.bytes }

// LastRV returns the most recent resourceVersion seen (event or bookmark).
func (b *Buffer) LastRV() string { return b.lastRV }

// Drain returns all buffered events and resets the buffer for the next batch.
func (b *Buffer) Drain() []Event {
	if len(b.events) == 0 {
		return nil
	}
	// Hand over the slice: keeping it would pin the payloads until overwritten.
	out := b.events
	b.events = nil
	b.bytes = 0
	if b.byUID != nil {
		clear(b.byUID)
	}
	return out
}
