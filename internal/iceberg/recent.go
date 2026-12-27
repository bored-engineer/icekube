package icebergstore

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/table"
)

// maxTableAge is how long files are written for a table as it was loaded before. It is well
// within the lifetime of storage credentials that came with it.
const maxTableAge = time.Minute

// recentTable is the latest known state of a table. Its metadata has the checkpoints of all
// clusters and the columns of all versions, so loading it for each cluster that has something
// to write takes longer than writing. Nothing may be committed on the basis of it.
type recentTable struct {
	mu     sync.Mutex
	tbl    *table.Table // nil if unknown
	loaded time.Time    // when loading it began
	forget *time.Timer
}

func (r *recentTable) set(tbl *table.Table, loaded time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tbl != nil && loaded.Before(r.loaded) {
		return
	}
	r.tbl, r.loaded = tbl, loaded
	if r.forget == nil {
		// Tables that are rarely written to should not take up memory.
		r.forget = time.AfterFunc(maxTableAge, r.expire)
	} else {
		r.forget.Reset(maxTableAge)
	}
}

func (r *recentTable) expire() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.loaded) >= maxTableAge {
		r.tbl = nil
	}
}

func (r *recentTable) get() *table.Table {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tbl == nil || time.Since(r.loaded) >= maxTableAge {
		return nil
	}
	return r.tbl
}

// tableFor returns the table to write files with records for. It may be out of date, but has
// all their columns. The commit checks whether the files still fit.
func (s *Store) tableFor(ctx context.Context, ident table.Identifier, records []arrow.RecordBatch) (*table.Table, error) {
	if tbl := s.turnOf(ident).recent.get(); tbl != nil && hasColumns(tbl, records) {
		bound, ok := s.cat.(*boundCatalog)
		if !ok {
			return tbl, nil
		}
		if bound.accepts(tbl) {
			return table.New(ident, tbl.Metadata(), tbl.MetadataLocation(), tbl.FS, bound), nil
		}
	}
	return s.LoadTable(ctx, ident)
}

// hasColumns reports whether tbl has all columns of records. Those that it lacks would be left
// out of the files without an error. IDs are never used again, so those up to the last one of
// the table are known to it.
func hasColumns(tbl *table.Table, records []arrow.RecordBatch) bool {
	for _, rec := range records {
		last, ok := lastFieldID(rec.Schema().Fields())
		if !ok || last > tbl.Metadata().LastColumnID() {
			return false
		}
	}
	return true
}

// lastFieldID returns the highest ID of fields and those within. It fails if one has none.
func lastFieldID(fields []arrow.Field) (last int, ok bool) {
	for _, f := range fields {
		raw, _ := f.Metadata.GetValue(table.ArrowParquetFieldIDKey)
		id, err := strconv.Atoi(raw)
		if err != nil {
			return 0, false
		}
		last = max(last, id)
		if nested, isNested := f.Type.(arrow.NestedType); isNested {
			within := nested.Fields()
			if m, isMap := f.Type.(*arrow.MapType); isMap {
				// Iceberg does not know of the struct around keys and values.
				within = m.Elem().(*arrow.StructType).Fields()
			}
			id, ok := lastFieldID(within)
			if !ok {
				return 0, false
			}
			last = max(last, id)
		}
	}
	return last, true
}

func (s *Store) remember(tbl *table.Table, loaded time.Time) {
	s.turnOf(tbl.Identifier()).recent.set(tbl, loaded)
}
