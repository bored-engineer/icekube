package icebergstore

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
)

type loadCounter struct {
	catalog.Catalog
	loads atomic.Int32
}

func (c *loadCounter) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	c.loads.Add(1)
	return c.Catalog.LoadTable(ctx, ident)
}

func TestFilesAreWrittenForRecentTable(t *testing.T) {
	ident := table.Identifier{"k8s", "p"}
	base := newTestSQLiteStore(t)
	tbl, err := base.EnsureTable(t.Context(), ident, envelopeSchema(), false)
	if err != nil {
		t.Fatal(err)
	}
	cat := &loadCounter{Catalog: base.cat}
	store := NewStore(cat).Bind(tbl)
	tbl0 := tbl
	var prev *Checkpoint
	rv := int64(0)
	// commit appends a row and returns how often that loaded the table.
	commit := func(tbl *table.Table) int32 {
		t.Helper()
		before := cat.loads.Load()
		rv++
		next := Checkpoint{RV: string(rune('0' + rv)), Owner: "me", UpdatedAt: time.Now()}
		rec := envelopeRow(t, tbl0, "u", rv, batch.OpModified, time.Now())
		if tbl != tbl0 {
			extra := array.NewStringBuilder(memory.DefaultAllocator)
			extra.Append("new")
			sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
			if err != nil {
				t.Fatal(err)
			}
			rec = array.NewRecordBatch(sc, append(rec.Columns(), extra.NewArray()), 1)
		}
		if _, err := store.AppendWithCheckpoint(t.Context(), ident, "c", []arrow.RecordBatch{rec}, prev, next); err != nil {
			t.Fatal(err)
		}
		prev = &next
		return cat.loads.Load() - before
	}

	if n := commit(tbl); n != 2 {
		t.Errorf("first commit loaded the table %d times, want 2", n)
	}
	if n := commit(tbl); n != 1 {
		t.Errorf("second commit loaded the table %d times, want 1", n)
	}

	// Another process adds a column. Its values must not get lost.
	wider := envelopeSchema()
	fields := append(wider.Fields(), iceberg.NestedField{ID: 1000, Name: "extra", Type: iceberg.PrimitiveTypes.String})
	evolved, err := NewStore(base.cat).EnsureTable(t.Context(), ident, iceberg.NewSchema(0, fields...), false)
	if err != nil {
		t.Fatal(err)
	}
	if evolved.Schema().NumFields() != wider.NumFields()+1 {
		t.Fatal("the column was not added")
	}
	if n := commit(evolved); n != 2 {
		t.Errorf("commit with a new column loaded the table %d times, want 2", n)
	}

	latest, err := base.LoadTable(t.Context(), ident)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := latest.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("extra"), "new"))).ToArrowTable(t.Context()); err != nil || rows.NumRows() != 1 {
		t.Errorf("the new column was not written (%v)", err)
	}

	recent := &store.turnOf(ident).recent
	recent.mu.Lock()
	recent.loaded = recent.loaded.Add(-maxTableAge)
	recent.mu.Unlock()
	if n := commit(evolved); n != 2 {
		t.Errorf("commit after a while loaded the table %d times, want 2", n)
	}
	recent.expire()
	if recent.get() == nil {
		t.Error("a table that was just loaded expired")
	}
	recent.mu.Lock()
	recent.loaded = recent.loaded.Add(-maxTableAge)
	recent.mu.Unlock()
	if recent.expire(); recent.tbl != nil {
		t.Error("an old table is kept in memory")
	}
}

// A table that was dropped and created again must not get files of the old one.
func TestRecentTableOfOtherIncarnation(t *testing.T) {
	ident := table.Identifier{"k8s", "p"}
	base := newTestSQLiteStore(t)
	old, err := base.EnsureTable(t.Context(), ident, envelopeSchema(), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.LoadTable(t.Context(), ident); err != nil {
		t.Fatal(err)
	}
	if err := base.cat.DropTable(t.Context(), ident); err != nil {
		t.Fatal(err)
	}
	created, err := base.cat.CreateTable(t.Context(), ident, envelopeSchema())
	if err != nil {
		t.Fatal(err)
	}
	if base.turnOf(ident).recent.get().Metadata().TableUUID() != old.Metadata().TableUUID() {
		t.Fatal("the old table is not remembered")
	}
	got, err := base.Bind(created).tableFor(t.Context(), ident, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Metadata().TableUUID() != created.Metadata().TableUUID() {
		t.Error("got the table that was dropped")
	}
	if _, err := base.Bind(old).tableFor(t.Context(), ident, nil); err == nil {
		t.Error("the dropped table was accepted once the new one was loaded")
	}
}

func TestLastFieldID(t *testing.T) {
	text := iceberg.PrimitiveTypes.String
	sc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "text", Type: text},
		iceberg.NestedField{ID: 2, Name: "list", Type: &iceberg.ListType{ElementID: 3, Element: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 4, Name: "labels", Type: &iceberg.MapType{KeyID: 5, KeyType: text, ValueID: 9, ValueType: text}},
		}}}},
		iceberg.NestedField{ID: 6, Name: "last", Type: text},
	), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if last, ok := lastFieldID(sc.Fields()); last != 9 || !ok {
		t.Errorf("got %d, %t, want 9", last, ok)
	}
	if _, ok := lastFieldID([]arrow.Field{{Name: "x", Type: arrow.BinaryTypes.String}}); ok {
		t.Error("a field without an ID was accepted")
	}
}
