package compactor

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

// Both compacted files and new snapshots must be sorted by namespace, name and UID,
// with the rows of each object together.
func TestSortOrder(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	tbl, err := f.cat.LoadTable(ctx, f.ident)
	if err != nil {
		t.Fatal(err)
	}
	str := iceberg.PrimitiveTypes.String
	fields := append(tbl.Schema().Fields(), iceberg.NestedField{ID: 100, Name: "metadata", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
		{ID: 101, Name: "name", Type: str}, {ID: 102, Name: "namespace", Type: str},
	}}})
	if tbl, err = f.store.EnsureTable(ctx, f.ident, iceberg.NewSchema(0, fields...), true); err != nil {
		t.Fatal(err)
	}
	if f.enc, err = encoder.NewBatchEncoder(tbl.Schema(), nil); err != nil {
		t.Fatal(err)
	}
	rv := 0
	add := func(ts time.Time, ns, name, uid string) {
		t.Helper()
		rv++
		ev := batch.Event{UID: uid, ResourceVersion: fmt.Sprint(rv), Op: batch.OpModified, ContentType: batch.ContentTypeJSON}
		if name == "" {
			ev.Op = batch.OpDeleted // an inferred tombstone has no metadata
		} else {
			ev.Raw = fmt.Appendf(nil, `{"metadata":{"name":%q,"namespace":%q}}`, name, ns)
		}
		rec, err := f.enc.Encode("a", ts, []batch.Event{ev})
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Release()
		if _, err := f.store.AppendWithCheckpoint(ctx, f.ident, "a", []arrow.RecordBatch{rec}, f.checkpoint("a"), icebergstore.Checkpoint{RV: ev.ResourceVersion, Owner: "o"}); err != nil {
			t.Fatal(err)
		}
	}
	add(dec(9, 1), "ns-b", "web-1", "u1")
	add(dec(9, 2), "ns-a", "web-2", "u2")
	add(dec(9, 3), "ns-a", "web-1", "u9")
	add(dec(9, 4), "ns-a", "web-1", "u3") // reuses the name
	add(dec(9, 5), "ns-c", "gone", "u4")
	add(dec(9, 6), "", "", "u4")
	add(dec(10, 1), "ns-b", "web-1", "u1")
	add(dec(10, 2), "ns-a", "web-1", "u9")

	day := func(d int) []string {
		t.Helper()
		tbl, err := f.cat.LoadTable(ctx, f.ident)
		if err != nil {
			t.Fatal(err)
		}
		scan := tbl.Scan(table.WithRowFilter(timeRange(dec(d, 0).UnixMicro(), dec(d+1, 0).UnixMicro())))
		if tasks, err := scan.PlanFiles(ctx); err != nil || len(tasks) != 1 {
			t.Fatalf("day %d has %d files, err=%v; want 1", d, len(tasks), err)
		}
		at, err := scan.ToArrowTable(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer at.Release()
		n := int(at.NumRows())
		uids := extractStringCol(at.Column(at.Schema().FieldIndices(schema.ColUID)[0]), n)
		ops := extractStringCol(at.Column(at.Schema().FieldIndices(schema.ColOp)[0]), n)
		out := make([]string, n)
		for i := range out {
			out[i] = uids[i] + " " + ops[i]
		}
		return out
	}
	f.daily(dec(11, 2))
	assertRows(t, day(9), []string{"u4 DELETED", "u3 MODIFIED", "u9 MODIFIED", "u2 MODIFIED", "u1 MODIFIED", "u4 MODIFIED"})
	assertRows(t, day(10), []string{"u3 SNAPSHOT", "u9 SNAPSHOT", "u9 MODIFIED", "u2 SNAPSHOT", "u1 SNAPSHOT", "u1 MODIFIED"})
	assertRows(t, day(11), []string{"u3 SNAPSHOT", "u9 SNAPSHOT", "u2 SNAPSHOT", "u1 SNAPSHOT"})
}
