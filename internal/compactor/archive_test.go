package compactor

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

func TestCompactTableWithDailyArchive(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cat, err := catalog.Load(ctx, "archive_test", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db"),
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	store := icebergstore.NewStore(cat)
	ident := table.Identifier{"k8s", "core_pods"}

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	tbl, err := store.EnsureTable(ctx, ident, iceSchema, true)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	enc, err := encoder.NewBatchEncoder(tbl.Schema(), nil)
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}

	now := time.Date(2026, 12, 17, 18, 0, 0, 0, time.UTC) // retention cutoff: Nov 17
	day1 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 11, 16, 14, 0, 0, 0, time.UTC)
	day2Start := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	today := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	appendEvents := func(ts time.Time, rv string, prev *icebergstore.Checkpoint, evs []batch.Event) *icebergstore.Checkpoint {
		rec, err := enc.Encode("cluster-a", ts, evs)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		defer rec.Release()
		cp := icebergstore.Checkpoint{RV: rv, Owner: "icekube-0"}
		if _, err := store.AppendWithCheckpoint(ctx, ident, "cluster-a", []arrow.RecordBatch{rec}, prev, cp); err != nil {
			t.Fatalf("AppendWithCheckpoint: %v", err)
		}
		return &cp
	}

	// Day 1: uid-longlived + uid-gone created.
	cp1 := appendEvents(day1, "20", nil, []batch.Event{
		{UID: "uid-longlived", ResourceVersion: "10", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"daemon"}`)},
		{UID: "uid-gone", ResourceVersion: "20", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"ephemeral"}`)},
	})
	// Day 2: uid-gone deleted, uid-new created. (uid-longlived has NO events on Day 2!)
	cp2 := appendEvents(day2, "40", cp1, []batch.Event{
		{UID: "uid-gone", ResourceVersion: "30", Op: batch.OpDeleted, ContentType: batch.ContentTypeJSON, Raw: nil},
		{UID: "uid-new", ResourceVersion: "40", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"app-2"}`)},
	})
	// Today: uid-today created.
	cp3 := appendEvents(today, "50", cp2, []batch.Event{
		{UID: "uid-today", ResourceVersion: "50", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"today-pod"}`)},
	})

	stats, err := CompactTable(ctx, cat, ident, Options{
		Retention:     30 * 24 * time.Hour,
		ArchiveSuffix: "_archive",
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("CompactTable with archive: %v", err)
	}

	// Day 1 (2 rows) + Day 2 (2 baseline rows + 2 event rows = 4 rows) = 6 archived rows across 2 days.
	if stats.DaysArchived != 2 || stats.RowsArchived != 6 {
		t.Fatalf("expected 2 days / 6 archived rows, got days=%d rows=%d", stats.DaysArchived, stats.RowsArchived)
	}
	// Live table: uid-gone@20 & uid-gone@30 pruned (2 rows); uid-longlived@10, uid-new@40, uid-today@50 kept (3 rows).
	if stats.RowsBefore != 5 || stats.RowsAfter != 3 || stats.RowsPruned != 2 {
		t.Fatalf("expected live table 5->3 rows (2 pruned), got before=%d after=%d pruned=%d", stats.RowsBefore, stats.RowsAfter, stats.RowsPruned)
	}

	// Verify Day 2 in k8s.core_pods_archive is completely self-contained:
	// contains baseline uid-longlived@10 (__ts=day2Start, __synthetic=true), baseline uid-gone@20,
	// plus Day 2 real events uid-gone@30 (DELETED) and uid-new@40 (ADDED).
	archiveTbl, err := cat.LoadTable(ctx, ArchiveTableIdent(ident, "_archive"))
	if err != nil {
		t.Fatalf("LoadTable archive: %v", err)
	}
	day2Scan := archiveTbl.Scan(table.WithRowFilter(iceberg.NewAnd(
		iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), day2Start.UnixMicro()),
		iceberg.LessThan(iceberg.Reference(schema.ColTS), day2Start.Add(24*time.Hour).UnixMicro()),
	)))
	day2Arrow, err := day2Scan.ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("Scan day 2 archive: %v", err)
	}
	defer day2Arrow.Release()

	if day2Arrow.NumRows() != 4 {
		t.Fatalf("expected 4 rows in Day 2 self-contained archive, got %d", day2Arrow.NumRows())
	}

	uidIdx := day2Arrow.Schema().FieldIndices(schema.ColUID)[0]
	rvIdx := day2Arrow.Schema().FieldIndices(schema.ColRV)[0]
	opIdx := day2Arrow.Schema().FieldIndices(schema.ColOp)[0]
	synIdx := day2Arrow.Schema().FieldIndices(schema.ColSynthetic)[0]
	tsIdx := day2Arrow.Schema().FieldIndices(schema.ColTS)[0]

	var foundLonglivedBaseline, foundGoneDel, foundNewAdd bool
	for c := range day2Arrow.Column(uidIdx).Data().Chunks() {
		uA := day2Arrow.Column(uidIdx).Data().Chunk(c).(*array.String)
		rA := day2Arrow.Column(rvIdx).Data().Chunk(c).(*array.Int64)
		oA := day2Arrow.Column(opIdx).Data().Chunk(c).(*array.String)
		sA := day2Arrow.Column(synIdx).Data().Chunk(c).(*array.Boolean)
		tA := day2Arrow.Column(tsIdx).Data().Chunk(c).(*array.Timestamp)
		for row := 0; row < uA.Len(); row++ {
			u, r, o, s, ts := uA.Value(row), rA.Value(row), oA.Value(row), sA.Value(row), int64(tA.Value(row))
			if u == "uid-longlived" && r == 10 && o == batch.OpAdded && s && ts == day2Start.UnixMicro() {
				foundLonglivedBaseline = true
			}
			if u == "uid-gone" && r == 30 && o == batch.OpDeleted && !s {
				foundGoneDel = true
			}
			if u == "uid-new" && r == 40 && o == batch.OpAdded && !s {
				foundNewAdd = true
			}
		}
	}
	if !foundLonglivedBaseline || !foundGoneDel || !foundNewAdd {
		t.Fatalf("missing expected Day 2 archive rows: baseline=%v goneDel=%v newAdd=%v",
			foundLonglivedBaseline, foundGoneDel, foundNewAdd)
	}

	// Regression test (Bug 1): Re-running compaction after Day 1 was pruned from the live table
	// MUST NOT overwrite Day 1's previously archived rows with only surviving long-lived rows!
	day1Start := time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)
	day3 := time.Date(2026, 11, 17, 9, 0, 0, 0, time.UTC)
	_ = appendEvents(day3, "60", cp3, []batch.Event{
		{UID: "uid-day3", ResourceVersion: "60", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"day3-pod"}`)},
	})

	stats2, err := CompactTable(ctx, cat, ident, Options{
		Retention:     30 * 24 * time.Hour,
		ArchiveSuffix: "_archive",
		Now:           func() time.Time { return now.Add(24 * time.Hour) },
	})
	if err != nil {
		t.Fatalf("second CompactTable with archive: %v", err)
	}
	if stats2.DaysArchived != 1 {
		t.Fatalf("expected only Day 3 (1 new day) archived on second run, got %d", stats2.DaysArchived)
	}

	archiveTbl2, err := cat.LoadTable(ctx, ArchiveTableIdent(ident, "_archive"))
	if err != nil {
		t.Fatalf("LoadTable archive after rerun: %v", err)
	}
	day1Arrow, err := archiveTbl2.Scan(table.WithRowFilter(iceberg.NewAnd(
		iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), day1Start.UnixMicro()),
		iceberg.LessThan(iceberg.Reference(schema.ColTS), day1Start.Add(24*time.Hour).UnixMicro()),
	))).ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("Scan day 1 archive after rerun: %v", err)
	}
	defer day1Arrow.Release()
	if day1Arrow.NumRows() != 2 {
		t.Fatalf("expected Day 1 archive to preserve all 2 original rows after rerun, got %d", day1Arrow.NumRows())
	}
}
