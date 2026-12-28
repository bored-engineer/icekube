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

func TestCompactTableBinPackAndSafeRowPruning(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cat, err := catalog.Load(ctx, "compact_test", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db") + "?_busy_timeout=5000",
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

	tbl, err := store.EnsureTable(ctx, ident, iceSchema, false)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	enc, err := encoder.NewBatchEncoder(tbl.Schema(), nil)
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}

	now := time.Date(2026, 12, 25, 23, 0, 0, 0, time.UTC)
	oldTS := now.Add(-40 * 24 * time.Hour) // 40 days ago (past 30d retention)
	recentTS := now.Add(-24 * time.Hour)   // 1 day ago (within 30d retention)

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

	// Commit 1 (40d ago): long-lived untouched object + initial version of updated object + deleted-old object.
	cp1 := appendEvents(oldTS, "40", nil, []batch.Event{
		{UID: "uid-longlived", ResourceVersion: "10", Op: batch.OpAdded, Synthetic: true, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"daemon-1"}`)},
		{UID: "uid-updated", ResourceVersion: "20", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"app-v1"}`)},
		{UID: "uid-deleted-old", ResourceVersion: "40", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"gone-1"}`)},
	})

	// Commit 2 (40d ago): updated object gets rv=30 (supersedes rv=20); deleted-old gets DELETED at rv=50.
	cp2 := appendEvents(oldTS, "50", cp1, []batch.Event{
		{UID: "uid-updated", ResourceVersion: "30", Op: batch.OpModified, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"app-v2"}`)},
		{UID: "uid-deleted-old", ResourceVersion: "50", Op: batch.OpDeleted, ContentType: batch.ContentTypeJSON, Raw: nil},
	})

	// Commit 3 (1d ago): recent object ADDED and DELETED within 30d retention -> both must be kept!
	_ = appendEvents(recentTS, "70", cp2, []batch.Event{
		{UID: "uid-recent", ResourceVersion: "60", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{"name":"recent-1"}`)},
		{UID: "uid-recent", ResourceVersion: "70", Op: batch.OpDeleted, ContentType: batch.ContentTypeJSON, Raw: nil},
	})

	// Run compaction with 30-day retention + snapshot expiration.
	stats, err := CompactTable(ctx, cat, ident, Options{
		Retention:                30 * 24 * time.Hour,
		MinFilesToCompact:        2,
		ExpireSnapshotsOlderThan: time.Nanosecond,
		RetainLastSnapshots:      1,
		Now:                      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("CompactTable: %v", err)
	}

	if stats.FilesReplaced != 3 || stats.FilesWritten != 1 {
		t.Fatalf("expected 3 files replaced -> 1 compacted file, got replaced=%d written=%d", stats.FilesReplaced, stats.FilesWritten)
	}
	if stats.RowsBefore != 7 || stats.RowsAfter != 4 || stats.RowsPruned != 3 {
		t.Fatalf("expected 7->4 rows (3 pruned), got before=%d after=%d pruned=%d", stats.RowsBefore, stats.RowsAfter, stats.RowsPruned)
	}

	// Verify checkpoint property survived compaction untouched.
	tblAfter, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatalf("LoadTable after compact: %v", err)
	}
	cpAfter, err := icebergstore.ReadCheckpoint(tblAfter, "cluster-a")
	if err != nil || cpAfter == nil || cpAfter.RV != "70" {
		t.Fatalf("expected checkpoint rv=70 intact after compaction, got %+v err=%v", cpAfter, err)
	}

	// Verify the exact 4 surviving rows (without names, sorted by _icekube_uid, _icekube_rv):
	// uid-longlived@10 (preserved despite >30d old!), uid-recent@60, uid-recent@70, uid-updated@30.
	arrowTbl, err := tblAfter.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("Scan after compact: %v", err)
	}
	defer arrowTbl.Release()

	if arrowTbl.NumRows() != 4 {
		t.Fatalf("expected 4 rows after compaction, got %d", arrowTbl.NumRows())
	}

	type pair struct {
		uid string
		rv  int64
	}
	want := []pair{
		{"uid-longlived", 10},
		{"uid-recent", 60},
		{"uid-recent", 70},
		{"uid-updated", 30},
	}

	uidCol := arrowTbl.Column(arrowTbl.Schema().FieldIndices(schema.ColUID)[0]).Data().Chunk(0).(*array.String)
	rvCol := arrowTbl.Column(arrowTbl.Schema().FieldIndices(schema.ColRV)[0]).Data().Chunk(0).(*array.Int64)
	for i, w := range want {
		got := pair{uid: uidCol.Value(i), rv: rvCol.Value(i)}
		if got != w {
			t.Fatalf("row %d: got %+v, want %+v", i, got, w)
		}
	}
}

func TestCompactTableMissingNamespaceIsNoOp(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cat, err := catalog.Load(ctx, "compact_missing_ns", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db") + "?_busy_timeout=5000",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	stats, err := CompactTable(ctx, cat, table.Identifier{"nonexistent_ns", "core_pods"}, Options{})
	if err != nil {
		t.Fatalf("CompactTable on missing namespace: %v", err)
	}
	if stats.FilesReplaced != 0 || stats.ClustersScanned != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
