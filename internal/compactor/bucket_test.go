package compactor

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

func newBucketTestCatalog(t *testing.T) (catalog.Catalog, *icebergstore.Store) {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Load(context.Background(), "bucket_test", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db") + "?_busy_timeout=5000",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	return cat, icebergstore.NewStore(cat)
}

func TestBucketedAppendCompaction(t *testing.T) {
	ctx := context.Background()
	cat, store := newBucketTestCatalog(t)
	ident := table.Identifier{"k8s", "bucketed_pods"}

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)

	const numBuckets = 4
	tbl, err := store.EnsureResourceTable(ctx, ident, iceSchema, false, "append", "v1/pods", numBuckets)
	if err != nil {
		t.Fatalf("EnsureResourceTable: %v", err)
	}
	spec := tbl.Spec()
	if spec.NumFields() != 1 {
		t.Fatalf("expected 1 partition field, got %d", spec.NumFields())
	}
	if bt, ok := spec.Field(0).Transform.(iceberg.BucketTransform); !ok || bt.NumBuckets != numBuckets {
		t.Fatalf("expected BucketTransform(%d), got %T %v", numBuckets, spec.Field(0).Transform, spec.Field(0).Transform)
	}

	arrowSchema, err := table.SchemaToArrowSchema(iceSchema, nil, true, false)
	if err != nil {
		t.Fatalf("SchemaToArrowSchema: %v", err)
	}

	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	// Write 2 small files per cluster across 8 clusters (16 files total).
	for c := range 8 {
		cluster := fmt.Sprintf("cluster-%02d", c)
		for rev := 1; rev <= 2; rev++ {
			rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
			rb.Field(0).(*array.StringBuilder).Append(cluster)
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("uid-%d", c))
			rb.Field(2).(*array.Int64Builder).Append(int64(rev))
			rb.Field(3).(*array.StringBuilder).Append(batch.OpAdded)
			rb.Field(4).(*array.BooleanBuilder).Append(false)
			rb.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(now.Add(time.Duration(rev) * time.Second).UnixMicro()))
			rec := rb.NewRecordBatch()
			rb.Release()

			stage, err := store.NewStage(ctx, ident)
			if err != nil {
				rec.Release()
				t.Fatalf("NewStage: %v", err)
			}
			if err := stage.Write(ctx, rec); err != nil {
				rec.Release()
				t.Fatalf("Write: %v", err)
			}
			rec.Release()
			var prev *icebergstore.Checkpoint
			if rev > 1 {
				prev = &icebergstore.Checkpoint{RV: "1", Owner: "test"}
			}
			if _, err := stage.Commit(ctx, cluster, prev, icebergstore.Checkpoint{RV: fmt.Sprintf("%d", rev), Owner: "test"}, false); err != nil {
				t.Fatalf("Commit: %v", err)
			}
		}
	}

	stats, err := CompactTable(ctx, cat, ident, Options{
		MinFilesToCompact: 2,
		Now:               func() time.Time { return now.Add(time.Minute) },
	})
	if err != nil {
		t.Fatalf("CompactTable: %v", err)
	}
	if stats.FilesReplaced != 16 {
		t.Fatalf("FilesReplaced = %d, want 16", stats.FilesReplaced)
	}
	if stats.FilesWritten == 0 || stats.FilesWritten > numBuckets {
		t.Fatalf("FilesWritten = %d, want in [1, %d]", stats.FilesWritten, numBuckets)
	}
	if stats.RowsAfter != 16 {
		t.Fatalf("RowsAfter = %d, want 16", stats.RowsAfter)
	}

	tbl, err = cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	arrowTbl, err := tbl.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("ToArrowTable: %v", err)
	}
	defer arrowTbl.Release()
	if arrowTbl.NumRows() != 16 {
		t.Fatalf("scanned rows = %d, want 16", arrowTbl.NumRows())
	}
}

func TestUnpartitionedUpsertResyncAndCompaction(t *testing.T) {
	ctx := context.Background()
	cat, store := newBucketTestCatalog(t)
	ident := table.Identifier{"k8s", "unpart_upsert_pods"}

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)

	tbl, err := store.EnsureResourceTable(ctx, ident, iceSchema, false, "upsert", "v1/pods", icebergstore.ClusterPartitionNone)
	if err != nil {
		t.Fatalf("EnsureResourceTable: %v", err)
	}
	spec := tbl.Spec()
	if !spec.IsUnpartitioned() {
		t.Fatalf("expected unpartitioned spec, got %v", spec)
	}

	arrowSchema, err := table.SchemaToArrowSchema(iceSchema, nil, true, false)
	if err != nil {
		t.Fatalf("SchemaToArrowSchema: %v", err)
	}
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	commitRow := func(cluster, uid string, rv int64, prev *icebergstore.Checkpoint, overwrite bool) {
		t.Helper()
		rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		rb.Field(0).(*array.StringBuilder).Append(cluster)
		rb.Field(1).(*array.StringBuilder).Append(uid)
		rb.Field(2).(*array.Int64Builder).Append(rv)
		rb.Field(3).(*array.StringBuilder).Append(batch.OpAdded)
		rb.Field(4).(*array.BooleanBuilder).Append(false)
		rb.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(now.UnixMicro()))
		rec := rb.NewRecordBatch()
		rb.Release()

		stage, err := store.NewStage(ctx, ident)
		if err != nil {
			rec.Release()
			t.Fatalf("NewStage: %v", err)
		}
		if err := stage.Write(ctx, rec); err != nil {
			rec.Release()
			t.Fatalf("Write: %v", err)
		}
		rec.Release()
		if _, err := stage.Commit(ctx, cluster, prev, icebergstore.Checkpoint{RV: fmt.Sprintf("%d", rv), Owner: "test"}, overwrite); err != nil {
			t.Fatalf("Commit(%s): %v", cluster, err)
		}
	}

	// Initial rows for cluster-a and cluster-b.
	commitRow("cluster-a", "uid-old", 1, nil, true)
	commitRow("cluster-b", "uid-b", 1, nil, true)

	// Resync cluster-a with overwrite=true: replaces uid-old with uid-new via cluster equality delete,
	// without disturbing cluster-b.
	commitRow("cluster-a", "uid-new", 2, &icebergstore.Checkpoint{RV: "1", Owner: "test"}, true)

	// Compact should fold the equality delete away into 1 clean data file with 2 rows (uid-new, uid-b).
	stats, err := CompactTable(ctx, cat, ident, Options{
		MinFilesToCompact: 2,
		Now:               func() time.Time { return now.Add(time.Minute) },
	})
	if err != nil {
		t.Fatalf("CompactTable: %v", err)
	}
	if stats.FilesWritten != 1 || stats.RowsAfter != 2 {
		t.Fatalf("got FilesWritten=%d RowsAfter=%d, want 1 and 2", stats.FilesWritten, stats.RowsAfter)
	}

	tbl, err = cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	dels, err := icebergstore.BucketDeletes(ctx, tbl, 0, false)
	if err != nil {
		t.Fatalf("BucketDeletes: %v", err)
	}
	if len(dels) != 0 {
		t.Fatalf("expected 0 remaining delete files after compaction, got %d", len(dels))
	}
	arrowTbl, err := tbl.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("ToArrowTable: %v", err)
	}
	defer arrowTbl.Release()
	if arrowTbl.NumRows() != 2 {
		t.Fatalf("expected 2 rows after compaction, got %d", arrowTbl.NumRows())
	}
}
