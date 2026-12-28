package icebergstore

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/k8s"
	"github.com/bored-engineer/icekube/internal/schema"
)

func newTestSQLiteStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Load(context.Background(), "test_sql", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db") + "?_busy_timeout=5000",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	return NewStore(cat)
}

func TestAdditiveSchemaEvolutionAndOptimisticFencing(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "core_pods"}

	schemaV1 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "nodeName", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	// 1. Cluster A (K8s 1.30) creates table.
	tbl1, err := store.EnsureTable(ctx, ident, schemaV1, true)
	if err != nil {
		t.Fatalf("EnsureTable v1: %v", err)
	}
	if _, ok := tbl1.Schema().FindFieldByName("nodeName"); !ok {
		t.Fatalf("missing nodeName in v1 table")
	}

	// 2. Cluster B (K8s 1.32) adds a new optional column -> additive UnionByNameWith evolution.
	schemaV2 := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "nodeName", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 8, Name: "schedulingGroup", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	tbl2, err := store.EnsureTable(ctx, ident, schemaV2, true)
	if err != nil {
		t.Fatalf("EnsureTable v2 evolution: %v", err)
	}
	if _, ok := tbl2.Schema().FindFieldByName("schedulingGroup"); !ok {
		t.Fatalf("expected additive column schedulingGroup after UnionByNameWith evolution")
	}

	// 3. Optimistic fencing: pod-a commits checkpoint, stale pod-b gets ErrFenced.
	cpA := Checkpoint{RV: "100", Owner: "pod-a"}
	if _, err := store.AppendWithCheckpoint(ctx, ident, "prod-1", nil, nil, cpA); err != nil {
		t.Fatalf("pod-a checkpoint commit: %v", err)
	}

	cpB := Checkpoint{RV: "95", Owner: "pod-b"}
	_, err = store.AppendWithCheckpoint(ctx, ident, "prod-1", nil, nil, cpB)
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced for stale pod-b commit, got: %v", err)
	}
}

func TestCurrentStateViewSQL(t *testing.T) {
	sql := CurrentStateViewSQL(table.Identifier{"k8s", "core_pods"}, "")
	for _, want := range []string{"k8s.core_pods_current", "_icekube_cluster", "_icekube_uid", "_icekube_rv", "_icekube_op != 'DELETED'"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("CurrentStateViewSQL missing %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "__epoch") {
		t.Fatalf("CurrentStateViewSQL should not reference __epoch:\n%s", sql)
	}
}

func TestEnsureCurrentStateView(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "core_pods"}

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 7, Name: "nodeName", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	tbl, err := store.EnsureTable(ctx, ident, iceSchema, true)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}

	// Creating the view should succeed and be idempotent on repeated calls.
	if err := store.EnsureCurrentStateView(ctx, tbl); err != nil {
		t.Fatalf("EnsureCurrentStateView (first): %v", err)
	}
	if err := store.EnsureCurrentStateView(ctx, tbl); err != nil {
		t.Fatalf("EnsureCurrentStateView (idempotent): %v", err)
	}

	if vc, ok := store.Catalog().(catalog.ViewCatalog); ok {
		v, err := vc.LoadView(ctx, CurrentStateViewIdent(ident))
		if err != nil {
			t.Fatalf("LoadView: %v", err)
		}
		if len(v.CurrentVersion().Representations) != 4 {
			t.Fatalf("expected 4 SQL dialect representations, got %d", len(v.CurrentVersion().Representations))
		}
		sql := v.CurrentVersion().Representations[0].SQL
		if !strings.Contains(sql, "nodeName") || !strings.Contains(sql, "ORDER BY CASE WHEN _icekube_rv = 0 THEN 1 ELSE 0 END DESC, _icekube_rv DESC") {
			t.Fatalf("unexpected view SQL:\n%s", sql)
		}
	}
}

func TestMetadataEncodersAllowExtraTrailingColumns(t *testing.T) {
	clusterArrow, err := table.SchemaToArrowSchema(ClustersTableSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	extClusterFields := append(clusterArrow.Fields(), arrow.Field{Name: "future_col", Type: arrow.BinaryTypes.String, Nullable: true})
	rec := encodeClusterProbe(arrow.NewSchema(extClusterFields, nil), "owner", &k8s.ClusterProbe{Cluster: "c", ProbedAt: time.Now()}, nil, nil)
	defer rec.Release()
	if rec.NumRows() != 1 || rec.NumCols() != int64(len(extClusterFields)) || !rec.Column(len(extClusterFields)-1).IsNull(0) {
		t.Fatalf("unexpected cluster probe record: rows=%d cols=%d", rec.NumRows(), rec.NumCols())
	}

	errArrow, err := table.SchemaToArrowSchema(ErrorsTableSchema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	extErrFields := append(errArrow.Fields(), arrow.Field{Name: "future_col", Type: arrow.BinaryTypes.String, Nullable: true})
	errRec := encodeErrorRecord(arrow.NewSchema(extErrFields, nil), ErrorRecord{Cluster: "c", TS: time.Now(), Owner: "owner", Phase: "watch", Reason: "unknown", Message: "boom"})
	defer errRec.Release()
	if errRec.NumRows() != 1 || errRec.NumCols() != int64(len(extErrFields)) || !errRec.Column(len(extErrFields)-1).IsNull(0) {
		t.Fatalf("unexpected error record: rows=%d cols=%d", errRec.NumRows(), errRec.NumCols())
	}
}
