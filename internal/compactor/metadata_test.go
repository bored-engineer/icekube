package compactor

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"k8s.io/apimachinery/pkg/version"
	_ "modernc.org/sqlite"

	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
)

func TestMetadataTablesCompactionAndRetention(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cat, err := catalog.Load(ctx, "meta_compact", iceberg.Properties{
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

	now := time.Date(2026, 12, 25, 23, 0, 0, 0, time.UTC)
	old1 := now.Add(-45 * 24 * time.Hour)
	old2 := now.Add(-40 * 24 * time.Hour)
	recent := now.Add(-24 * time.Hour)

	// 1. Append 3 errors to k8s.icekube_errors (2 past 30d retention, 1 within retention).
	for _, rec := range []icebergstore.ErrorRecord{
		{Cluster: "c1", TS: old1, Owner: "icekube-0", Version: "v1", Resource: "secrets", Phase: "stream", Reason: "forbidden", HTTPStatus: 403, Message: "forbidden 1"},
		{Cluster: "c1", TS: old2, Owner: "icekube-0", Version: "v1", Resource: "secrets", Phase: "stream", Reason: "forbidden", HTTPStatus: 403, Message: "forbidden 2"},
		{Cluster: "c1", TS: recent, Owner: "icekube-0", Version: "v1", Resource: "pods", Phase: "stream", Reason: "server_error", HTTPStatus: 500, Message: "apiserver 500"},
	} {
		if err := store.RecordError(ctx, "k8s", rec); err != nil {
			t.Fatalf("RecordError: %v", err)
		}
	}

	errIdent := table.Identifier{"k8s", icebergstore.ErrorsTableName}
	errStats, err := CompactTable(ctx, cat, errIdent, Options{
		Retention: 30 * 24 * time.Hour,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("CompactTable(icekube_errors): %v", err)
	}
	if errStats.RowsBefore != 3 || errStats.RowsAfter != 1 || errStats.RowsPruned != 2 {
		t.Fatalf("expected icekube_errors 3->1 rows (2 pruned), got %+v", errStats)
	}

	// 2. Append 2 old probes to k8s.icekube_clusters -> older one pruned, latest probe preserved!
	for _, p := range []*k8s.ClusterProbe{
		{Cluster: "c1", ProbedAt: old1, Version: &version.Info{GitVersion: "v1.31.0"}},
		{Cluster: "c1", ProbedAt: old2, Version: &version.Info{GitVersion: "v1.32.0"}},
	} {
		if err := store.RecordClusterProbe(ctx, "k8s", "icekube-0", p, []string{"/v1/pods"}, nil); err != nil {
			t.Fatalf("RecordClusterProbe: %v", err)
		}
	}

	clustersIdent := table.Identifier{"k8s", icebergstore.ClustersTableName}
	clStats, err := CompactTable(ctx, cat, clustersIdent, Options{
		Retention: 30 * 24 * time.Hour,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("CompactTable(icekube_clusters): %v", err)
	}
	if clStats.RowsBefore != 2 || clStats.RowsAfter != 1 || clStats.RowsPruned != 1 {
		t.Fatalf("expected icekube_clusters 2->1 rows (latest preserved), got %+v", clStats)
	}

	clTbl, err := cat.LoadTable(ctx, clustersIdent)
	if err != nil {
		t.Fatalf("LoadTable(icekube_clusters): %v", err)
	}
	clArrow, err := clTbl.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("Scan(icekube_clusters): %v", err)
	}
	defer clArrow.Release()
	verCol := clArrow.Column(clArrow.Schema().FieldIndices("version")[0]).Data().Chunk(0).(*array.Struct)
	if got := verCol.Field(2).(*array.String).Value(0); got != "v1.32.0" {
		t.Fatalf("expected latest cluster probe v1.32.0 preserved, got %q", got)
	}
}
