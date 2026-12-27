package runner

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

func TestProbeTimeoutRecordedToErrorsTable(t *testing.T) {
	// Simulate an IP-restricted cluster that drops/hangs /version requests.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	kcPath := filepath.Join(tmpDir, "kubeconfig")
	kc := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: blocked-cluster
  cluster:
    server: %s
users:
- name: u
  user: {}
contexts:
- name: blocked-cluster
  context:
    cluster: blocked-cluster
    user: u
`, srv.URL)
	if err := os.WriteFile(kcPath, []byte(kc), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}

	cat, err := catalog.Load(context.Background(), "timeout_test", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(tmpDir, "catalog.db") + "?_busy_timeout=5000",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(tmpDir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	store := icebergstore.NewStore(cat)

	cfg := &config.Config{
		Kubeconfig:   kcPath,
		Owner:        "icekube-0",
		Shard:        config.ShardConfig{Mode: "statefulset", Ordinal: 0, Count: 1},
		Catalog:      config.CatalogConfig{Name: "timeout_test", Namespace: "k8s"},
		ProbeTimeout: 150 * time.Millisecond,
		Resources:    []config.ResourceConfig{{Group: "", Version: "v1", Resource: "pods"}},
	}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	r := New(cfg, store, nil)
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	// Poll until k8s.icekube_errors has recorded the probe timeout.
	errIdent := table.Identifier{"k8s", icebergstore.ErrorsTableName}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if tbl, err := cat.LoadTable(context.Background(), errIdent); err == nil && tbl.CurrentSnapshot() != nil {
			cancel()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	<-done

	tbl, err := cat.LoadTable(context.Background(), errIdent)
	if err != nil {
		t.Fatalf("expected k8s.icekube_errors table to be created: %v", err)
	}
	arrowTbl, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("Scan icekube_errors: %v", err)
	}
	defer arrowTbl.Release()

	if arrowTbl.NumRows() != 1 {
		t.Fatalf("expected 1 error row, got %d", arrowTbl.NumRows())
	}
	phase := arrowTbl.Column(arrowTbl.Schema().FieldIndices("phase")[0]).Data().Chunk(0).(*array.String).Value(0)
	reason := arrowTbl.Column(arrowTbl.Schema().FieldIndices("reason")[0]).Data().Chunk(0).(*array.String).Value(0)
	msg := arrowTbl.Column(arrowTbl.Schema().FieldIndices("message")[0]).Data().Chunk(0).(*array.String).Value(0)
	if phase != "probe" || reason != "timeout" || !strings.Contains(msg, "IP allowlist") {
		t.Fatalf("unexpected error row: phase=%q reason=%q msg=%q", phase, reason, msg)
	}
}

func TestStaleTTLSynthesizesDeletes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cat, err := catalog.Load(ctx, "stale_test", iceberg.Properties{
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
	)
	tbl, err := store.EnsureResourceTable(ctx, ident, iceSchema, true, "append", "v1/pods")
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	enc, err := encoder.NewBatchEncoder(tbl.Schema(), nil)
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}

	// Seed a live pod whose last checkpoint UpdatedAt was 2 hours ago.
	twoHoursAgo := time.Now().UTC().Add(-2 * time.Hour)
	rec, err := enc.Encode("stale-cluster", twoHoursAgo, []batch.Event{
		{UID: "uid-1", ResourceVersion: "50", Op: batch.OpAdded, ContentType: batch.ContentTypeJSON, Raw: []byte(`{}`)},
	})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	_, err = store.AppendWithCheckpoint(ctx, ident, "stale-cluster", []arrow.RecordBatch{rec}, nil, icebergstore.Checkpoint{
		RV:        "50",
		Owner:     "icekube-0",
		UpdatedAt: twoHoursAgo,
	})
	rec.Release()
	if err != nil {
		t.Fatalf("AppendWithCheckpoint: %v", err)
	}

	cfg := &config.Config{
		Owner:    "icekube-0",
		Catalog:  config.CatalogConfig{Name: "stale_test", Namespace: "k8s"},
		StaleTTL: time.Hour,
		Resources: []config.ResourceConfig{
			{Group: "", Version: "v1", Resource: "pods"},
		},
	}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}

	r := New(cfg, store, nil)
	r.enforceStaleTTL(ctx, "stale-cluster", cfg.Resources)

	live, err := store.ScanLiveUIDs(ctx, ident, "stale-cluster")
	if err != nil {
		t.Fatalf("ScanLiveUIDs: %v", err)
	}
	if len(live) != 0 {
		t.Fatalf("expected 0 live UIDs after StaleTTL enforcement, got %v", live)
	}
}
