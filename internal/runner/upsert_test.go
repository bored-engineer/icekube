package runner

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/compactor"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestUpsertModeEndToEnd(t *testing.T) {
	now := time.Date(2026, 12, 25, 23, 30, 0, 0, time.UTC)
	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-a", Namespace: "default", UID: types.UID("uid-a"), ResourceVersion: "90", CreationTimestamp: metav1.NewTime(now)},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-b", Namespace: "default", UID: types.UID("uid-b"), ResourceVersion: "95", CreationTimestamp: metav1.NewTime(now)},
		Spec:       corev1.PodSpec{NodeName: "node-2"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	podBRunning := podB.DeepCopy()
	podBRunning.ResourceVersion = "105"
	podBRunning.Status.Phase = corev1.PodRunning

	podADeleted := podA.DeepCopy()
	podADeleted.ResourceVersion = "106"

	var listCalls atomic.Int32
	watchReady := make(chan struct{})
	var readyOnce atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(testVersionJSON))
		case "/api":
			w.Header().Set("Content-Type", "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList")
			_, _ = w.Write([]byte(testAggregatedCoreAPI))
		case "/apis":
			w.Header().Set("Content-Type", "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList")
			_, _ = w.Write([]byte(testAggregatedAPIs))
		case "/openapi/v3":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(testOpenAPIV3Index))
		case "/openapi/v3/api/v1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(testOpenAPIV3CoreV1))
		case "/api/v1/pods":
			if r.URL.Query().Get("limit") == "1" { // current resourceVersion check
				_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1000"},"items":[]}`))
				return
			}
			if r.URL.Query().Get("sendInitialEvents") == "true" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if r.URL.Query().Get("watch") == "true" {
				rv := r.URL.Query().Get("resourceVersion")
				switch rv {
				case "100":
					// Live watch: pod-b MODIFIED to Running (rv=105), pod-a DELETED (rv=106).
					w.Header().Set("Content-Type", batch.ContentTypeProtobuf)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(makeProtoWatchFrame(t, batch.OpModified, podBRunning))
					_, _ = w.Write(makeProtoWatchFrame(t, batch.OpDeleted, podADeleted))
				case "106":
					if readyOnce.CompareAndSwap(false, true) {
						close(watchReady)
					}
					w.Header().Set("Content-Type", batch.ContentTypeProtobuf)
					w.WriteHeader(http.StatusOK)
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					<-r.Context().Done()
				default:
					w.WriteHeader(http.StatusGone)
				}
				return
			}

			listCalls.Add(1)
			w.Header().Set("Content-Type", batch.ContentTypeProtobuf)
			list := &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "100"},
				Items: []corev1.Pod{
					*podA,
					*podB,
				},
			}
			_, _ = w.Write(wrapK8sProto(t, list))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	kubeconfigYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: upsert-cluster
  cluster:
    server: %s
users:
- name: test-user
  user: {}
contexts:
- name: upsert-cluster
  context:
    cluster: upsert-cluster
    user: test-user
current-context: upsert-cluster
`, srv.URL)
	if err := os.WriteFile(kubeconfigPath, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}

	cat, err := catalog.Load(context.Background(), "icekube_upsert", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(tmpDir, "catalog.db") + "?_pragma=busy_timeout(5000)",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(tmpDir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load sqlite catalog: %v", err)
	}
	store := icebergstore.NewStore(cat)

	cfg := &config.Config{
		Kubeconfig:    kubeconfigPath,
		Owner:         "icekube-upsert-0",
		Shard:         config.ShardConfig{Mode: "statefulset", Ordinal: 0, Count: 1},
		Catalog:       config.CatalogConfig{Name: "icekube_upsert", Namespace: "k8s"},
		FlushInterval: 50 * time.Millisecond,
		MaxBatchBytes: 1024 * 1024,
		BookmarkFlush: 10 * time.Minute,
		Resources: []config.ResourceConfig{
			{Group: "", Version: "v1", Resource: "pods", Mode: "upsert"},
		},
	}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	r := New(cfg, store, nil)
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()

	select {
	case <-watchReady:
		cancel()
	case <-ctx.Done():
		t.Fatalf("timed out waiting for upsert RowDelta commit")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Runner.Run: %v", err)
	}

	// 1. Direct scan of the upsert table (no SQL view needed!) must return ONLY 1 live row: pod-b Running @ rv=105.
	ident := table.Identifier{"k8s", "core_pods"}
	tbl, err := cat.LoadTable(context.Background(), ident)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	arrowTbl, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("Scan upsert table: %v", err)
	}
	if arrowTbl.NumRows() != 1 {
		arrowTbl.Release()
		t.Fatalf("expected exactly 1 live row in upsert table, got %d", arrowTbl.NumRows())
	}
	uidCol := arrowTbl.Column(arrowTbl.Schema().FieldIndices("_icekube_uid")[0]).Data().Chunk(0).(*array.String)
	rvCol := arrowTbl.Column(arrowTbl.Schema().FieldIndices("_icekube_rv")[0]).Data().Chunk(0).(*array.Int64)
	statusCol := arrowTbl.Column(arrowTbl.Schema().FieldIndices("status")[0]).Data().Chunk(0).(*array.Struct)
	if uidCol.Value(0) != "uid-b" || rvCol.Value(0) != 105 || statusCol.Field(0).(*array.String).Value(0) != "Running" {
		arrowTbl.Release()
		t.Fatalf("unexpected live row: uid=%s rv=%d phase=%s", uidCol.Value(0), rvCol.Value(0), statusCol.Field(0).(*array.String).Value(0))
	}
	arrowTbl.Release()

	// 2. Run compactor to fold Equality Delete files into a single clean data file.
	stats, err := compactor.CompactTable(context.Background(), cat, ident, compactor.Options{MinFilesToCompact: 2})
	if err != nil {
		t.Fatalf("CompactTable on upsert table: %v", err)
	}
	if stats.RowsAfter != 1 || stats.FilesWritten != 1 {
		t.Fatalf("expected 1 row in 1 compacted file after folding equality deletes, got %+v", stats)
	}

	// 3. Removing cluster from kubeconfig deletes the cluster's partition cleanly (0 rows left).
	r.tombstoneRemovedCluster(context.Background(), "upsert-cluster")
	tblAfterDel, err := cat.LoadTable(context.Background(), ident)
	if err != nil {
		t.Fatalf("LoadTable after cluster delete: %v", err)
	}
	arrowAfterDel, err := tblAfterDel.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("Scan after cluster delete: %v", err)
	}
	defer arrowAfterDel.Release()
	if arrowAfterDel.NumRows() != 0 {
		t.Fatalf("expected 0 rows after cluster removal from upsert table, got %d", arrowAfterDel.NumRows())
	}
}
