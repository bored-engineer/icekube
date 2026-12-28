package runner

import (
	"context"
	"encoding/binary"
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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

const testVersionJSON = `{
  "major": "1",
  "minor": "32",
  "gitVersion": "v1.32.1",
  "gitCommit": "abc123",
  "gitTreeState": "clean",
  "buildDate": "2026-01-15T00:00:00Z",
  "goVersion": "go1.27.5",
  "compiler": "gc",
  "platform": "linux/amd64"
}`

const testAggregatedCoreAPI = `{
  "kind": "APIGroupDiscoveryList",
  "apiVersion": "apidiscovery.k8s.io/v2",
  "items": [
    {
      "metadata": { "name": "" },
      "versions": [
        {
          "version": "v1",
          "freshness": "Current",
          "resources": [
            {
              "resource": "pods",
              "responseKind": { "group": "", "version": "v1", "kind": "Pod" },
              "scope": "Namespaced",
              "verbs": ["get", "list", "watch"],
              "shortNames": ["po"]
            }
          ]
        }
      ]
    }
  ]
}`

const testAggregatedAPIs = `{
  "kind": "APIGroupDiscoveryList",
  "apiVersion": "apidiscovery.k8s.io/v2",
  "items": []
}`

const testOpenAPIV3Index = `{
  "paths": {
    "api/v1": {
      "serverRelativeURL": "/openapi/v3/api/v1"
    }
  }
}`

const testOpenAPIV3CoreV1 = `{
  "components": {
    "schemas": {
      "io.k8s.apimachinery.pkg.apis.meta.v1.Time": {
        "type": "string",
        "format": "date-time"
      },
      "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta": {
        "type": "object",
        "properties": {
          "name": { "type": "string" },
          "namespace": { "type": "string" },
          "uid": { "type": "string" },
          "resourceVersion": { "type": "string" },
          "creationTimestamp": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.Time" }
        }
      },
      "io.k8s.api.core.v1.Pod": {
        "type": "object",
        "x-kubernetes-group-version-kind": [
          { "group": "", "version": "v1", "kind": "Pod" }
        ],
        "properties": {
          "metadata": { "$ref": "#/components/schemas/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
          "spec": {
            "type": "object",
            "properties": {
              "nodeName": { "type": "string" }
            }
          },
          "status": {
            "type": "object",
            "properties": {
              "phase": { "type": "string" }
            }
          }
        }
      }
    }
  }
}`

func wrapK8sProto(t *testing.T, msg interface{ Marshal() ([]byte, error) }) []byte {
	t.Helper()
	raw, err := msg.Marshal()
	if err != nil {
		t.Fatalf("marshal proto: %v", err)
	}
	unk := runtime.Unknown{
		Raw:         raw,
		ContentType: batch.ContentTypeProtobuf,
	}
	env, err := unk.Marshal()
	if err != nil {
		t.Fatalf("marshal Unknown envelope: %v", err)
	}
	return append(append([]byte{}, encoder.ProtoMagicPrefix...), env...)
}

func makeProtoWatchFrame(t *testing.T, evType string, obj interface{ Marshal() ([]byte, error) }) []byte {
	t.Helper()
	we := metav1.WatchEvent{
		Type:   evType,
		Object: runtime.RawExtension{Raw: wrapK8sProto(t, obj)},
	}
	b, err := we.Marshal()
	if err != nil {
		t.Fatalf("marshal WatchEvent: %v", err)
	}
	out := make([]byte, 4+len(b))
	binary.BigEndian.PutUint32(out[:4], uint32(len(b)))
	copy(out[4:], b)
	return out
}

func TestEndToEndProtobufListWatchAnd410Rollover(t *testing.T) {
	now := time.Date(2026, 12, 25, 22, 30, 0, 0, time.UTC)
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
	podBModified := podB.DeepCopy()
	podBModified.ResourceVersion = "105"
	podBModified.Status.Phase = corev1.PodRunning
	podC := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-c", Namespace: "default", UID: types.UID("uid-c"), ResourceVersion: "180", CreationTimestamp: metav1.NewTime(now)},
		Spec:       corev1.PodSpec{NodeName: "node-3"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	var listCalls atomic.Int32
	epoch2Live := make(chan struct{})
	var epoch2Once atomic.Bool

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
				// Simulate older cluster without WatchList -> runner falls back to paginated List.
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if r.URL.Query().Get("watch") == "true" {
				rv := r.URL.Query().Get("resourceVersion")
				switch rv {
				case "100":
					// Epoch 1 watch: send 1 MODIFIED event then close so runner flushes and reconnects at rv=105.
					w.Header().Set("Content-Type", batch.ContentTypeProtobuf)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(makeProtoWatchFrame(t, batch.OpModified, podBModified))
				case "105":
					// Simulate etcd compaction -> 410 Gone!
					w.WriteHeader(http.StatusGone)
				case "200":
					// Epoch 2 watch is live! Notify test and hold until canceled.
					if epoch2Once.CompareAndSwap(false, true) {
						close(epoch2Live)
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

			// Paginated List calls.
			call := listCalls.Add(1)
			w.Header().Set("Content-Type", batch.ContentTypeProtobuf)
			if call == 1 {
				// Cold start (epoch 1): pod-a + pod-b at listRV=100.
				list := &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "100"},
					Items: []corev1.Pod{
						*podA,
						*podB,
					},
				}
				_, _ = w.Write(wrapK8sProto(t, list))
			} else {
				// 410 Gone resync: pod-a deleted offline, pod-b unchanged (rv=105), pod-c added offline (rv=180).
				list := &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "200"},
					Items: []corev1.Pod{
						*podBModified,
						*podC,
					},
				}
				_, _ = w.Write(wrapK8sProto(t, list))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Write a temporary kubeconfig pointing at the mock API server.
	tmpDir := t.TempDir()
	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	kubeconfigYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test-cluster
  cluster:
    server: %s
users:
- name: test-user
  user: {}
contexts:
- name: test-cluster
  context:
    cluster: test-cluster
    user: test-user
current-context: test-cluster
`, srv.URL)
	if err := os.WriteFile(kubeconfigPath, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}

	// Open a real local SQLite Iceberg catalog.
	catProps := iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(tmpDir, "catalog.db") + "?_pragma=busy_timeout(5000)",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(tmpDir, "warehouse"),
	}
	cat, err := catalog.Load(context.Background(), "icekube_test", catProps)
	if err != nil {
		t.Fatalf("load sqlite iceberg catalog: %v", err)
	}
	store := icebergstore.NewStore(cat)

	cfg := &config.Config{
		Kubeconfig:    kubeconfigPath,
		Owner:         "icekube-test",
		Shard:         config.ShardConfig{Ordinal: 0, Count: 1},
		Catalog:       config.CatalogConfig{Name: "icekube_test", Namespace: "k8s"},
		FlushInterval: 50 * time.Millisecond,
		MaxBatchBytes: 1024 * 1024,
		BookmarkFlush: 10 * time.Minute,
		Resources: []config.ResourceConfig{
			{Group: "", Version: "v1", Resource: "pods"},                              // Kind intentionally omitted to test auto-fill from discovery
			{Group: "example.io", Version: "v1", Resource: "widgets", Kind: "Widget"}, // Unsupported CRD -> should be skipped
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
	case <-epoch2Live:
		// The row in icekube_clusters is written independently of the streams.
		for ctx.Err() == nil {
			tbl, err := cat.LoadTable(ctx, table.Identifier{"k8s", icebergstore.ClustersTableName})
			if err == nil && tbl.CurrentSnapshot() != nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	case <-ctx.Done():
		t.Fatalf("timed out waiting for epoch 2 watch to become live")
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Runner.Run returned error: %v", err)
	}

	// Verify the committed Iceberg table metadata, checkpoint, and Parquet rows!
	tbl, err := cat.LoadTable(context.Background(), table.Identifier{"k8s", "core_pods"})
	if err != nil {
		t.Fatalf("LoadTable k8s.core_pods: %v", err)
	}

	cp, err := icebergstore.ReadCheckpoint(tbl, "test-cluster")
	if err != nil || cp == nil {
		t.Fatalf("ReadCheckpoint: cp=%+v err=%v", cp, err)
	}
	if cp.RV != "200" || cp.Owner != "icekube-test" {
		t.Fatalf("unexpected final checkpoint: %+v", cp)
	}

	arrowTbl, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("Scan.ToArrowTable: %v", err)
	}
	defer arrowTbl.Release()

	// Total rows:
	// - Cold start: pod-a ADDED(synthetic=true), pod-b ADDED(synthetic=true) [2]
	// - Live watch: pod-b MODIFIED(synthetic=false, rv=105)                 [1]
	// - 410 resync: pod-b unchanged (skipped!), pod-c ADDED(synthetic=true, rv=180), pod-a DELETED(synthetic=true, rv=200) [2]
	// Total = 5 rows.
	if arrowTbl.NumRows() != 5 {
		t.Fatalf("expected 5 total rows, got %d", arrowTbl.NumRows())
	}

	// Verify synthetic flags and that pod-a received a synthetic DELETED tombstone at rv=200.
	uidIdx := arrowTbl.Schema().FieldIndices("_icekube_uid")[0]
	rvIdx := arrowTbl.Schema().FieldIndices("_icekube_rv")[0]
	opIdx := arrowTbl.Schema().FieldIndices("_icekube_op")[0]
	synIdx := arrowTbl.Schema().FieldIndices("_icekube_synthetic")[0]

	var foundLiveMod, foundSynDel, foundSynAddC bool
	uidChunks := arrowTbl.Column(uidIdx).Data().Chunks()
	rvChunks := arrowTbl.Column(rvIdx).Data().Chunks()
	opChunks := arrowTbl.Column(opIdx).Data().Chunks()
	synChunks := arrowTbl.Column(synIdx).Data().Chunks()

	for c := range uidChunks {
		uidArr := uidChunks[c].(*array.String)
		rvArr := rvChunks[c].(*array.Int64)
		opArr := opChunks[c].(*array.String)
		synArr := synChunks[c].(*array.Boolean)
		for row := 0; row < uidArr.Len(); row++ {
			uid, rv, op, syn := uidArr.Value(row), rvArr.Value(row), opArr.Value(row), synArr.Value(row)
			if uid == "uid-b" && op == batch.OpModified && rv == 105 && !syn {
				foundLiveMod = true
			}
			if uid == "uid-a" && op == batch.OpDeleted && rv == 200 && syn {
				foundSynDel = true
			}
			if uid == "uid-c" && op == batch.OpAdded && rv == 180 && syn {
				foundSynAddC = true
			}
		}
	}
	if !foundLiveMod || !foundSynDel || !foundSynAddC {
		t.Fatalf("missing expected rows: liveMod=%v synDel=%v synAddC=%v", foundLiveMod, foundSynDel, foundSynAddC)
	}

	// Verify ScanLiveUIDs reflects the exact live set {uid-b: 105, uid-c: 180} (uid-a deleted!).
	live, err := store.ScanLiveUIDs(context.Background(), table.Identifier{"k8s", "core_pods"}, "test-cluster")
	if err != nil {
		t.Fatalf("ScanLiveUIDs: %v", err)
	}
	if len(live) != 2 || live["uid-b"] != 105 || live["uid-c"] != 180 {
		t.Fatalf("unexpected live UIDs after 410 resync: %v", live)
	}

	// Verify removing test-cluster from kubeconfig synthesizes DELETED tombstones (_icekube_synthetic=true)
	// for all remaining live UIDs (uid-b and uid-c).
	r.tombstoneRemovedCluster(context.Background(), "test-cluster")

	liveAfterRemoval, err := store.ScanLiveUIDs(context.Background(), table.Identifier{"k8s", "core_pods"}, "test-cluster")
	if err != nil {
		t.Fatalf("ScanLiveUIDs after removal: %v", err)
	}
	if len(liveAfterRemoval) != 0 {
		t.Fatalf("expected 0 live UIDs after cluster removal, got %v", liveAfterRemoval)
	}
	tblAfterRemoval, err := cat.LoadTable(context.Background(), table.Identifier{"k8s", "core_pods"})
	if err != nil {
		t.Fatalf("LoadTable after removal: %v", err)
	}
	cpAfterRemoval, err := icebergstore.ReadCheckpoint(tblAfterRemoval, "test-cluster")
	if err != nil || cpAfterRemoval == nil || !cpAfterRemoval.Retired {
		t.Fatalf("expected a retired checkpoint (forcing a resync) after cluster removal, got %+v err=%v", cpAfterRemoval, err)
	}

	// Verify k8s.icekube_clusters metadata table recorded version + discovery + skippedResources.
	clustersTbl, err := cat.LoadTable(context.Background(), table.Identifier{"k8s", icebergstore.ClustersTableName})
	if err != nil {
		t.Fatalf("LoadTable k8s.icekube_clusters: %v", err)
	}
	clustersArrow, err := clustersTbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("Scan icekube_clusters: %v", err)
	}
	defer clustersArrow.Release()

	if clustersArrow.NumRows() != 1 {
		t.Fatalf("expected 1 row in icekube_clusters, got %d", clustersArrow.NumRows())
	}
	verCol := clustersArrow.Column(clustersArrow.Schema().FieldIndices("version")[0]).Data().Chunk(0).(*array.Struct)
	gitVer := verCol.Field(2).(*array.String).Value(0)
	if gitVer != "v1.32.1" {
		t.Fatalf("expected icekube_clusters version.gitVersion=v1.32.1, got %q", gitVer)
	}
	skipList := clustersArrow.Column(clustersArrow.Schema().FieldIndices("skippedResources")[0]).Data().Chunk(0).(*array.List)
	start, end := skipList.ValueOffsets(0)
	if end-start != 1 {
		t.Fatalf("expected 1 skipped resource, got %d", end-start)
	}
	skipped := skipList.ListValues().(*array.String).Value(int(start))
	if skipped != "example.io/v1/widgets" {
		t.Fatalf("expected skipped resource example.io/v1/widgets, got %q", skipped)
	}
	ncCol := clustersArrow.Column(clustersArrow.Schema().FieldIndices("namedCluster")[0]).Data().Chunk(0).(*array.Struct)
	if gotName := ncCol.Field(0).(*array.String).Value(0); gotName != "test-cluster" {
		t.Fatalf("expected icekube_clusters namedCluster.name=test-cluster, got %q", gotName)
	}
	clStruct := ncCol.Field(1).(*array.Struct)
	if gotServer := clStruct.Field(0).(*array.String).Value(0); gotServer != srv.URL {
		t.Fatalf("expected icekube_clusters namedCluster.cluster.server=%q, got %q", srv.URL, gotServer)
	}
}
