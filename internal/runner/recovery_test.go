package runner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
)

var podsIdent = table.Identifier{"k8s", "core_pods"}

const initialEventsEnd = `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"100","annotations":{"k8s.io/initial-events-end":"true"}}}}` + "\n"

func jsonWatchEvent(op, uid, rv, nodeName string) string {
	return fmt.Sprintf(`{"type":%q,"object":{"metadata":{"name":%q,"uid":%q,"resourceVersion":%q},"spec":{"nodeName":%q}}}`+"\n", op, uid, uid, rv, nodeName)
}

func newTestCatalog(t *testing.T) catalog.Catalog {
	t.Helper()
	dir := t.TempDir()
	cat, err := catalog.Load(context.Background(), "recovery", iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(dir, "catalog.db") + "?_busy_timeout=5000",
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   "file://" + filepath.Join(dir, "warehouse"),
	})
	if err != nil {
		t.Fatalf("load catalog: %v", err)
	}
	return cat
}

// newJSONAPIServer serves discovery, OpenAPI and pods for a JSON-only client.
func newJSONAPIServer(t *testing.T, coreAPI func() string, pods http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body := ""
		switch r.URL.Path {
		case "/version":
			body = testVersionJSON
		case "/openapi/v3":
			body = testOpenAPIV3Index
		case "/openapi/v3/api/v1":
			body = testOpenAPIV3CoreV1
		case "/api", "/apis":
			w.Header().Set("Content-Type", "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList")
			body = testAggregatedAPIs
			if r.URL.Path == "/api" {
				body = coreAPI()
			}
		case "/api/v1/pods":
			if r.URL.Query().Get("watch") != "true" {
				_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1000"},"items":[]}`))
				return
			}
			pods(w, r)
			return
		default:
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv
}

func podsAvailable() string { return testAggregatedCoreAPI }

func newTestRunner(t *testing.T, store *icebergstore.Store, mode string) *Runner {
	t.Helper()
	cfg := &config.Config{
		Owner:         "o",
		Catalog:       config.CatalogConfig{Name: "recovery", Namespace: "k8s"},
		StaleTTL:      time.Hour,
		FlushInterval: 50 * time.Millisecond,
		MaxBatchBytes: 4096,
		Resources:     []config.ResourceConfig{{Version: "v1", Resource: "pods", Kind: "Pod", Mode: mode}},
	}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}
	return New(cfg, store, nil)
}

func tableRows(t *testing.T, cat catalog.Catalog) []string {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), podsIdent)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	at, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	defer at.Release()
	col := func(name string) []arrow.Array {
		return at.Column(at.Schema().FieldIndices(name)[0]).Data().Chunks()
	}
	uids, rvs, ops := col("__uid"), col("__rv"), col("__op")
	var out []string
	for c := range uids {
		for i := 0; i < uids[c].Len(); i++ {
			out = append(out, fmt.Sprintf("%s@%d %s", uids[c].(*array.String).Value(i), rvs[c].(*array.Int64).Value(i), ops[c].(*array.String).Value(i)))
		}
	}
	slices.Sort(out)
	return out
}

func checkpoint(t *testing.T, cat catalog.Catalog, cluster string) *icebergstore.Checkpoint {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), podsIdent)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	cp, err := icebergstore.ReadCheckpoint(tbl, cluster)
	if err != nil {
		t.Fatalf("ReadCheckpoint: %v", err)
	}
	return cp
}

func ensurePods(t *testing.T, store *icebergstore.Store, appendMode bool) *encoder.BatchEncoder {
	t.Helper()
	str, long := iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Int64
	mode := "upsert"
	if appendMode {
		mode = "append"
	}
	tbl, err := store.EnsureResourceTable(context.Background(), podsIdent, iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "__cluster", Type: str, Required: true},
		iceberg.NestedField{ID: 2, Name: "__uid", Type: str, Required: true},
		iceberg.NestedField{ID: 3, Name: "__rv", Type: long, Required: true},
		iceberg.NestedField{ID: 4, Name: "__op", Type: str, Required: true},
		iceberg.NestedField{ID: 5, Name: "__synthetic", Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: 6, Name: "__ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	), appendMode, mode, "v1/pods")
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	enc, err := encoder.NewBatchEncoder(tbl.Schema(), nil)
	if err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}
	return enc
}

func jsonClient(t *testing.T, url string) *k8s.StreamClient {
	t.Helper()
	client, err := k8s.NewStreamClient(&rest.Config{Host: url}, true)
	if err != nil {
		t.Fatalf("NewStreamClient: %v", err)
	}
	return client
}

// An object that did not change while its cluster was considered stale must be
// live again once the cluster is reachable.
func TestObjectsReturnAfterStaleTTL(t *testing.T) {
	ctx := context.Background()
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	rc := r.cfg.Resources[0]
	enc := ensurePods(t, store, true)
	srv := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-1", "50", "n") + initialEventsEnd))
	})
	client := jsonClient(t, srv.URL)

	if _, err := r.resyncFullList(ctx, r.store, client, enc, podsIdent, "c", rc, nil, r.logger, nil); err != nil {
		t.Fatalf("cold start: %v", err)
	}
	if err := r.tombstoneRemovedCluster(ctx, "c"); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	if live, _ := store.ScanLiveUIDs(ctx, podsIdent, "c"); len(live) != 0 {
		t.Fatalf("still live after tombstoning: %v", live)
	}
	cp := checkpoint(t, cat, "c")
	if cp == nil || !cp.Retired || cp.RV != "100" {
		t.Fatalf("checkpoint %+v must not allow resuming the watch", cp)
	}
	if _, err := r.resyncFullList(ctx, r.store, client, enc, podsIdent, "c", rc, cp, r.logger, nil); err != nil {
		t.Fatalf("resync: %v", err)
	}
	if live, _ := store.ScanLiveUIDs(ctx, podsIdent, "c"); len(live) != 1 || live["uid-1"] != 50 {
		t.Fatalf("live=%v, want uid-1@50", live)
	}
}

// Changes delivered between the initial objects and the end bookmark are covered
// by the bookmark's resourceVersion, so nothing will replay them.
func TestResyncAppliesChangesDuringWatchList(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"append", "upsert"} {
		t.Run(mode, func(t *testing.T) {
			cat := newTestCatalog(t)
			store := icebergstore.NewStore(cat)
			r := newTestRunner(t, store, mode)
			enc := ensurePods(t, store, mode == "append")
			srv := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "kept", "50", "n") +
					jsonWatchEvent("ADDED", "changed", "51", "n") +
					jsonWatchEvent("ADDED", "deleted", "52", "n") +
					jsonWatchEvent("MODIFIED", "changed", "90", "n") +
					jsonWatchEvent("DELETED", "deleted", "95", "n") + initialEventsEnd))
			})
			client := jsonClient(t, srv.URL)
			resync := r.resyncFullList
			if mode == "upsert" {
				resync = r.resyncUpsertOverwrite
			}
			cp, err := resync(ctx, store, client, enc, podsIdent, "c", r.cfg.Resources[0], nil, r.logger, nil)
			if err != nil {
				t.Fatalf("resync: %v", err)
			}
			if cp.RV != "100" || checkpoint(t, cat, "c").RV != "100" {
				t.Fatalf("checkpoint=%+v, want rv 100", cp)
			}
			live, err := store.ScanLiveUIDs(ctx, podsIdent, "c")
			if err != nil {
				t.Fatalf("ScanLiveUIDs: %v", err)
			}
			if len(live) != 2 || live["kept"] != 50 || live["changed"] != 90 {
				t.Fatalf("live=%v, want kept@50 changed@90", live)
			}
			if rows := tableRows(t, cat); mode == "upsert" && len(rows) != 2 {
				t.Fatalf("upsert table rows=%q, want 2", rows)
			}
		})
	}
}

// failOnceCatalog blocks and then fails the first pods LoadTable after arming.
type failOnceCatalog struct {
	catalog.Catalog
	armed            atomic.Bool
	entered, release chan struct{}
}

func (c *failOnceCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if ident[len(ident)-1] == "core_pods" && c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
		return nil, errors.New("catalog 503")
	}
	return c.Catalog.LoadTable(ctx, ident)
}

// A failed flush has already drained its events. A later flush that was waiting
// for it must not commit a checkpoint past them.
func TestFailedFlushIsNotSkippedByLaterFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cat := &failOnceCatalog{Catalog: newTestCatalog(t), entered: make(chan struct{}), release: make(chan struct{})}
	r := newTestRunner(t, icebergstore.NewStore(cat), "append")

	watches := make(chan string, 20)
	var first sync.Once
	srv := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, req *http.Request) {
		flush := w.(http.Flusher).Flush
		if req.URL.Query().Get("sendInitialEvents") == "true" {
			_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-0", "50", "n") + initialEventsEnd))
			return
		}
		watches <- req.URL.Query().Get("resourceVersion")
		first.Do(func() {
			cat.armed.Store(true)
			_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-A", "110", "n")))
			flush()
			<-cat.entered // interval flush of uid-A is in progress
			_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-B", "120", strings.Repeat("x", 5000))))
			flush()
			time.Sleep(300 * time.Millisecond) // size-triggered flush of uid-B is waiting
			close(cat.release)
		})
		flush()
		<-req.Context().Done()
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.runStreamLoop(ctx, config.ClusterEntry{Name: "c", RestConfig: &rest.Config{Host: srv.URL}}, r.cfg.Resources[0])
	}()
	for i, want := range []string{"100", "100"} {
		select {
		case got := <-watches:
			if got != want {
				t.Fatalf("watch %d started from rv=%s, want %s (uid-A@110 would be lost)", i, got, want)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for watch %d", i)
		}
	}
	cancel()
	<-done
}

func seedCluster(t *testing.T, store *icebergstore.Store, enc *encoder.BatchEncoder, r *Runner, url, cluster string, age time.Duration) {
	t.Helper()
	ctx := context.Background()
	cp, err := r.resyncFullList(ctx, r.store, jsonClient(t, url), enc, podsIdent, cluster, r.cfg.Resources[0], nil, r.logger, nil)
	if err != nil {
		t.Fatalf("seed %s: %v", cluster, err)
	}
	if _, err := store.AppendWithCheckpoint(ctx, podsIdent, cluster, nil, cp, icebergstore.Checkpoint{
		RV: cp.RV, Owner: cp.Owner, UpdatedAt: time.Now().UTC().Add(-age),
	}); err != nil {
		t.Fatalf("age %s: %v", cluster, err)
	}
}

func TestSweepOrphanedClusters(t *testing.T) {
	ctx := context.Background()
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	enc := ensurePods(t, store, true)
	srv := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-1", "50", "n") + initialEventsEnd))
	})
	seedCluster(t, store, enc, r, srv.URL, "removed", 2*time.Hour)
	seedCluster(t, store, enc, r, srv.URL, "configured", 2*time.Hour)
	seedCluster(t, store, enc, r, srv.URL, "other-deployment", time.Minute)

	r.sweepOrphanedClusters(ctx, map[string]bool{"configured": true}, r.activePeers)

	for cluster, want := range map[string]int{"removed": 0, "configured": 1, "other-deployment": 1} {
		live, err := store.ScanLiveUIDs(ctx, podsIdent, cluster)
		if err != nil {
			t.Fatalf("ScanLiveUIDs: %v", err)
		}
		if len(live) != want {
			t.Errorf("%s: %d live objects, want %d", cluster, len(live), want)
		}
	}
}

func TestSkippedResourceStartsOnceServed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var probes atomic.Int32
	started := make(chan struct{}, 10)
	srv := newJSONAPIServer(t, func() string {
		if probes.Add(1) == 1 {
			return testAggregatedAPIs
		}
		return testAggregatedCoreAPI
	}, func(w http.ResponseWriter, req *http.Request) {
		started <- struct{}{}
		_, _ = w.Write([]byte(initialEventsEnd))
	})
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	r.reprobeInterval = 50 * time.Millisecond

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.runCluster(ctx, config.ClusterEntry{Name: "c", RestConfig: &rest.Config{Host: srv.URL}}, nil, make(chan struct{}))
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("stream for the newly served resource never started")
	}
	cancel()
	<-done
}

func TestIncompleteWatchListDiscardsStagedFiles(t *testing.T) {
	for _, mode := range []string{"append", "upsert"} {
		t.Run(mode, func(t *testing.T) {
			cat := newTestCatalog(t)
			store := icebergstore.NewStore(cat)
			r := newTestRunner(t, store, mode)
			enc := ensurePods(t, store, mode == "append")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case req.URL.Path != "/api/v1/pods":
					http.NotFound(w, req)
				case req.URL.Query().Get("watch") == "true":
					_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "ghost", "2", "n")))
				default:
					_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"3"},"items":[{"metadata":{"uid":"kept","resourceVersion":"3"}}]}`))
				}
			}))
			defer srv.Close()
			rc := r.cfg.Resources[0]
			rc.MaxBatchBytes = 1
			cp, err := r.resyncFullList(t.Context(), r.store, jsonClient(t, srv.URL), enc, podsIdent, "c", rc, nil, r.logger, nil)
			if err != nil {
				t.Fatal(err)
			}
			if rows := tableRows(t, cat); cp.RV != "3" || len(rows) != 1 || !strings.Contains(rows[0], "kept") {
				t.Fatalf("checkpoint=%+v rows=%v", cp, rows)
			}
		})
	}
}

func TestReconnectDetectsReplacementWithHigherRV(t *testing.T) {
	for _, mode := range []string{"append", "upsert"} {
		for _, initialFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/initialFailure=%t", mode, initialFailure), func(t *testing.T) {
				testReconnectReplacement(t, mode, initialFailure)
			})
		}
	}
}

func testReconnectReplacement(t *testing.T, mode string, initialFailure bool) {
	var switched atomic.Bool
	var watches, reads atomic.Int32
	inner := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sendInitialEvents") == "true" {
			uid := "old"
			rv := "100"
			if switched.Load() {
				uid = "new"
				rv = "9000"
			}
			fmt.Fprint(w, jsonWatchEvent("ADDED", uid, rv, "n")+strings.Replace(initialEventsEnd, "100", rv, 1))
			return
		}
		if watches.Add(1) == 1 {
			switched.Store(true)
			return
		}
		holdWatch(w, r)
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/kube-system" {
			if reads.Add(1) == 1 && initialFailure {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintf(w, `{"metadata":{"uid":"cluster-%t"}}`, switched.Load())
			return
		}
		if r.URL.Query().Get("limit") == "1" {
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"9000"}}`)
			return
		}
		inner.Config.Handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	s := icebergstore.NewStore(newTestCatalog(t))
	r := newTestRunner(t, s, mode)
	streamUntil(t, r, config.ClusterEntry{Name: "c", RestConfig: &rest.Config{Host: srv.URL}}, func() bool { return watches.Load() > 1 })
	if got := liveUIDs(t, s); !slices.Equal(got, []string{"new"}) {
		t.Fatal("identity reads", reads.Load(), "live", got)
	}
}

func TestInvalidStartupContextIsNotOrphaned(t *testing.T) {
	s := icebergstore.NewStore(newTestCatalog(t))
	r := newTestRunner(t, s, "append")
	enc := ensurePods(t, s, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rec, err := enc.Encode("c", time.Now().Add(-2*time.Hour), []batch.Event{{UID: "pod", ResourceVersion: "1", Op: batch.OpAdded}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	_, err = s.AppendWithCheckpoint(ctx, podsIdent, "c", []arrow.RecordBatch{rec}, nil, icebergstore.Checkpoint{RV: "1", UpdatedAt: time.Now().Add(-2 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/config"
	err = os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://c.invalid
    certificate-authority: missing.pem
- name: ok
  cluster:
    server: https://ok.invalid
contexts:
- name: c
  context:
    cluster: c
- name: ok
  context:
    cluster: ok
`), 0600)
	if err != nil {
		t.Fatal(err)
	}
	w := config.KubeconfigWatcher{Path: path}
	err = w.RunWithConfigured(ctx, func(entries map[string]config.ClusterEntry, names map[string]bool) {
		if len(entries) != 1 || !names["c"] {
			t.Fatalf("entries=%v names=%v", entries, names)
		}
		r.sweepOrphanedClusters(ctx, names, []string{"0"})
		cancel()
	})
	if err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if len(liveUIDs(t, s)) != 1 {
		t.Fatal("configured cluster tombstoned")
	}
}
