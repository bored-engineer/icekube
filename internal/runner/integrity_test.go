package runner

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/compactor"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestSchemaRefreshPreservesBufferedField(t *testing.T) {
	cat := newTestCatalog(t)
	r := newTestRunner(t, icebergstore.NewStore(cat), "append")
	f := &fakeCluster{rv: "100"}
	f.openapi = func() string {
		if f.watches.Load() == 0 {
			return testOpenAPIV3Index
		}
		return strings.Replace(testOpenAPIV3Index, "/openapi/v3/api/v1", "/openapi/v3/api/v1?hash=2", 1)
	}
	f.watch = func(w http.ResponseWriter, q *http.Request) {
		if f.watches.Load() > 1 {
			holdWatch(w, q)
			return
		}
		fmt.Fprint(w, `{"type":"ADDED","object":{"metadata":{"uid":"u","resourceVersion":"101"},"newField":"value"}}`)
	}
	e := f.start(t)
	old := e.RestConfig.Host
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Query().Get("sendInitialEvents") == "true" && f.watches.Load() > 0 {
			fmt.Fprint(w, `{"type":"ADDED","object":{"metadata":{"uid":"u","resourceVersion":"101"},"newField":"value"}}`+"\n"+strings.Replace(initialEventsEnd, `"100"`, `"101"`, 1))
			return
		}
		if q.URL.Query().Get("limit") == "1" {
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"101"}}`)
			return
		}
		if q.URL.Path == "/openapi/v3/api/v1" && f.watches.Load() > 0 {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, strings.Replace(testOpenAPIV3CoreV1, `"spec": {`, `"newField":{"type":"string"},"spec": {`, 1))
			return
		}
		http.Redirect(w, q, old+q.URL.RequestURI(), 307)
	}))
	defer s.Close()
	e.RestConfig.Host = s.URL
	streamUntil(t, r, e, func() bool { return f.watches.Load() >= 2 })
	tbl, err := cat.LoadTable(t.Context(), podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	a, err := tbl.Scan().ToArrowTable(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	c := a.Column(a.Schema().FieldIndices("newField")[0])
	if c.Len() != 1 || c.NullN() != 0 || c.Data().Chunk(0).(*array.String).Value(0) != "value" {
		t.Errorf("rv=%s rows=%v newField nulls=%d", checkpoint(t, cat, "c").RV, tableRows(t, cat), c.NullN())
	}
}

func TestCompactionRemovesUnmatchedDeletes(t *testing.T) {
	ctx := t.Context()
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	enc := ensurePods(t, store, false)
	r := newTestRunner(t, store, "upsert")
	var prev *icebergstore.Checkpoint
	for i, op := range []string{"ADDED", "DELETED", "ADDED", "DELETED"} {
		rv := fmt.Sprint(i + 1)
		cp := r.nextCheckpoint(prev, rv)
		if err := r.upsertEvents(ctx, r.store, enc, podsIdent, "c", []batch.Event{{Op: op, UID: fmt.Sprint(i / 2), ResourceVersion: rv}}, prev, &cp); err != nil {
			t.Fatal(err)
		}
		prev = &cp
		if _, err := compactor.CompactTable(ctx, cat, podsIdent, compactor.Options{MinFilesToCompact: 1}); err != nil {
			t.Fatal(err)
		}
	}
	tbl, err := cat.LoadTable(ctx, podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := tbl.CurrentSnapshot().Manifests(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, m := range ms {
		if m.ManifestContent() == iceberg.ManifestContentDeletes {
			for _, err := range m.Entries(ctx, fs, true) {
				if err != nil {
					t.Fatal(err)
				}
				n++
			}
		}
	}
	if n > 0 || len(tableRows(t, cat)) != 0 {
		t.Errorf("live delete files=%d rows=%v", n, tableRows(t, cat))
	}
}

func TestUpsertRejectsMissingUID(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "upsert")
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "a", "90", "n")}}
	streamUntil(t, r, f.start(t), func() bool { return f.watches.Load() > 0 })
	g := &fakeCluster{rv: "101", uid: "new", initial: []string{jsonWatchEvent("ADDED", "", "91", "n")}}
	entry := g.start(t)
	enc := ensurePods(t, store, false)
	_, err := r.resyncFullList(t.Context(), r.store, jsonClient(t, entry.RestConfig.Host), enc, podsIdent, "c", r.cfg.Resources[0], checkpoint(t, cat, "c"), r.logger, nil)
	if err == nil || checkpoint(t, cat, "c").RV != "100" {
		t.Errorf("invalid list committed: %v", tableRows(t, cat))
	}
}

func TestOpaqueCursorOrdersNumericLookingEvents(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.cfg.Resources[0].MaxBatchBytes = 1
	f := &fakeCluster{rv: "opaque-start"}
	f.watch = func(w http.ResponseWriter, q *http.Request) {
		fmt.Fprint(w, jsonWatchEvent("ADDED", "u", "10", "n")+jsonWatchEvent("DELETED", "u", "2", "n")+strings.Replace(initialEventsEnd, `"100"`, `"opaque-end"`, 1))
		holdWatch(w, q)
	}
	streamUntil(t, r, f.start(t), func() bool {
		if f.watches.Load() == 0 {
			return false
		}
		return checkpoint(t, cat, "c").RV == "2"
	})
	if len(liveUIDs(t, store)) > 0 {
		t.Errorf("deleted object still live: %v", tableRows(t, cat))
	}
}

func TestReadinessAndReprobe(t *testing.T) {
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	r.reprobeInterval = 50 * time.Millisecond
	if r.Ready() {
		t.Fatal("ready before first assignment")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	defer r.stopAll()
	r.reconcileClusters(ctx, nil, []string{"0"})
	if !r.Ready() {
		t.Fatal("idle shard is not ready")
	}
	f := &fakeCluster{rv: "100"}
	var probes atomic.Int32
	f.coreAPI = func() string {
		if probes.Add(1) == 1 {
			return strings.Replace(testAggregatedCoreAPI, `"kind": "Pod"`, `"kind": "Other"`, 1)
		}
		return testAggregatedCoreAPI
	}
	entry := f.start(t)
	r.reconcileClusters(ctx, map[string]config.ClusterEntry{"c": entry}, []string{"0"})
	for !r.Ready() && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if !r.Ready() || probes.Load() < 2 {
		t.Fatal("mismatched kind must be skipped until discovery agrees")
	}
	for probes.Load() < 3 && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if probes.Load() < 3 {
		t.Fatal("no periodic probe with all streams running")
	}
	cancel()
	r.stopAll()
	if r.Ready() {
		t.Fatal("ready after shutdown")
	}
}

// Coalescing an add and delete into one delete can produce a partition with
// only a delete file. No data scan task will ever reference it.
func TestDeleteOnlyPartitionCleanup(t *testing.T) {
	for _, cleanup := range []string{"compact", "remove", "overwrite"} {
		t.Run(cleanup, func(t *testing.T) {
			ctx := t.Context()
			cat := newTestCatalog(t)
			store := icebergstore.NewStore(cat)
			enc := ensurePods(t, store, false)
			r := newTestRunner(t, store, "upsert")
			for _, cluster := range []string{"a", "b"} {
				cp := r.nextCheckpoint(nil, "1")
				if err := r.upsertEvents(ctx, r.store, enc, podsIdent, cluster, []batch.Event{{Op: batch.OpDeleted, UID: "u", ResourceVersion: "1"}}, nil, &cp); err != nil {
					t.Fatal(err)
				}
			}
			switch cleanup {
			case "compact":
				if _, err := compactor.CompactTable(ctx, cat, podsIdent, compactor.Options{Clusters: []string{"a"}}); err != nil {
					t.Fatal(err)
				}
			case "remove":
				if err := store.DeleteCluster(ctx, podsIdent, "a"); err != nil {
					t.Fatal(err)
				}
			case "overwrite":
				stage, err := store.NewStage(ctx, podsIdent)
				if err != nil {
					t.Fatal(err)
				}
				defer stage.Abort()
				prev := checkpoint(t, cat, "a")
				if _, err := stage.Commit(ctx, "a", prev, r.nextCheckpoint(prev, "2"), true); err != nil {
					t.Fatal(err)
				}
			}
			tbl, err := store.LoadTable(ctx, podsIdent)
			if err != nil {
				t.Fatal(err)
			}
			for cluster, want := range map[string]int{"a": 0, "b": 1} {
				files, err := icebergstore.ClusterDeletes(ctx, tbl, cluster)
				if err != nil || len(files) != want {
					t.Fatalf("cluster %s: %d live deletes, want %d, err=%v", cluster, len(files), want, err)
				}
			}
		})
	}
}

func TestOpaqueBookmarkPersistedBeforeRestart(t *testing.T) {
	cat := newTestCatalog(t)
	r := newTestRunner(t, icebergstore.NewStore(cat), "append")
	f := &fakeCluster{rv: "100", watch: func(w http.ResponseWriter, req *http.Request) {
		fmt.Fprintln(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"opaque-token"}}}`)
		holdWatch(w, req)
	}}
	streamUntil(t, r, f.start(t), func() bool {
		if f.watches.Load() == 0 {
			return false
		}
		return checkpoint(t, cat, "c").RV == "opaque-token"
	})
	if checkpoint(t, cat, "c").OpaqueMicros == 0 {
		t.Fatal("bookmark did not activate opaque ordering")
	}
}
