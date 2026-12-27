package runner

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
)

// fakeCluster is an API server whose identity, resourceVersion, and pods can change.
type fakeCluster struct {
	uid     string // kube-system UID; forbidden if empty
	rv      string
	initial []string // WatchList events
	watch   func(w http.ResponseWriter, r *http.Request)

	coreAPI   func() string
	openapi   func() string // openapi v3 index
	watches   atomic.Int32
	resyncs   atomic.Int32
	schemaHit atomic.Int32
}

func holdWatch(w http.ResponseWriter, r *http.Request) {
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func (f *fakeCluster) start(t *testing.T) config.ClusterEntry {
	t.Helper()
	if f.watch == nil {
		f.watch = holdWatch
	}
	if f.coreAPI == nil {
		f.coreAPI = podsAvailable
	}
	inner := newJSONAPIServer(t, f.coreAPI, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sendInitialEvents") == "true" {
			f.resyncs.Add(1)
			_, _ = w.Write([]byte(strings.Join(f.initial, "") + strings.Replace(initialEventsEnd, `"100"`, fmt.Sprintf("%q", f.rv), 1)))
			return
		}
		f.watches.Add(1)
		f.watch(w, r)
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/namespaces/kube-system":
			if f.uid == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = fmt.Fprintf(w, `{"metadata":{"uid":%q}}`, f.uid)
		case r.URL.Path == "/api/v1/pods" && r.URL.Query().Get("limit") == "1":
			_, _ = fmt.Fprintf(w, `{"metadata":{"resourceVersion":%q}}`, f.rv)
		case r.URL.Path == "/openapi/v3" && f.openapi != nil:
			_, _ = w.Write([]byte(f.openapi()))
		default:
			if strings.HasPrefix(r.URL.Path, "/openapi/v3/api") {
				f.schemaHit.Add(1)
			}
			inner.Config.Handler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return config.ClusterEntry{Name: "c", Fingerprint: srv.URL, RestConfig: &rest.Config{Host: srv.URL}}
}

func liveUIDs(t *testing.T, store *icebergstore.Store) []string {
	t.Helper()
	live, err := store.ScanLiveUIDs(context.Background(), podsIdent, "c")
	if err != nil {
		t.Fatalf("ScanLiveUIDs: %v", err)
	}
	var out []string
	for uid := range live {
		out = append(out, uid)
	}
	slices.Sort(out)
	return out
}

// streamUntil runs the stream until cond holds, failing the test after 10s.
func streamUntil(t *testing.T, r *Runner, entry config.ClusterEntry, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.runStreamLoop(ctx, entry, r.cfg.Resources[0])
	}()
	defer func() { cancel(); <-done }()
	for !cond() {
		if ctx.Err() != nil {
			t.Fatal("timed out waiting for the stream")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestClusterReplacedOrRestored(t *testing.T) {
	tests := []struct {
		name     string
		next     fakeCluster
		wantLive []string
	}{
		{
			name:     "rebuilt with lower resourceVersion",
			next:     fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "new", "50", "n")}},
			wantLive: []string{"new", "watched"},
		},
		{
			// Only the kube-system UID gives this away.
			name:     "rebuilt with higher resourceVersion",
			next:     fakeCluster{uid: "cluster-2", rv: "9000", initial: []string{jsonWatchEvent("ADDED", "new", "8000", "n")}},
			wantLive: []string{"new", "watched"},
		},
		{
			// The same objects return at older versions, including a deleted one.
			name: "etcd restored from backup",
			next: fakeCluster{uid: "cluster-1", rv: "100", initial: []string{
				jsonWatchEvent("ADDED", "old", "40", "n"), jsonWatchEvent("ADDED", "gone", "50", "n"),
			}},
			wantLive: []string{"gone", "old", "watched"},
		},
	}
	for _, mode := range []string{"append", "upsert"} {
		for i := range tests {
			tt := &tests[i]
			t.Run(mode+"/"+tt.name, func(t *testing.T) {
				cat := newTestCatalog(t)
				store := icebergstore.NewStore(cat)
				r := newTestRunner(t, store, mode)

				old := &fakeCluster{uid: "cluster-1", rv: "5000", initial: []string{
					jsonWatchEvent("ADDED", "old", "4000", "n"), jsonWatchEvent("ADDED", "gone", "4100", "n"),
				}}
				old.watch = func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Query().Get("resourceVersion") == "5000" {
						_, _ = w.Write([]byte(jsonWatchEvent("DELETED", "gone", "5001", "n")))
					}
					holdWatch(w, req)
				}
				streamUntil(t, r, old.start(t), func() bool {
					tbl, err := cat.LoadTable(context.Background(), podsIdent)
					if err != nil {
						return false
					}
					cp, _ := icebergstore.ReadCheckpoint(tbl, "c")
					return cp != nil && cp.RV == "5001"
				})
				if got := liveUIDs(t, store); !slices.Equal(got, []string{"old"}) {
					t.Fatalf("live before replacement: %v", got)
				}
				if cp := checkpoint(t, cat, "c"); cp.ClusterUID != "cluster-1" {
					t.Fatalf("checkpoint does not identify the cluster: %+v", cp)
				}

				next := &fakeCluster{uid: tt.next.uid, rv: tt.next.rv, initial: tt.next.initial}
				watchRV := batch.ParseRV(next.rv) + 1
				next.watch = func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Query().Get("resourceVersion") == next.rv {
						_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "watched", fmt.Sprint(watchRV), "n")))
					}
					holdWatch(w, req)
				}
				streamUntil(t, r, next.start(t), func() bool {
					return checkpoint(t, cat, "c").RV == fmt.Sprint(watchRV)
				})
				if got := liveUIDs(t, store); !slices.Equal(got, tt.wantLive) {
					t.Fatalf("live=%v, want %v; rows=%q", got, tt.wantLive, tableRows(t, cat))
				}
				if n := next.resyncs.Load(); n != 1 && !(mode == "append" && n == 2) {
					t.Fatalf("%d resyncs", n)
				}
			})
		}
	}
}

func TestGoneKeepsBufferedEvents(t *testing.T) {
	cat := newTestCatalog(t)
	r := newTestRunner(t, icebergstore.NewStore(cat), "append")
	off := false
	r.cfg.Resources[0].Coalesce = &off
	r.cfg.Resources[0].FlushInterval = time.Hour
	f := &fakeCluster{rv: "100"}
	f.watch = func(w http.ResponseWriter, req *http.Request) {
		if f.watches.Load() == 1 {
			_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "short", "101", "n") + jsonWatchEvent("DELETED", "short", "102", "n") +
				`{"type":"ERROR","object":{"kind":"Status","code":410,"reason":"Expired"}}` + "\n"))
			return
		}
		holdWatch(w, req)
	}
	f.rv = "102"
	streamUntil(t, r, f.start(t), func() bool { return f.watches.Load() >= 2 })
	if got, want := tableRows(t, cat), []string{"short@101 ADDED", "short@102 DELETED"}; !slices.Equal(got, want) {
		t.Fatalf("rows=%q, want %q", got, want)
	}
}

func TestStaleTTLNeedsPersistentFailure(t *testing.T) {
	for _, grace := range []time.Duration{time.Minute, 0} {
		t.Run(grace.String(), func(t *testing.T) {
			cat := newTestCatalog(t)
			store := icebergstore.NewStore(cat)
			r := newTestRunner(t, store, "append")
			r.staleGrace = grace
			f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "pod", "50", "n")}}
			f.watch = func(w http.ResponseWriter, req *http.Request) {
				if f.watches.Load() == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				holdWatch(w, req)
			}
			entry := f.start(t)
			seedCluster(t, store, ensurePods(t, store, true), r, entry.RestConfig.Host, "c", 48*time.Hour)
			streamUntil(t, r, entry, func() bool { return f.watches.Load() >= 2 })
			tombstoned := slices.Contains(tableRows(t, cat), "pod@50 DELETED")
			if want := grace == 0; tombstoned != want {
				t.Fatalf("tombstoned=%v, want %v", tombstoned, want)
			}
		})
	}
}

// Objects of a removed CRD go stale, and repeated probes add no further rows.
func TestUnservedResourceGoesStale(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.reprobeInterval = 50 * time.Millisecond
	r.staleGrace = 0
	var probes atomic.Int32
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "pod", "50", "n")},
		coreAPI: func() string { probes.Add(1); return testAggregatedAPIs }}
	entry := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, entry.RestConfig.Host, "c", 48*time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go r.runCluster(ctx, entry, nil, done)
	for probes.Load() < 5 && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if live := liveUIDs(t, store); len(live) != 0 {
		t.Fatalf("still live: %v", live)
	}
	tbl, err := cat.LoadTable(context.Background(), table.Identifier{"k8s", icebergstore.ClustersTableName})
	if err != nil {
		t.Fatal(err)
	}
	at, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	if at.NumRows() != 1 {
		t.Fatalf("%d icekube_clusters rows after %d probes, want 1", at.NumRows(), probes.Load())
	}
}

func TestReconnectsBackOff(t *testing.T) {
	for name, status := range map[string]int{"clean close": 200, "gone": 410} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
			f := &fakeCluster{rv: "100", watch: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }}
			entry := f.start(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			r.runStreamLoop(ctx, entry, r.cfg.Resources[0])
			// 100ms, 200ms, 400ms, 800ms, ...
			if n := f.watches.Load(); n < 2 || n > 6 {
				t.Fatalf("%d watches in 2s", n)
			}
		})
	}
}

func TestSchemaChangeRestartsStream(t *testing.T) {
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	f := &fakeCluster{rv: "100"}
	f.openapi = func() string {
		if f.watches.Load() == 0 {
			return testOpenAPIV3Index
		}
		return strings.Replace(testOpenAPIV3Index, "/openapi/v3/api/v1", "/openapi/v3/api/v1?hash=2", 1)
	}
	f.watch = func(w http.ResponseWriter, req *http.Request) {
		if f.watches.Load() > 1 {
			holdWatch(w, req)
		}
	}
	streamUntil(t, r, f.start(t), func() bool { return f.watches.Load() >= 2 })
	if n := f.schemaHit.Load(); n != 2 {
		t.Fatalf("schema fetched %d times, want 2", n)
	}
	if n := f.resyncs.Load(); n != 1 {
		t.Fatalf("%d resyncs, want 1", n)
	}
}

// Clusters are canceled together, so one slow to stop does not delay the others.
func TestStopAllCancelsBeforeWaiting(t *testing.T) {
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	canceled := make(chan struct{}, 2)
	for _, name := range []string{"a", "b"} {
		done := make(chan struct{})
		r.clusters[name] = &activeCluster{done: done, cancel: func() {
			canceled <- struct{}{}
			go func() {
				for len(canceled) < 2 {
					time.Sleep(time.Millisecond)
				}
				close(done)
			}()
		}}
	}
	finished := make(chan struct{})
	go func() { r.stopAll(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("stopAll waits for one cluster before canceling the next")
	}
}

// A quiet but healthy stream must not look stale to other deployments.
func TestQuietStreamRenewsCheckpoint(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	f := &fakeCluster{rv: "100", watch: func(http.ResponseWriter, *http.Request) {}}
	entry := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, entry.RestConfig.Host, "c", 50*time.Minute)
	streamUntil(t, r, entry, func() bool { return f.watches.Load() >= 3 })
	cp := checkpoint(t, cat, "c")
	if age := time.Since(cp.UpdatedAt); age > time.Minute || cp.RV != "100" {
		t.Fatalf("checkpoint rv=%s age=%s, want 100 and recent", cp.RV, age)
	}
	tbl, err := cat.LoadTable(context.Background(), podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	if tbl.CurrentSnapshot() == nil {
		t.Fatal("heartbeat did not advance the snapshot fence")
	}
	if files, err := tbl.Scan().PlanFiles(t.Context()); err != nil || len(files) != 0 {
		t.Fatalf("heartbeat files=%d err=%v", len(files), err)
	}
}

func TestOldFailuresDoNotCountAfterReassignment(t *testing.T) {
	r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
	rc := r.cfg.Resources[0]
	r.failingSince[r.errorKey("c", rc)] = time.Now().Add(-time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.runCluster(ctx, config.ClusterEntry{Name: "c"}, nil, make(chan struct{}))
	if r.failingPersistently("c", rc) {
		t.Fatal("failures from a previous assignment were counted")
	}
}

// A failure that recurs on every attempt is recorded once per errorCooldown.
func TestRecurringErrorIsRecordedOnce(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	f := &fakeCluster{rv: "100", watch: func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }}
	entry := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, entry.RestConfig.Host, "c", time.Minute)
	streamUntil(t, r, entry, func() bool { return f.watches.Load() >= 3 })
	tbl, err := cat.LoadTable(context.Background(), table.Identifier{"k8s", icebergstore.ErrorsTableName})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(tbl.Metadata().Snapshots()); n != 1 {
		t.Fatalf("recorded %d errors, want 1", n)
	}
}

// staleTTL may be shorter than bookmarkFlush and watchTimeout.
func TestIdleWatchRenewsCheckpointBeforeStaleTTL(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.cfg.StaleTTL, r.cfg.BookmarkFlush, r.cfg.WatchTimeout = 3*time.Second, time.Hour, time.Hour
	f := &fakeCluster{rv: "100"}
	entry := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, entry.RestConfig.Host, "c", 0)
	seeded := checkpoint(t, cat, "c").UpdatedAt
	streamUntil(t, r, entry, func() bool { return checkpoint(t, cat, "c").UpdatedAt.After(seeded) })
	if n := f.watches.Load(); n != 1 {
		t.Fatalf("got %d watches, want the first one to still be open", n)
	}
}

// Paging through a large resource can outlast etcd's history every time.
func TestExpiredListIsRetriedWithoutPaging(t *testing.T) {
	for _, mode := range []string{"append", "upsert"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				q := r.URL.Query()
				switch {
				case q.Get("watch") != "":
					w.WriteHeader(http.StatusBadRequest) // no WatchList support
				case q.Get("continue") != "":
					w.WriteHeader(http.StatusGone)
				case q.Get("limit") != "":
					_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"90","continue":"x"},"items":[{"metadata":{"uid":"a","resourceVersion":"5"}}]}`))
				default:
					_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"100"},"items":[{"metadata":{"uid":"a","resourceVersion":"5"}},{"metadata":{"uid":"b","resourceVersion":"6"}}]}`))
				}
			}))
			defer srv.Close()
			cat := newTestCatalog(t)
			store := icebergstore.NewStore(cat)
			r := newTestRunner(t, store, mode)
			enc := ensurePods(t, store, mode == "append")
			rc := r.cfg.Resources[0]
			rc.MaxBatchBytes = 1 // force staging before expiration, then one file per object
			cp, err := r.resyncFullList(context.Background(), r.store, jsonClient(t, srv.URL), enc, podsIdent, "c", rc, nil, r.logger, nil)
			if err != nil {
				t.Fatal(err)
			}
			if rows := tableRows(t, cat); cp.RV != "100" || len(rows) != 2 {
				t.Fatalf("rv=%s rows=%q, want 100 and one row each for a and b", cp.RV, rows)
			}
		})
	}
}

// A single rejected or slow request, e.g. because a token just expired, must not stop a
// stream for as long as a cluster that keeps failing.
func TestOnlyRepeatedRejectionsBackOffLong(t *testing.T) {
	for name, tc := range map[string]struct {
		rejected int32
	}{"once": {1}, "always": {1 << 30}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTestRunner(t, icebergstore.NewStore(newTestCatalog(t)), "append")
			f := &fakeCluster{rv: "100"}
			f.watch = func(w http.ResponseWriter, req *http.Request) {
				if f.watches.Load() <= tc.rejected {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				holdWatch(w, req)
			}
			entry := f.start(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r.runStreamLoop(ctx, entry, r.cfg.Resources[0])
			// The second rejection in a row waits for maxClusterBackoff.
			if n := f.watches.Load(); n != 2 {
				t.Fatalf("%d watches in 5s, want 2", n)
			}
		})
	}
}

// If the clock of the worker is far behind, its rows are always in a closed day.
func TestPersistentlyClosedDayBacksOff(t *testing.T) {
	s := icebergstore.NewStore(newTestCatalog(t))
	r := newTestRunner(t, s, "append")
	ensurePods(t, s, true)
	if err := s.CloseDays(t.Context(), podsIdent, time.Now().Add(time.Hour).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "p", "50", "n")}}
	entry := f.start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	r.runStreamLoop(ctx, entry, r.cfg.Resources[0])
	if n := f.resyncs.Load(); n < 2 || n > 4 {
		t.Fatalf("%d resyncs in 3s", n)
	}
}

// slowClustersTable answers no request for icekube_clusters.
type slowClustersTable struct{ catalog.Catalog }

func (c slowClustersTable) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if ident[len(ident)-1] == icebergstore.ClustersTableName {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.Catalog.LoadTable(ctx, ident)
}

func TestStreamsDoNotWaitForProbeRecord(t *testing.T) {
	r := newTestRunner(t, icebergstore.NewStore(slowClustersTable{newTestCatalog(t)}), "append")
	f := &fakeCluster{rv: "100", watch: holdWatch}
	entry := f.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	probe := &k8s.ClusterProbe{Cluster: entry.Name, Resources: map[schema.GroupVersionResource]k8s.DiscoveredResource{
		r.cfg.Resources[0].GVR(): {Kind: "Pod", Verbs: []string{"list", "watch"}},
	}}
	var wg sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.startSupportedStreams(ctx, entry, probe, true, map[int]streamWorker{}, &wg, slog.Default())
	}()
	for f.watches.Load() == 0 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Error("no watch was opened")
	}
	cancel()
	<-done
	wg.Wait()
}
