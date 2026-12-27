package runner

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/bored-engineer/icekube/internal/config"
	ice "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
)

func TestConfirmedRemovalStopsExistingStream(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.reprobeInterval = 30 * time.Millisecond
	r.staleGrace = 5 * time.Millisecond
	r.cfg.MaxStreamBackoff = 10 * time.Millisecond
	var absent, attempts atomic.Int32
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	f.coreAPI = func() string {
		if f.watches.Load() > 0 {
			absent.Add(1)
			return testAggregatedAPIs
		}
		return testAggregatedCoreAPI
	}
	f.openapi = func() string {
		if f.watches.Load() > 0 {
			attempts.Add(1)
			return "{}"
		}
		return testOpenAPIV3Index
	}
	f.watch = func(w http.ResponseWriter, q *http.Request) { http.Error(w, "rate limited", 429) }
	e := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, e.RestConfig.Host, "c", 2*time.Hour)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	done := make(chan struct{})
	go r.runCluster(ctx, e, nil, done)
	for absent.Load() < 6 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if absent.Load() < 5 {
		t.Fatal("fixture did not reprobe")
	}
	if !checkpoint(t, cat, "c").Retired {
		t.Errorf("after %d confirmed absences and %d OpenAPI requests, live=%v", absent.Load(), attempts.Load(), liveUIDs(t, store))
	}
}

func TestReplacementFencesColdStart(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	r := newTestRunner(t, store, "append")
	rc := r.cfg.Resources[0]
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "pod", "99", "n")}, watch: func(w http.ResponseWriter, q *http.Request) { http.Error(w, "stop", 403) }}
	e := f.start(t)
	old := e.RestConfig.Host
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path == "/api/v1/namespaces/kube-system" {
			tbl, err := cat.LoadTable(ctx, podsIdent)
			if err != nil {
				t.Error(err)
				return
			}
			if err := cat.DropTable(ctx, podsIdent); err != nil {
				t.Error(err)
				return
			}
			if _, err := store.EnsureResourceTable(ctx, podsIdent, tbl.Schema(), true, "append", "v1/services"); err != nil {
				t.Error(err)
				return
			}
			fmt.Fprint(w, `{"metadata":{"uid":"system"}}`)
			return
		}
		http.Redirect(w, q, old+q.URL.RequestURI(), 307)
	}))
	defer srv.Close()
	e.RestConfig.Host = srv.URL
	err := r.runStreamOnce(ctx, e, rc, podsIdent, new(string), r.logger)
	tbl, loadErr := cat.LoadTable(ctx, podsIdent)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if !errors.Is(err, ice.ErrFenced) || tbl.Properties()["icekube.gvr"] != "v1/services" {
		t.Fatalf("expected replacement to fence stream, got %v", err)
	}
	if cp := checkpoint(t, cat, "c"); cp != nil {
		t.Errorf("replacement %s accepted pod cursor %s, rows=%v (run=%v)", tbl.Properties()["icekube.gvr"], cp.RV, tableRows(t, cat), err)
	}
}

func TestRemovalBetweenAssignments(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	a, b := newTestRunner(t, store, "append"), newTestRunner(t, store, "append")
	a.cfg.StaleTTL = 0
	b.cfg.StaleTTL = 0
	b.cfg.Shard.Ordinal = 1
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	e := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), a, e.RestConfig.Host, "c", time.Minute)
	done := make(chan struct{})
	close(done)
	a.clusters["c"] = &activeCluster{cancel: func() {}, done: done}
	peers := []string{"0", "1"}
	a.reconcileClusters(t.Context(), map[string]config.ClusterEntry{"c": e}, peers)
	a.reconcileClusters(t.Context(), nil, peers)
	b.reconcileClusters(t.Context(), nil, peers)
	if !checkpoint(t, cat, "c").Retired {
		t.Errorf("still live after handoff gap: rows=%v pending=%v/%v", tableRows(t, cat), a.removed, b.removed)
	}
}

func TestInvalidStatusCannotRetireCluster(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.staleGrace = 5 * time.Millisecond
	r.cfg.MaxStreamBackoff = 10 * time.Millisecond
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	f.watch = func(w http.ResponseWriter, q *http.Request) {
		if f.watches.Load() <= 3 {
			fmt.Fprint(w, `{"type":"ERROR","object":{"code":500,"reason":[]}}`)
			return
		}
		holdWatch(w, q)
	}
	e := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, e.RestConfig.Host, "c", 2*time.Hour)
	streamUntil(t, r, e, func() bool { return f.watches.Load() > 3 })
	if len(tableRows(t, cat)) > 1 {
		t.Errorf("malformed status caused synthetic changes: %v", tableRows(t, cat))
	}
}

type outageTransport struct {
	watches, probes, indexes atomic.Int32
}

func (o *outageTransport) roundTrip(base http.RoundTripper, q *http.Request) (*http.Response, error) {
	if q.URL.Query().Get("watch") == "true" && q.URL.Query().Get("sendInitialEvents") == "" {
		o.watches.Add(1)
	}
	if o.watches.Load() > 0 {
		switch q.URL.Path {
		case "/version":
			o.probes.Add(1)
		case "/openapi/v3":
			o.indexes.Add(1)
		}
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
	return base.RoundTrip(q)
}

func TestClusterOutageAfterStartup(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.reprobeInterval = 30 * time.Millisecond
	r.staleGrace = 40 * time.Millisecond
	r.cfg.MaxStreamBackoff = 10 * time.Millisecond
	r.cfg.MaxClusterBackoff = 10 * time.Millisecond
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	e := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, e.RestConfig.Host, "c", 2*time.Hour)
	tr := &outageTransport{}
	e.RestConfig.WrapTransport = func(base http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return tr.roundTrip(base, req)
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	done := make(chan struct{})
	go r.runCluster(ctx, e, nil, done)
	for tr.probes.Load() < 7 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if tr.probes.Load() < 6 {
		t.Fatal("fixture never reached outage")
	}
	if !checkpoint(t, cat, "c").Retired {
		t.Errorf("after %d refused version checks and %d failed index requests live=%v", tr.probes.Load(), tr.indexes.Load(), liveUIDs(t, store))
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(q *http.Request) (*http.Response, error) { return fn(q) }

func TestInconclusiveDiscoveryPreservesWorker(t *testing.T) {
	r := newTestRunner(t, ice.NewStore(newTestCatalog(t)), "append")
	r.staleGrace = 0
	rc := r.cfg.Resources[0]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	close(done)
	started := map[int]streamWorker{0: {kind: rc.Kind, cancel: cancel, done: done}}
	probe := &k8s.ClusterProbe{FailedGroupVersions: map[schema.GroupVersion]error{
		rc.GVR().GroupVersion(): errors.New("discovery failed"),
	}}
	var wg sync.WaitGroup
	r.startSupportedStreams(t.Context(), config.ClusterEntry{Name: "c"}, probe, false, started, &wg, r.logger)
	if ctx.Err() != nil || len(started) != 1 {
		t.Fatal("incomplete discovery stopped the watch")
	}
	if len(r.failingSince) != 0 {
		t.Fatal("incomplete discovery counted as absence")
	}
}

func TestUnresolvedContextRemainsConfigured(t *testing.T) {
	cat := newTestCatalog(t)
	store := ice.NewStore(cat)
	r := newTestRunner(t, store, "append")
	r.cfg.StaleTTL = 0
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	seedCluster(t, store, ensurePods(t, store, true), r, f.start(t).RestConfig.Host, "c", time.Minute)
	done := make(chan struct{})
	close(done)
	r.clusters["c"] = &activeCluster{cancel: func() {}, done: done}
	for range 2 {
		r.reconcileSnapshot(t.Context(), nil, map[string]bool{"c": true}, r.activePeers)
		if checkpoint(t, cat, "c").Retired || len(r.removed) != 0 {
			t.Fatal("unresolved context treated as removed")
		}
	}
	r.reconcileSnapshot(t.Context(), nil, nil, r.activePeers)
	if !checkpoint(t, cat, "c").Retired {
		t.Fatal("confirmed removal left live objects")
	}
}
