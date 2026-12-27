package runner

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/shard"
)

func TestRemovalDuringRebalance(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	a, b := newTestRunner(t, store, "append"), newTestRunner(t, store, "append")
	a.cfg.StaleTTL = 0
	b.cfg.StaleTTL = 0
	b.cfg.Shard.Ordinal = 1
	peers := []string{"0", "1"}
	name := "c"
	for shard.Owner(name, peers) != "1" {
		name += "x"
	}
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	seedCluster(t, store, ensurePods(t, store, true), a, f.start(t).RestConfig.Host, name, time.Minute)
	done := make(chan struct{})
	close(done)
	a.clusters[name] = &activeCluster{cancel: func() {}, done: done}
	for range 2 {
		a.reconcileClusters(t.Context(), nil, peers)
		b.reconcileClusters(t.Context(), nil, peers)
	}
	if !checkpoint(t, cat, name).Retired {
		t.Errorf("removed cluster %s still live, pending %v/%v", name, a.removed, b.removed)
	}
}

func TestInvalidInitialSnapshotIsAtomic(t *testing.T) {
	for name, items := range map[string][]string{
		"missing event type":         {jsonWatchEvent("", "u", "101", "n")},
		"repeated UID across chunks": {jsonWatchEvent("ADDED", "v", "100", "n"), jsonWatchEvent("ADDED", "v", "101", "n")},
	} {
		for _, mode := range []string{"append", "upsert"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				cat := newTestCatalog(t)
				store := icebergstore.NewStore(cat)
				r := newTestRunner(t, store, mode)
				rc := r.cfg.Resources[0]
				rc.MaxBatchBytes = 1
				enc := ensurePods(t, store, !rc.IsUpsert())
				f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
				seedCluster(t, store, enc, r, f.start(t).RestConfig.Host, "c", 0)
				prev := checkpoint(t, cat, "c")
				g := &fakeCluster{rv: "110", initial: items}
				_, err := r.resyncFullList(t.Context(), r.store, jsonClient(t, g.start(t).RestConfig.Host), enc, podsIdent, "c", rc, prev, r.logger, nil)
				if err == nil || *checkpoint(t, cat, "c") != *prev || !slices.Equal(tableRows(t, cat), []string{"u@99 ADDED"}) {
					t.Fatalf("failed to preserve snapshot: error=%v rows=%v", err, tableRows(t, cat))
				}
			})
		}
	}
}

func TestOpenAPIFailurePreservesLiveRows(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	var attempts atomic.Int32
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}, openapi: func() string { attempts.Add(1); return "{}" }}
	e := f.start(t)
	seedCluster(t, store, ensurePods(t, store, true), r, e.RestConfig.Host, "c", 2*time.Hour)
	r.staleGrace = time.Millisecond
	r.cfg.MaxStreamBackoff = 10 * time.Millisecond
	streamUntil(t, r, e, func() bool { return attempts.Load() >= 6 })
	if len(liveUIDs(t, store)) == 0 {
		t.Errorf("reachable API lost all rows due to OpenAPI failure %v", tableRows(t, cat))
	}
}

func TestMissingEventTypeStopsBeforeNextRevision(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "u", "99", "n")}}
	f.watch = func(w http.ResponseWriter, q *http.Request) {
		fmt.Fprint(w, jsonWatchEvent("", "u", "101", "n")+jsonWatchEvent("ADDED", "b", "102", "n"))
	}
	rc := r.cfg.Resources[0]
	rc.MaxBatchBytes = 1
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := r.runStreamOnce(ctx, f.start(t), rc, podsIdent, new(string), r.logger)
	if err == nil || !strings.Contains(err.Error(), "unexpected watch event type") || checkpoint(t, cat, "c").RV != "100" {
		t.Fatalf("err=%v rows=%v", err, tableRows(t, cat))
	}
}

func TestResourceIdentityCheckedBeforeWatch(t *testing.T) {
	cat := newTestCatalog(t)
	store := icebergstore.NewStore(cat)
	r := newTestRunner(t, store, "append")
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "old-pod", "99", "n")}}
	streamUntil(t, r, f.start(t), func() bool { return f.watches.Load() > 0 })
	rc := r.cfg.Resources[0]
	rc.Resource = "services"
	rc.Kind = "Service"
	rc.TableName = "core_pods"
	rc.PreferJSON = true
	var cursor atomic.Value
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch q.URL.Path {
		case "/openapi/v3":
			fmt.Fprint(w, testOpenAPIV3Index)
		case "/openapi/v3/api/v1":
			fmt.Fprint(w, strings.ReplaceAll(testOpenAPIV3CoreV1, "Pod", "Service"))
		case "/api/v1/services":
			if q.URL.Query().Get("watch") == "true" {
				cursor.Store(q.URL.Query().Get("resourceVersion"))
				http.Error(w, "stop", 403)
				return
			}
			fmt.Fprint(w, `{"metadata":{"resourceVersion":"200"},"items":[{"metadata":{"uid":"new-service","resourceVersion":"85"}}]}`)
		default:
			http.NotFound(w, q)
		}
	}))
	defer s.Close()
	e := f.start(t)
	e.RestConfig.Host = s.URL
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := r.runStreamOnce(ctx, e, rc, rc.EffectiveTableIdent("k8s"), new(string), r.logger)
	if err == nil || !strings.Contains(err.Error(), "icekube.gvr") || cursor.Load() != nil {
		t.Errorf("services watch resumed from pods cursor %v, rows %v, err %v", cursor.Load(), tableRows(t, cat), err)
	}
}
