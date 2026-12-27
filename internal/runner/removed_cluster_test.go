package runner

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

type flakyCatalog struct {
	catalog.Catalog
	down atomic.Bool
}

func (c *flakyCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if c.down.Load() {
		return nil, errors.New("catalog unavailable")
	}
	return c.Catalog.LoadTable(ctx, ident)
}

// Without staleTTL there is no sweep, so a removal that coincides with a catalog
// outage must be retried or the cluster's objects stay live forever.
func TestRemovedClusterCleanupIsRetried(t *testing.T) {
	for _, returns := range []bool{false, true} {
		cat := &flakyCatalog{Catalog: newTestCatalog(t)}
		store := icebergstore.NewStore(cat)
		r := newTestRunner(t, store, "append")
		r.cfg.StaleTTL = 0
		r.removedRetry = 10 * time.Millisecond
		enc := ensurePods(t, store, true)
		srv := newJSONAPIServer(t, podsAvailable, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "uid-1", "50", "n") + initialEventsEnd))
		})
		seedCluster(t, store, enc, r, srv.URL, "c", 0)

		done := make(chan struct{})
		close(done)
		r.clusters["c"] = &activeCluster{cancel: func() {}, done: done}
		cat.down.Store(true)
		none := map[string]config.ClusterEntry{}
		r.reconcileClusters(t.Context(), none, r.activePeers)
		select {
		case <-r.reconcileCh:
		case <-time.After(5 * time.Second):
			t.Fatal("no retry scheduled")
		}

		cat.down.Store(false)
		want := 0
		if returns {
			// Configured again in the meantime: its objects must survive.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			r.reconcileClusters(ctx, map[string]config.ClusterEntry{"c": {Name: "c"}}, r.activePeers)
			r.stopAll()
			want = 1
		} else {
			r.reconcileClusters(t.Context(), none, r.activePeers)
		}
		if live, err := store.ScanLiveUIDs(t.Context(), podsIdent, "c"); err != nil || len(live) != want {
			t.Errorf("returns=%v: live=%v err=%v, want %d", returns, live, err, want)
		}
		if len(r.removed) != 0 {
			t.Errorf("returns=%v: still pending: %v", returns, r.removed)
		}
	}
}

func (r *Runner) reconcileClusters(ctx context.Context, all map[string]config.ClusterEntry, peers []string) {
	names := make(map[string]bool, len(all))
	for name := range all {
		names[name] = true
	}
	r.reconcileSnapshot(ctx, all, names, peers)
}
