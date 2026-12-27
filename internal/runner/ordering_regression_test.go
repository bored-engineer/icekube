package runner

import (
	"net/http"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/compactor"
	ice "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestInterruptedOverwrite(t *testing.T) {
	c := t.Context()
	s := ice.NewStore(newTestCatalog(t))
	r := newTestRunner(t, s, "upsert")
	enc := ensurePods(t, s, false)
	rec, err := enc.Encode("c", time.Now(), []batch.Event{{UID: "p", ResourceVersion: "1", Op: "ADDED"}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	stage, err := s.NewStage(c, podsIdent)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Abort()
	if err = stage.Write(c, rec); err != nil {
		t.Fatal(err)
	}
	_, err = stage.Commit(c, "c", nil, ice.Checkpoint{RV: "", UpdatedAt: time.Now().Add(-24 * time.Hour)}, true)
	if err != nil {
		t.Fatal(err)
	}
	r.sweepOrphanedClusters(c, map[string]bool{}, r.activePeers)
	if got := liveUIDs(t, s); len(got) > 0 {
		t.Fatalf("orphan remains: %v", got)
	}
}

func TestRestoreAfterPrune(t *testing.T) {
	c := t.Context()
	cat := newTestCatalog(t)
	s := ice.NewStore(cat)
	r := newTestRunner(t, s, "append")
	enc := ensurePods(t, s, true)
	now := time.Now().UTC()
	rec, err := enc.Encode("c", now.Add(-10*24*time.Hour), []batch.Event{{UID: "p", ResourceVersion: "800", Op: "DELETED"}})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	cp := ice.Checkpoint{RV: "900", Owner: "o"}
	if _, err = s.AppendWithCheckpoint(c, podsIdent, "c", []arrow.RecordBatch{rec}, nil, cp); err != nil {
		t.Fatal(err)
	}
	compact := func(at time.Time) {
		_, err := compactor.CompactTable(c, cat, podsIdent, compactor.Options{DailySnapshots: true, CloseGrace: compactor.DefaultCloseGrace, Retention: 24 * time.Hour, Now: func() time.Time { return at }})
		if err != nil {
			t.Fatal(err)
		}
	}
	compact(now)
	f := fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "p", "50", "n")}}
	streamUntil(t, r, f.start(t), func() bool { return f.watches.Load() > 0 })
	if got := checkpoint(t, cat, "c"); got.RVOffset != 900 || got.RV != "100" {
		t.Fatalf("restored checkpoint = %+v", got)
	}
	compact(now.Add(3 * 24 * time.Hour))
	if len(liveUIDs(t, s)) != 1 {
		t.Fatal("restored object lost after cutoff")
	}
}

func TestHTTP200Error(t *testing.T) {
	s := ice.NewStore(newTestCatalog(t))
	r := newTestRunner(t, s, "append")
	f := fakeCluster{rv: "100", watch: func(w http.ResponseWriter, req *http.Request) {
		w.Write([]byte(`{"type":"ERROR","object":{"kind":"Status","code":500,"message":"unavailable"}}`))
	}}
	entry := f.start(t)
	rc := r.cfg.Resources[0]
	r.staleGrace = time.Millisecond
	r.cfg.StaleTTL = time.Hour
	for range 3 {
		err := r.runStreamOnce(t.Context(), entry, rc, podsIdent, new(string), r.logger)
		if err == nil || f.watches.Load() == 0 {
			t.Fatalf("expected watch failure, got %v", err)
		}
		if r.failingPersistently("c", rc) {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("consecutive watch failures never persistent")
}

func TestRowTimeFollowsPreviousOwner(t *testing.T) {
	now := time.Now()
	for lead, follow := range map[time.Duration]bool{-time.Minute: false, 30 * time.Minute: true, 48 * time.Hour: false} {
		prev := now.Add(lead)
		got := rowTime(&ice.Checkpoint{UpdatedAt: prev})
		if follow != (got.After(prev) && got.Sub(prev) <= time.Microsecond) || !follow && time.Since(got) > time.Minute {
			t.Errorf("lead %v: got %v after %v", lead, got, prev)
		}
	}
}

// A stream whose rows were rejected because their day was closed must write them
// again with a current time instead of losing them.
func TestStreamRecoversFromClosedDay(t *testing.T) {
	cat := newTestCatalog(t)
	s := ice.NewStore(cat)
	r := newTestRunner(t, s, "append")
	ensurePods(t, s, true)
	closed := time.Now().Add(1500 * time.Millisecond)
	if err := s.CloseDays(t.Context(), podsIdent, closed.UnixMicro()); err != nil {
		t.Fatal(err)
	}
	f := fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "p", "50", "n")}}
	streamUntil(t, r, f.start(t), func() bool { return checkpoint(t, cat, "c") != nil })
	if time.Now().Before(closed) {
		t.Fatal("committed rows of a closed day")
	}
	if live := liveUIDs(t, s); len(live) != 1 {
		t.Fatalf("live=%v", live)
	}
}
