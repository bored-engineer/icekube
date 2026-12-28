package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
)

// groupTest commits for several clusters at the same time. The commit of cluster 0 gets the
// first turn and does not end before all others wait for theirs.
type groupTest struct {
	store *Store
	cat   *commitCatalog
	ident table.Identifier
	tbl   *table.Table
	errs  []error
}

// newGroupTest calls before for the second and all later calls of CommitTable.
func newGroupTest(t *testing.T, clusters int, before func(ctx context.Context, n int32) error) *groupTest {
	t.Helper()
	g := &groupTest{ident: table.Identifier{"k8s", "p"}, errs: make([]error, clusters)}
	base := newTestSQLiteStore(t)
	var err error
	if g.tbl, err = base.EnsureTable(t.Context(), g.ident, envelopeSchema(), false); err != nil {
		t.Fatal(err)
	}
	g.cat = &commitCatalog{Catalog: base.cat, before: func(ctx context.Context, n int32) error {
		if n > 1 {
			if before != nil {
				return before(ctx, n)
			}
			return nil
		}
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			turn := g.store.turnOf(g.ident)
			turn.mu.Lock()
			waiting := len(turn.waiting)
			turn.mu.Unlock()
			if waiting == clusters-1 {
				return nil
			}
		}
		return errors.New("the other commits do not wait")
	}}
	g.store = NewStore(g.cat)
	return g
}

func (g *groupTest) run(t *testing.T, commit func(i int, cluster string, recs []arrow.RecordBatch) error) {
	t.Helper()
	var wg sync.WaitGroup
	for i := range g.errs {
		cluster := fmt.Sprint(i)
		recs := []arrow.RecordBatch{clusterRow(t, g.tbl, cluster, "u"+cluster, 1, batch.OpAdded, time.Now())}
		wg.Go(func() { g.errs[i] = commit(i, cluster, recs) })
		if i == 0 {
			for len(g.store.turnOf(g.ident).taken) == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}
	wg.Wait()
}

// wantRows checks that each cluster has its row exactly once, along with its checkpoint.
func (g *groupTest) wantRows(t *testing.T, want func(i int) bool) {
	t.Helper()
	tbl, err := g.store.LoadTable(t.Context(), g.ident)
	if err != nil {
		t.Fatal(err)
	}
	for i := range g.errs {
		cluster, rows := fmt.Sprint(i), int64(0)
		if want(i) {
			rows = 1
		}
		found, err := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("_icekube_cluster"), cluster))).ToArrowTable(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if found.NumRows() != rows {
			t.Errorf("cluster %s has %d rows instead of %d", cluster, found.NumRows(), rows)
		}
		found.Release()
		if cp, err := ReadCheckpoint(tbl, cluster); err != nil || (cp != nil && cp.RV == "1") != want(i) {
			t.Errorf("cluster %s has checkpoint %+v, err=%v", cluster, cp, err)
		}
	}
}

var firstCheckpoint = Checkpoint{RV: "1", Owner: "o"}

func TestWaitingCommitsAreCombined(t *testing.T) {
	for name, deletes := range map[string]bool{"append": false, "upsert": true} {
		t.Run(name, func(t *testing.T) {
			const clusters = 20
			g := newGroupTest(t, clusters, nil)
			g.run(t, func(i int, cluster string, recs []arrow.RecordBatch) error {
				if i == clusters-1 {
					recs = nil // only a heartbeat
				}
				var uids []string
				if deletes && recs != nil {
					uids = []string{"u" + cluster}
				}
				// As in the runner, where every stream has its own binding.
				_, err := g.store.Bind(g.tbl).stageAndCommit(t.Context(), g.ident, cluster, recs, uids, nil, firstCheckpoint)
				return err
			})
			if err := errors.Join(g.errs...); err != nil {
				t.Fatal(err)
			}
			if n := g.cat.n.Load(); n != 2 {
				t.Errorf("%d commits instead of 2", n)
			}
			g.errs = g.errs[:clusters-1]
			g.wantRows(t, func(int) bool { return true })
		})
	}
}

func TestFencedClusterDoesNotFailOthers(t *testing.T) {
	var g *groupTest
	other := Checkpoint{RV: "9", Owner: "other"}
	g = newGroupTest(t, 6, func(ctx context.Context, n int32) error {
		if n != 2 {
			return nil
		}
		// Another pod takes over cluster 3 right before the group commits.
		_, err := NewStore(g.cat.Catalog).AppendWithCheckpoint(ctx, g.ident, "3", nil, nil, other)
		return err
	})
	g.run(t, func(i int, cluster string, recs []arrow.RecordBatch) error {
		var prev *Checkpoint
		if i == 2 {
			prev = &other // out of date from the start
		}
		_, err := g.store.AppendWithCheckpoint(t.Context(), g.ident, cluster, recs, prev, firstCheckpoint)
		return err
	})
	fenced := func(i int) bool { return i == 2 || i == 3 }
	for i, err := range g.errs {
		if errors.Is(err, ErrFenced) != fenced(i) || (err != nil) != fenced(i) {
			t.Errorf("cluster %d: %v", i, err)
		}
	}
	g.wantRows(t, func(i int) bool { return !fenced(i) })
}

func TestCombinedCommitWithLostResponseIsNotDuplicated(t *testing.T) {
	g := newGroupTest(t, 5, nil)
	lost := &lostResponseCatalog{Catalog: g.cat, skip: 1}
	g.store = NewStore(lost)
	g.run(t, func(_ int, cluster string, recs []arrow.RecordBatch) error {
		_, err := g.store.AppendWithCheckpoint(t.Context(), g.ident, cluster, recs, nil, firstCheckpoint)
		return err
	})
	if err := errors.Join(g.errs...); err != nil {
		t.Fatal(err)
	}
	if !lost.lost || g.cat.n.Load() != 2 {
		t.Fatalf("lost=%v after %d commits", lost.lost, g.cat.n.Load())
	}
	g.wantRows(t, func(int) bool { return true })
}

func TestStoppedClusterDoesNotFailOthers(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	g := newGroupTest(t, 4, func(ctx context.Context, n int32) error {
		if n == 2 {
			stop()
			time.Sleep(20 * time.Millisecond)
		}
		return ctx.Err()
	})
	g.run(t, func(i int, cluster string, recs []arrow.RecordBatch) error {
		// Including the one that commits for the others.
		member := t.Context()
		if i == 1 || i == 2 {
			member = ctx
		}
		_, err := g.store.AppendWithCheckpoint(member, g.ident, cluster, recs, nil, firstCheckpoint)
		return err
	})
	if err := errors.Join(g.errs...); err != nil {
		t.Fatal(err) // The commit was under way already.
	}
	g.wantRows(t, func(int) bool { return true })
}

func TestStoppedClusterDoesNotWaitForItsTurn(t *testing.T) {
	g := newGroupTest(t, 1, nil)
	turn := g.store.turnOf(g.ident)
	turn.taken <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := g.store.AppendWithCheckpoint(ctx, g.ident, "0", nil, nil, firstCheckpoint); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
	if len(turn.waiting) != 0 {
		t.Fatal("still waiting")
	}
}

func TestCommitEndsOnceAllClustersStopped(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	g := newGroupTest(t, 3, func(ctx context.Context, _ int32) error {
		stop()
		<-ctx.Done()
		return ctx.Err()
	})
	start := time.Now()
	g.run(t, func(i int, cluster string, recs []arrow.RecordBatch) error {
		_, err := g.store.AppendWithCheckpoint(ctx, g.ident, cluster, recs, nil, firstCheckpoint)
		return err
	})
	if g.errs[0] != nil || g.errs[1] == nil || g.errs[2] == nil || time.Since(start) > 30*time.Second {
		t.Fatalf("after %v: %v", time.Since(start), g.errs)
	}
	g.wantRows(t, func(i int) bool { return i == 0 })
}

func TestFilesOfOneClusterDoNotFailOthers(t *testing.T) {
	g := newGroupTest(t, 4, nil)
	g.run(t, func(i int, cluster string, recs []arrow.RecordBatch) error {
		stage, err := g.store.NewStage(t.Context(), g.ident)
		if err != nil {
			return err
		}
		if err := stage.Write(t.Context(), recs[0]); err != nil {
			return err
		}
		if i == 2 {
			stage.files = append(stage.files, stage.files[0]) // rejected as a duplicate
		}
		_, err = stage.Commit(t.Context(), cluster, nil, firstCheckpoint, false)
		return err
	})
	for i, err := range g.errs {
		if (err != nil) != (i == 2) {
			t.Errorf("cluster %d: %v", i, err)
		}
	}
	g.wantRows(t, func(i int) bool { return i != 2 })
}
