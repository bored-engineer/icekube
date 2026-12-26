package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
)

// commitCatalog calls before ahead of every commit, which fails if that does.
type commitCatalog struct {
	catalog.Catalog
	before func(ctx context.Context, n int32) error
	n      atomic.Int32
}

func (c *commitCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	if err := c.before(ctx, c.n.Add(1)); err != nil {
		return nil, "", err
	}
	return c.Catalog.CommitTable(ctx, ident, reqs, updates)
}

func dataFiles(t *testing.T, tbl *table.Table) (n int) {
	t.Helper()
	err := filepath.WalkDir(strings.TrimPrefix(tbl.Location(), "file://"), func(path string, _ fs.DirEntry, err error) error {
		if strings.HasSuffix(path, ".parquet") {
			n++
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestClustersTakeTurnsToCommit(t *testing.T) {
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	tbl, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), true)
	if err != nil {
		t.Fatal(err)
	}
	cat := &commitCatalog{Catalog: s.cat, before: func(context.Context, int32) error {
		time.Sleep(5 * time.Millisecond)
		return nil
	}}
	s = NewStore(cat)
	const clusters = 20
	var wg sync.WaitGroup
	for i := range clusters {
		recs := []arrow.RecordBatch{envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())}
		wg.Go(func() {
			if _, err := s.AppendWithCheckpoint(t.Context(), ident, fmt.Sprint(i), recs, nil, Checkpoint{RV: "1", Owner: "o"}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if commits, files := cat.n.Load(), dataFiles(t, tbl); commits != clusters || files != clusters {
		t.Fatalf("%d commits and %d files for %d clusters", commits, files, clusters)
	}
}

func TestConflictsDoNotRepeatUploads(t *testing.T) {
	for name, deletes := range map[string][]string{"append": nil, "upsert": {"u"}} {
		t.Run(name, func(t *testing.T) {
			s := newTestSQLiteStore(t)
			ident := table.Identifier{"k8s", "p"}
			tbl, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), false)
			if err != nil {
				t.Fatal(err)
			}
			cat := &commitCatalog{Catalog: s.cat, before: func(_ context.Context, n int32) error {
				if n <= 2 {
					return errors.New("unavailable")
				}
				return nil
			}}
			s = NewStore(cat)
			recs := []arrow.RecordBatch{envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())}
			cp := Checkpoint{RV: "1", Owner: "o"}
			if deletes == nil {
				_, err = s.AppendWithCheckpoint(t.Context(), ident, "a", recs, nil, cp)
			} else {
				_, err = s.UpsertWithCheckpoint(t.Context(), ident, "a", recs, deletes, nil, cp)
			}
			if err != nil {
				t.Fatal(err)
			}
			if files := dataFiles(t, tbl); files != 1+len(deletes) || cat.n.Load() != 3 {
				t.Fatalf("%d files after %d commits", files, cat.n.Load())
			}
			if live, err := s.ScanLiveUIDs(t.Context(), ident, "a"); err != nil || len(live) != 1 {
				t.Fatalf("live=%v err=%v", live, err)
			}

			// Files of a commit that is not even tried are removed.
			if _, err = s.AppendWithCheckpoint(t.Context(), ident, "a", recs, nil, cp); !errors.Is(err, ErrFenced) {
				t.Fatalf("err=%v, want ErrFenced", err)
			}
			if files := dataFiles(t, tbl); files != 1+len(deletes) {
				t.Fatalf("%d files after a fenced commit", files)
			}
		})
	}
}

func TestHungCommitTimesOut(t *testing.T) {
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	if _, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), true); err != nil {
		t.Fatal(err)
	}
	s = NewStore(&commitCatalog{Catalog: s.cat, before: func(ctx context.Context, n int32) error {
		if n == 1 {
			<-ctx.Done()
		}
		return ctx.Err()
	}})
	s.Configure(Options{CommitTimeout: 500 * time.Millisecond})
	commit := func(cluster string) error {
		_, err := s.AppendWithCheckpoint(t.Context(), ident, cluster, nil, nil, Checkpoint{RV: "1", Owner: "o"})
		return err
	}
	err := commit("a")
	if err == nil || !strings.Contains(err.Error(), "longer than") || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
	if err := commit("b"); err != nil {
		t.Fatalf("next commit: %v", err)
	}
}

// blockingLoads answers no LoadTable once it is on.
type blockingLoads struct {
	catalog.Catalog
	on atomic.Bool
}

func (c *blockingLoads) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if c.on.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.Catalog.LoadTable(ctx, ident)
}

// blockingStorage loads tables whose files cannot be read.
type blockingStorage struct{ catalog.Catalog }

func (c blockingStorage) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	return table.New(ident, tbl.Metadata(), tbl.MetadataLocation(), func(ctx context.Context) (iceio.IO, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, c), nil
}

func TestHungReadsTimeOut(t *testing.T) {
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	tbl, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), true)
	if err != nil {
		t.Fatal(err)
	}
	recs := []arrow.RecordBatch{envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())}
	cp := Checkpoint{RV: "1", Owner: "o"}
	if _, err := s.AppendWithCheckpoint(t.Context(), ident, "a", recs, nil, cp); err != nil {
		t.Fatal(err)
	}
	loads := &blockingLoads{Catalog: s.cat}
	loads.on.Store(true)
	for name, cat := range map[string]catalog.Catalog{"catalog": loads, "storage": blockingStorage{s.cat}} {
		s := NewStore(cat)
		s.Configure(Options{CommitTimeout: 100 * time.Millisecond})
		for call, f := range map[string]func(context.Context) error{
			"scan": func(ctx context.Context) error { _, err := s.ScanClusterState(ctx, ident, "a"); return err },
			"append": func(ctx context.Context) error {
				_, err := s.AppendWithCheckpoint(ctx, ident, "b", recs, nil, cp)
				return err
			},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			err := f(ctx)
			if err == nil || ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				t.Errorf("hung %s, %s: %v", name, call, err)
			}
			cancel()
		}
	}
}

func TestUnchangedTablesNeedNoTurn(t *testing.T) {
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	if _, err := s.EnsureTable(t.Context(), ident, envelopeSchema(), true); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := s.commitTurn(ctx, ident, func(ctx context.Context) error {
		_, err := s.EnsureTable(ctx, ident, envelopeSchema(), true)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Doubling the waits without a limit would use up the commit timeout after 12 attempts,
// no matter how many are configured.
func TestManyCommitAttemptsFitIntoTimeout(t *testing.T) {
	s := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	const attempts = 40
	synctest.Test(t, func(t *testing.T) {
		tbl, err := s.EnsureTable(context.Background(), ident, envelopeSchema(), true)
		if err != nil {
			t.Fatal(err)
		}
		recs := []arrow.RecordBatch{envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())}
		cat := &commitCatalog{Catalog: s.cat, before: func(_ context.Context, n int32) error {
			if n < attempts {
				return errors.New("busy")
			}
			return nil
		}}
		s := NewStore(cat)
		s.Configure(Options{MaxCommitAttempts: attempts})
		if _, err := s.AppendWithCheckpoint(context.Background(), ident, "c", recs, nil, Checkpoint{RV: "1", Owner: "o"}); err != nil {
			t.Error(err)
		}
		if n := cat.n.Load(); n != attempts {
			t.Errorf("%d attempts instead of %d", n, attempts)
		}
	})
}
