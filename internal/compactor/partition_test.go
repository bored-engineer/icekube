package compactor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestCompactOnlyRewritesPartitionsThatNeedIt(t *testing.T) {
	for name, retention := range map[string]time.Duration{"bin-pack": 0, "retention": 100 * 24 * time.Hour} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, true)
			f.append(dec(1, 1), "a", "1", batch.OpAdded)
			f.append(dec(2, 1), "b", "2", batch.OpAdded)
			f.append(dec(2, 2), "c", "3", batch.OpAdded)
			f.append(dec(3, 0), "d", "4", batch.OpAdded)
			opts := Options{Retention: retention, Now: func() time.Time { return dec(20, 0) }}
			want := f.rows(f.ident)
			for run, wantReplaced := range []int{2, 0, 0} {
				stats, err := CompactTable(context.Background(), f.cat, f.ident, opts)
				if err != nil {
					t.Fatal(err)
				}
				if stats.FilesReplaced != wantReplaced {
					t.Fatalf("run %d replaced %d files, want %d", run, stats.FilesReplaced, wantReplaced)
				}
				assertRows(t, f.rows(f.ident), want)
			}
		})
	}
}

func TestPruneRewritesOnlyAffectedDays(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(1, 1), "a", "1", batch.OpAdded)
	f.append(dec(1, 2), "b", "2", batch.OpAdded)
	f.append(dec(2, 1), "a", "3", batch.OpDeleted)
	f.append(dec(19, 1), "c", "4", batch.OpAdded)
	stats, err := CompactTable(context.Background(), f.cat, f.ident, Options{
		MinFilesToCompact: 99, Retention: 7 * 24 * time.Hour, Now: func() time.Time { return dec(20, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.FilesReplaced != 3 || stats.RowsPruned != 2 {
		t.Fatalf("stats=%+v, want 3 files replaced and 2 rows pruned", stats)
	}
	assertRows(t, f.rows(f.ident), []string{"01T02 b@2 ADDED", "19T01 c@4 ADDED"})
}

func TestExpireWithoutCompaction(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(1, 1), "a", "1", batch.OpAdded)
	f.append(dec(1, 2), "b", "2", batch.OpAdded)
	time.Sleep(5 * time.Millisecond)
	stats, err := CompactTable(context.Background(), f.cat, f.ident, Options{MinFilesToCompact: 99, ExpireSnapshotsOlderThan: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := f.cat.LoadTable(context.Background(), f.ident)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(tbl.Metadata().Snapshots()); n != 1 || stats.FilesReplaced != 0 {
		t.Fatalf("snapshots=%d replaced=%d, want 1 and 0", n, stats.FilesReplaced)
	}
	assertRows(t, f.rows(f.ident), []string{"01T01 a@1 ADDED", "01T02 b@2 ADDED"})
}

func TestDeleteClusterConflicts(t *testing.T) {
	for writer, want := range map[string][]string{
		"b": {"10T00 y@5 ADDED"},                    // unrelated commit: retried
		"a": {"10T00 x@1 ADDED", "10T00 y@5 ADDED"}, // cluster synced again: kept
	} {
		t.Run("cluster "+writer+" commits", func(t *testing.T) {
			f := newFixture(t, false)
			f.upsert("a", "x", "1")
			hook := &afterLoad{conflictCatalog: &conflictCatalog{Catalog: f.cat}, fn: func() { f.upsert(writer, "y", "5") }}
			err := icebergstore.NewStore(hook).DeleteCluster(context.Background(), f.ident, "a")
			if fenced := errors.Is(err, icebergstore.ErrFenced); fenced != (writer == "a") || (!fenced && err != nil) {
				t.Fatalf("DeleteCluster: %v", err)
			}
			assertRows(t, f.rows(f.ident), want)
		})
	}
}

// afterLoad runs fn once after the first LoadTable.
type afterLoad struct {
	*conflictCatalog
	fn func()
}

func (c *afterLoad) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	if fn := c.fn; fn != nil {
		c.fn = nil
		fn()
	}
	return tbl, err
}

func TestCompactRemovesFullyDeletedFiles(t *testing.T) {
	f := newFixture(t, false)
	f.upsert("a", "x", "1")
	if _, err := f.store.UpsertWithCheckpoint(context.Background(), f.ident, "a", nil, []string{"x"}, f.checkpoint("a"), icebergstore.Checkpoint{RV: "2", Owner: "o"}); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactTable(context.Background(), f.cat, f.ident, Options{}); err != nil {
		t.Fatal(err)
	}
	tbl, err := f.cat.LoadTable(context.Background(), f.ident)
	if err != nil {
		t.Fatal(err)
	}
	if tasks, err := tbl.Scan().PlanFiles(context.Background()); err != nil || len(tasks) != 0 {
		t.Fatalf("%d data files left (err=%v), want none", len(tasks), err)
	}
	f.upsert("a", "y", "3")
	assertRows(t, f.rows(f.ident), []string{"10T00 y@3 ADDED"})
}
