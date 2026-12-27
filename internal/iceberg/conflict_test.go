package icebergstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/schema"
)

func envelopeSchema(extra ...iceberg.NestedField) *iceberg.Schema {
	return iceberg.NewSchema(0, append([]iceberg.NestedField{
		{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	}, extra...)...)
}

func envelopeRow(t *testing.T, tbl *table.Table, uid string, rv int64, op string, ts time.Time) arrow.RecordBatch {
	t.Helper()
	return clusterRow(t, tbl, "a", uid, rv, op, ts)
}

func clusterRow(t *testing.T, tbl *table.Table, cluster, uid string, rv int64, op string, ts time.Time) arrow.RecordBatch {
	t.Helper()
	as, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		t.Fatalf("SchemaToArrowSchema: %v", err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	b.Field(0).(*array.StringBuilder).Append(cluster)
	b.Field(1).(*array.StringBuilder).Append(uid)
	b.Field(2).(*array.Int64Builder).Append(rv)
	b.Field(3).(*array.StringBuilder).Append(op)
	b.Field(4).(*array.BooleanBuilder).Append(false)
	b.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(ts.UnixMicro()))
	return b.NewRecordBatch()
}

// hookCatalog runs hook once, right after a LoadTable (the first, unless some are skipped),
// i.e. between a writer's checkpoint check and its commit.
type hookCatalog struct {
	catalog.Catalog
	hook func()
	skip int
}

func (c *hookCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	if c.skip > 0 {
		c.skip--
	} else if hook := c.hook; hook != nil {
		c.hook = nil
		hook()
	}
	return tbl, err
}

func TestCommitConflictIsFenced(t *testing.T) {
	for name, withRows := range map[string]bool{"data": true, "bookmark": false} {
		for _, sameCluster := range []bool{true, false} {
			t.Run(name+map[bool]string{true: "/same cluster", false: "/other cluster"}[sameCluster], func(t *testing.T) {
				ctx := context.Background()
				store := newTestSQLiteStore(t)
				ident := table.Identifier{"k8s", "p"}
				tbl, err := store.EnsureTable(ctx, ident, envelopeSchema(), false)
				if err != nil {
					t.Fatalf("EnsureTable: %v", err)
				}
				rows := func(uid string, rv int64) []arrow.RecordBatch {
					return []arrow.RecordBatch{envelopeRow(t, tbl, uid, rv, batch.OpAdded, time.Now())}
				}
				base := Checkpoint{RV: "100", Owner: "old"}
				if _, err := store.AppendWithCheckpoint(ctx, ident, "a", rows("u0", 100), nil, base); err != nil {
					t.Fatalf("seed: %v", err)
				}

				hooked := &hookCatalog{Catalog: store.Catalog(), hook: func() {
					cluster, prev := "a", &base
					if !sameCluster {
						cluster, prev = "b", nil
					}
					if _, err := store.AppendWithCheckpoint(ctx, ident, cluster, rows("u1", 500), prev, Checkpoint{RV: "500", Owner: "new"}); err != nil {
						t.Errorf("concurrent commit: %v", err)
					}
				}}
				var stale []arrow.RecordBatch
				if withRows {
					stale = rows("u2", 110)
					hooked.skip = 1 // to upload them
				}
				_, err = NewStore(hooked).AppendWithCheckpoint(ctx, ident, "a", stale, &base, Checkpoint{RV: "110", Owner: "old"})

				wantRV := "110"
				if sameCluster {
					wantRV = "500"
					if !errors.Is(err, ErrFenced) {
						t.Fatalf("got err=%v, want ErrFenced", err)
					}
				} else if err != nil {
					t.Fatalf("another cluster's commit must not fail this one: %v", err)
				}
				final, err := store.Catalog().LoadTable(ctx, ident)
				if err != nil {
					t.Fatalf("LoadTable: %v", err)
				}
				if cp, err := ReadCheckpoint(final, "a"); err != nil || cp.RV != wantRV {
					t.Fatalf("checkpoint %+v err=%v, want rv=%s", cp, err, wantRV)
				}
			})
		}
	}
}

// lostResponseCatalog commits successfully once but reports a failure.
type lostResponseCatalog struct {
	catalog.Catalog
	skip int // commits to answer before that
	lost bool
}

func (c *lostResponseCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, loc, err := c.Catalog.CommitTable(ctx, ident, reqs, updates)
	if err == nil && c.skip > 0 {
		c.skip--
	} else if err == nil && !c.lost {
		c.lost = true
		return nil, "", errors.New("connection reset")
	}
	return meta, loc, err
}

func TestCommitWithLostResponseIsNotDuplicated(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	tbl, err := store.EnsureTable(ctx, ident, envelopeSchema(), false)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	lossy := &lostResponseCatalog{Catalog: store.Catalog()}
	recs := []arrow.RecordBatch{envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())}
	committed, err := NewStore(lossy).AppendWithCheckpoint(ctx, ident, "a", recs, nil, Checkpoint{RV: "1", Owner: "o"})
	if err != nil {
		t.Fatalf("AppendWithCheckpoint: %v", err)
	}
	if !lossy.lost {
		t.Fatal("failure was never injected")
	}
	if n := len(committed.Metadata().Snapshots()); n != 1 {
		t.Fatalf("got %d snapshots, want 1", n)
	}
}

func TestScanLiveUIDsBreaksRVTiesByTimestamp(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	tbl, err := store.EnsureTable(ctx, ident, envelopeSchema(), true)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	t0 := time.Now()
	recs := []arrow.RecordBatch{
		envelopeRow(t, tbl, "returned", 5, batch.OpAdded, t0),
		envelopeRow(t, tbl, "returned", 5, batch.OpDeleted, t0.Add(time.Second)),
		envelopeRow(t, tbl, "returned", 5, batch.OpAdded, t0.Add(2*time.Second)),
		envelopeRow(t, tbl, "gone", 5, batch.OpAdded, t0),
		envelopeRow(t, tbl, "gone", 5, batch.OpDeleted, t0.Add(time.Second)),
		envelopeRow(t, tbl, "tie", 5, batch.OpDeleted, t0),
		envelopeRow(t, tbl, "tie", 5, batch.OpAdded, t0),
	}
	if _, err := store.AppendWithCheckpoint(ctx, ident, "a", recs, nil, Checkpoint{RV: "5", Owner: "o"}); err != nil {
		t.Fatalf("AppendWithCheckpoint: %v", err)
	}
	live, err := store.ScanLiveUIDs(ctx, ident, "a")
	if err != nil {
		t.Fatalf("ScanLiveUIDs: %v", err)
	}
	if len(live) != 1 || live["returned"] != 5 {
		t.Fatalf("got live=%v, want only returned@5", live)
	}
}

func TestEnsureCurrentStateViewFollowsSchema(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	ident := table.Identifier{"k8s", "p"}
	views := store.Catalog().(catalog.ViewCatalog)

	ensure := func(s *iceberg.Schema) (string, int) {
		t.Helper()
		tbl, err := store.EnsureTable(ctx, ident, s, true)
		if err != nil {
			t.Fatalf("EnsureTable: %v", err)
		}
		if err := store.EnsureCurrentStateView(ctx, tbl); err != nil {
			t.Fatalf("EnsureCurrentStateView: %v", err)
		}
		v, err := views.LoadView(ctx, CurrentStateViewIdent(ident))
		if err != nil {
			t.Fatalf("LoadView: %v", err)
		}
		if _, ok := v.CurrentSchema().FindFieldByName(tbl.Schema().Fields()[tbl.Schema().NumFields()-1].Name); !ok {
			t.Fatalf("view schema is out of date: %v", v.CurrentSchema())
		}
		return v.CurrentVersion().Representations[0].SQL, len(v.Versions())
	}
	extra := iceberg.NestedField{ID: 7, Name: "newColumn", Type: iceberg.PrimitiveTypes.String}
	if sql, _ := ensure(envelopeSchema()); strings.Contains(sql, "newColumn") {
		t.Fatalf("unexpected column:\n%s", sql)
	}
	sql, versions := ensure(envelopeSchema(extra))
	if !strings.Contains(sql, "newColumn") {
		t.Fatalf("view was not updated after schema evolution:\n%s", sql)
	}
	if _, again := ensure(envelopeSchema(extra)); again != versions {
		t.Fatalf("unchanged view gained a version: %d -> %d", versions, again)
	}
}

func TestStaleUpsertAfterRemoval(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	tbl, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), false, "upsert", "v1/pods")
	if err != nil {
		t.Fatal(err)
	}
	rec := envelopeRow(t, tbl, "u", 1, batch.OpAdded, time.Now())
	defer rec.Release()
	cp := Checkpoint{RV: "1", Owner: "pod", Generation: "old"}
	if _, err = s.UpsertWithCheckpoint(ctx, id, "a", []arrow.RecordBatch{rec}, nil, nil, cp); err != nil {
		t.Fatal(err)
	}
	if err = s.DeleteCluster(ctx, id, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.UpsertWithCheckpoint(ctx, id, "a", []arrow.RecordBatch{rec}, nil, &cp, Checkpoint{RV: "2", Owner: "pod"}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale commit: %v", err)
	}
	tbl, err = s.Catalog().LoadTable(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if cp, err := ReadCheckpoint(tbl, "a"); cp != nil || err != nil {
		t.Fatalf("checkpoint resurrected: %v %v", cp, err)
	}
	if rows, err := s.ScanLiveUIDs(ctx, id, "a"); err != nil || len(rows) != 0 {
		t.Fatalf("rows resurrected: %v %v", rows, err)
	}
}

func TestCreateRaceStillEvolvesSchema(t *testing.T) {
	s := newTestSQLiteStore(t)
	ctx := t.Context()
	id := table.Identifier{"ns", "pods"}
	hook := &hookCatalog{Catalog: s.Catalog(), hook: func() {
		if _, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), true, "append", "v1/pods"); err != nil {
			t.Fatal(err)
		}
	}}
	candidate := envelopeSchema(iceberg.NestedField{ID: 7, Name: "extra", Type: iceberg.PrimitiveTypes.String})
	tbl, err := NewStore(hook).EnsureResourceTable(ctx, id, candidate, true, "append", "v1/pods")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tbl.Schema().FindFieldByName("extra"); !ok {
		t.Fatal("lost candidate field")
	}
}
func TestModeAndPartitionChangesRejected(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	if _, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), false, "append", "v1/pods"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"upsert", "append"} {
		if _, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), mode == "append", mode, "v1/pods"); err == nil {
			t.Errorf("accepted incompatible %s", mode)
		}
	}
}

func TestRenewedCheckpointVetoesStaleCleanup(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	if _, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), false, "upsert", "v1/pods"); err != nil {
		t.Fatal(err)
	}
	cp := Checkpoint{RV: "1", Owner: "me", Generation: "before"}
	stale, err := s.AppendWithCheckpoint(ctx, id, "a", nil, nil, cp)
	if err != nil {
		t.Fatal(err)
	}
	renewed := cp
	renewed.Generation = "after"
	if _, err = s.AppendWithCheckpoint(ctx, id, "a", nil, &cp, renewed); err != nil {
		t.Fatal(err)
	}
	if err = s.DeleteClusterAt(ctx, stale, "a"); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale cleanup returned %v", err)
	}
}

func TestHeartbeatDuringCleanupFencesDelete(t *testing.T) {
	c := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	tbl, e := s.EnsureResourceTable(c, id, envelopeSchema(), false, "upsert", "v1/pods")
	if e != nil {
		t.Fatal(e)
	}
	cp := Checkpoint{RV: "1", Owner: "pod", Generation: "old"}
	rec := envelopeRow(t, tbl, "a", 1, batch.OpAdded, time.Now())
	defer rec.Release()
	old, e := s.UpsertWithCheckpoint(c, id, "a", []arrow.RecordBatch{rec}, nil, nil, cp)
	if e != nil {
		t.Fatal(e)
	}
	hook := &hookCatalog{Catalog: s.Catalog(), hook: func() {
		fresh := cp
		fresh.Generation = "new"
		if _, e := s.AppendWithCheckpoint(c, id, "a", nil, &cp, fresh); e != nil {
			t.Fatal(e)
		}
	}}
	e = NewStore(hook).DeleteClusterAt(c, old, "a")
	live, err := s.ScanLiveUIDs(c, id, "a")
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(e, ErrFenced) {
		t.Fatalf("cleanup returned %v, want ErrFenced", e)
	}
	if len(live) != 1 {
		t.Fatal("fresh partition lost")
	}
}

func TestConcurrentBookmarkCannotRegressCheckpoint(t *testing.T) {
	ctx := t.Context()
	s := newTestSQLiteStore(t)
	id := table.Identifier{"ns", "pods"}
	if _, err := s.EnsureResourceTable(ctx, id, envelopeSchema(), true, "append", "v1/pods"); err != nil {
		t.Fatal(err)
	}
	cp := Checkpoint{RV: "1", Owner: "pod", Generation: "initial"}
	if _, err := s.AppendWithCheckpoint(ctx, id, "a", nil, nil, cp); err != nil {
		t.Fatal(err)
	}
	hook := &hookCatalog{Catalog: s.Catalog(), hook: func() {
		if _, err := s.AppendWithCheckpoint(ctx, id, "a", nil, &cp, Checkpoint{RV: "3", Owner: "pod", Generation: "winner"}); err != nil {
			t.Fatal(err)
		}
	}}
	_, err := NewStore(hook).AppendWithCheckpoint(ctx, id, "a", nil, &cp, Checkpoint{RV: "2", Owner: "pod", Generation: "stale"})
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("stale bookmark: %v", err)
	}
	tbl, err := s.Catalog().LoadTable(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	winner, err := ReadCheckpoint(tbl, "a")
	if err != nil || winner == nil || winner.RV != "3" {
		t.Fatalf("checkpoint=%+v err=%v", winner, err)
	}
}
