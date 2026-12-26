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
	as, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		t.Fatalf("SchemaToArrowSchema: %v", err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	b.Field(0).(*array.StringBuilder).Append("a")
	b.Field(1).(*array.StringBuilder).Append(uid)
	b.Field(2).(*array.Int64Builder).Append(rv)
	b.Field(3).(*array.StringBuilder).Append(op)
	b.Field(4).(*array.BooleanBuilder).Append(false)
	b.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(ts.UnixMicro()))
	return b.NewRecordBatch()
}

// hookCatalog runs hook once, right after the first LoadTable, i.e. between a
// writer's checkpoint check and its commit.
type hookCatalog struct {
	catalog.Catalog
	hook func()
}

func (c *hookCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	if hook := c.hook; hook != nil {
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
	lost bool
}

func (c *lostResponseCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, loc, err := c.Catalog.CommitTable(ctx, ident, reqs, updates)
	if err == nil && !c.lost {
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
		if err := store.EnsureCurrentStateView(ctx, ident, tbl.Schema()); err != nil {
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
