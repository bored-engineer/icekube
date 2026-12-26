package compactor

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

type fixture struct {
	t     *testing.T
	cat   catalog.Catalog
	store *icebergstore.Store
	enc   *encoder.BatchEncoder
	ident table.Identifier
}

func newFixture(t *testing.T, appendMode bool) *fixture {
	t.Helper()
	return newFixtureAt(t, appendMode, "file://"+filepath.Join(t.TempDir(), "warehouse"), nil)
}

func newFixtureAt(t *testing.T, appendMode bool, warehouse string, extra iceberg.Properties) *fixture {
	t.Helper()
	props := iceberg.Properties{
		"type":        "sql",
		"uri":         filepath.Join(t.TempDir(), "catalog.db"),
		"sql.dialect": "sqlite",
		"sql.driver":  "sqlite",
		"warehouse":   warehouse,
	}
	maps.Copy(props, extra)
	cat, err := catalog.Load(context.Background(), "regression", props)
	if err != nil {
		t.Fatalf("load catalog: %v", err)
	}
	f := &fixture{t: t, cat: cat, store: icebergstore.NewStore(cat), ident: table.Identifier{"k8s", "core_pods"}}
	tbl, err := f.store.EnsureTable(context.Background(), f.ident, iceberg.NewSchema(0,
		iceberg.NestedField{ID: schema.FieldIDCluster, Name: schema.ColCluster, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDUID, Name: schema.ColUID, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDRV, Name: schema.ColRV, Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: schema.FieldIDOp, Name: schema.ColOp, Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: schema.FieldIDSynthetic, Name: schema.ColSynthetic, Type: iceberg.PrimitiveTypes.Bool, Required: true},
		iceberg.NestedField{ID: schema.FieldIDTS, Name: schema.ColTS, Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	), appendMode)
	if err != nil {
		t.Fatalf("EnsureTable: %v", err)
	}
	if f.enc, err = encoder.NewBatchEncoder(tbl.Schema(), nil); err != nil {
		t.Fatalf("NewBatchEncoder: %v", err)
	}
	return f
}

func dec(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }

func (f *fixture) record(cluster string, ts time.Time, uid, rv, op string) arrow.RecordBatch {
	f.t.Helper()
	rec, err := f.enc.Encode(cluster, ts, []batch.Event{{UID: uid, ResourceVersion: rv, Op: op}})
	if err != nil {
		f.t.Fatalf("Encode: %v", err)
	}
	return rec
}

func (f *fixture) append(ts time.Time, uid, rv, op string) {
	f.t.Helper()
	rec := f.record("a", ts, uid, rv, op)
	defer rec.Release()
	prev := f.checkpoint("a")
	if _, err := f.store.AppendWithCheckpoint(context.Background(), f.ident, "a", []arrow.RecordBatch{rec}, prev, icebergstore.Checkpoint{RV: rv, Owner: "o"}); err != nil {
		f.t.Fatalf("append: %v", err)
	}
}

func (f *fixture) checkpoint(cluster string) *icebergstore.Checkpoint {
	tbl, err := f.cat.LoadTable(context.Background(), f.ident)
	if err != nil {
		f.t.Fatal(err)
	}
	cp, err := icebergstore.ReadCheckpoint(tbl, cluster)
	if err != nil {
		f.t.Fatal(err)
	}
	return cp
}

func (f *fixture) upsert(cluster, uid, rv string) {
	f.t.Helper()
	rec := f.record(cluster, dec(10, 0), uid, rv, batch.OpAdded)
	defer rec.Release()
	if _, err := f.store.UpsertWithCheckpoint(context.Background(), f.ident, cluster, []arrow.RecordBatch{rec}, []string{uid}, f.checkpoint(cluster), icebergstore.Checkpoint{RV: rv, Owner: "o"}); err != nil {
		f.t.Fatalf("upsert: %v", err)
	}
}

func (f *fixture) archive(now time.Time) {
	f.t.Helper()
	if _, err := CompactTable(context.Background(), f.cat, f.ident, Options{
		Retention: 7 * 24 * time.Hour, ArchiveSuffix: "_archive", Now: func() time.Time { return now },
	}); err != nil {
		f.t.Fatalf("CompactTable: %v", err)
	}
}

func (f *fixture) rows(ident table.Identifier) []string {
	f.t.Helper()
	tbl, err := f.cat.LoadTable(context.Background(), ident)
	if err != nil {
		f.t.Fatalf("LoadTable: %v", err)
	}
	at, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		f.t.Fatalf("scan: %v", err)
	}
	defer at.Release()
	n := int(at.NumRows())
	col := func(name string) *arrow.Column { return at.Column(at.Schema().FieldIndices(name)[0]) }
	uids, rvs := extractStringCol(col(schema.ColUID), n), extractInt64Col(col(schema.ColRV), n)
	ops, tss := extractStringCol(col(schema.ColOp), n), extractTimestampCol(col(schema.ColTS), n)
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s %s@%d %s", time.UnixMicro(tss[i]).UTC().Format("02T15"), uids[i], rvs[i], ops[i])
	}
	slices.Sort(out)
	return out
}

func assertRows(t *testing.T, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got rows:\n%q\nwant:\n%q", got, want)
	}
}

// Compaction usually runs mid-day, when the retention cutoff falls inside a day
// that is not archived yet. Its rows must not be pruned before they are archived.
func TestArchiveKeepsPartiallyExpiredDay(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(10, 0), "short", "10", batch.OpAdded)
	f.append(dec(10, 1), "short", "11", batch.OpDeleted)
	f.append(dec(10, 5), "later", "12", batch.OpAdded)
	f.archive(dec(17, 2))
	assertRows(t, f.rows(f.ident), []string{"10T00 short@10 ADDED", "10T01 short@11 DELETED", "10T05 later@12 ADDED"})
	f.archive(dec(18, 2))
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")),
		[]string{"10T00 short@10 ADDED", "10T01 short@11 DELETED", "10T05 later@12 ADDED"})
	assertRows(t, f.rows(f.ident), []string{"10T05 later@12 ADDED"})
}

// Every archived day needs a baseline of all objects alive at its start, even when
// they were superseded after the cutoff and even on days without events.
func TestArchiveBaselineSurvivesPruning(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 12), "pod", "10", batch.OpAdded)
	f.append(dec(11, 12), "other", "20", batch.OpAdded)
	f.append(dec(14, 12), "pod", "30", batch.OpModified)
	for day := 17; day <= 20; day++ {
		f.archive(dec(day, 2))
	}
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{
		"09T12 pod@10 ADDED",
		"10T00 pod@10 ADDED",
		"11T00 pod@10 ADDED", "11T12 other@20 ADDED",
		"12T00 other@20 ADDED", "12T00 pod@10 ADDED",
	})
}

func TestPruneKeepsRowReaddedAtSameRV(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(1, 0), "pod", "10", batch.OpAdded)
	f.append(dec(2, 0), "pod", "10", batch.OpDeleted)
	f.append(dec(3, 0), "pod", "10", batch.OpAdded)
	if _, err := CompactTable(context.Background(), f.cat, f.ident, Options{
		Retention: 24 * time.Hour, Now: func() time.Time { return dec(20, 0) },
	}); err != nil {
		t.Fatalf("CompactTable: %v", err)
	}
	assertRows(t, f.rows(f.ident), []string{"03T00 pod@10 ADDED"})
}

// conflictCatalog runs hook after the first `times` LoadTable calls past the
// initial one, i.e. between a rewrite being planned and committed.
type conflictCatalog struct {
	catalog.Catalog
	loads, times int
	hook         func(n int)
}

func (c *conflictCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	c.loads++
	if n := c.loads - 1; n >= 1 && n <= c.times {
		c.hook(n)
	}
	return tbl, err
}

func TestUpsertCompactionRetriesConflicts(t *testing.T) {
	for _, writer := range []string{"b", "a"} {
		t.Run("cluster "+writer+" commits", func(t *testing.T) {
			f := newFixture(t, false)
			f.upsert("a", "x", "1")
			f.upsert("a", "x", "2")
			cat := &conflictCatalog{Catalog: f.cat, times: 2, hook: func(n int) {
				f.upsert(writer, "y", fmt.Sprint(10+n))
			}}
			stats, err := CompactTable(context.Background(), cat, f.ident, Options{})
			if err != nil {
				t.Fatalf("CompactTable: %v", err)
			}
			if stats.FilesWritten == 0 {
				t.Fatalf("nothing was compacted: %+v", stats)
			}
			assertRows(t, f.rows(f.ident), []string{"10T00 x@2 ADDED", "10T00 y@12 ADDED"})
		})
	}
}

func TestLateEventsRepairArchiveAndBaselines(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 10), "p", "1", batch.OpAdded)
	f.append(dec(9, 11), "p", "2", batch.OpModified)
	f.archive(dec(19, 2))
	f.append(dec(9, 12), "p", "3", batch.OpDeleted)
	f.append(dec(10, 3), "q", "4", batch.OpAdded)
	f.append(dec(10, 4), "q", "5", batch.OpDeleted)
	for range 2 {
		f.archive(dec(19, 2))
		assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{
			"09T10 p@1 ADDED", "09T11 p@2 MODIFIED", "09T12 p@3 DELETED", "10T03 q@4 ADDED", "10T04 q@5 DELETED",
		})
	}
}
func TestArchiveRefusesUnmarkedDestination(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 10), "p", "1", batch.OpAdded)
	tbl, err := f.cat.LoadTable(t.Context(), f.ident)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.EnsureTable(t.Context(), ArchiveTableIdent(f.ident, "_archive"), tbl.Schema(), true); err != nil {
		t.Fatal(err)
	}
	_, err = CompactTable(t.Context(), f.cat, f.ident, Options{Retention: 24 * time.Hour, ArchiveSuffix: "_archive", Now: func() time.Time { return dec(15, 0) }})
	if err == nil {
		t.Fatal("accepted unrelated table")
	}
}

func TestRetentionPreservesWinningDeleteAcrossCutoff(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(10, 1), "p", "1", batch.OpAdded)
	f.append(dec(9, 23), "p", "2", batch.OpDeleted)
	f.archive(dec(17, 2))
	assertRows(t, f.rows(f.ident), []string{"09T23 p@2 DELETED", "10T01 p@1 ADDED"})
	live, err := f.store.ScanLiveUIDs(t.Context(), f.ident, "a")
	if err != nil || len(live) > 0 {
		t.Fatalf("live=%v err=%v", live, err)
	}
	f.archive(dec(19, 2))
	assertRows(t, f.rows(f.ident), []string{})
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{"09T23 p@2 DELETED", "10T01 p@1 ADDED"})
}

func TestLatePriorEventCannotResurrectArchivedDelete(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "p", "1", batch.OpAdded)
	f.append(dec(9, 3), "p", "3", batch.OpDeleted)
	f.archive(dec(17, 2))
	f.append(dec(9, 2), "p", "2", batch.OpModified)
	f.archive(dec(18, 2))
	f.archive(dec(19, 2))
	assertRows(t, f.rows(f.ident), []string{})
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{"09T01 p@1 ADDED", "09T02 p@2 MODIFIED", "09T03 p@3 DELETED"})
}

func TestIncrementalArchiveHonorsEarlierDelete(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "p", "3", batch.OpDeleted)
	f.archive(dec(17, 2))
	f.append(dec(10, 2), "p", "2", batch.OpModified)
	f.archive(dec(19, 2))
	assertRows(t, f.rows(f.ident), []string{})
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{"09T01 p@3 DELETED", "10T02 p@2 MODIFIED"})
	f.append(dec(12, 2), "p", "4", batch.OpAdded)
	f.archive(dec(21, 2))
	assertRows(t, f.rows(f.ident), []string{"12T02 p@4 ADDED"})
	assertRows(t, f.rows(ArchiveTableIdent(f.ident, "_archive")), []string{"09T01 p@3 DELETED", "10T02 p@2 MODIFIED", "12T02 p@4 ADDED", "13T00 p@4 ADDED"})
}

func TestRetentionWithoutArchivePreservesWinningDelete(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(10, 1), "p", "1", batch.OpAdded)
	f.append(dec(9, 23), "p", "2", batch.OpDeleted)
	run := func(day int) {
		t.Helper()
		if _, err := CompactTable(t.Context(), f.cat, f.ident, Options{Retention: 24 * time.Hour, Now: func() time.Time { return dec(day, 0) }}); err != nil {
			t.Fatal(err)
		}
	}
	run(11)
	assertRows(t, f.rows(f.ident), []string{"09T23 p@2 DELETED", "10T01 p@1 ADDED"})
	run(12)
	assertRows(t, f.rows(f.ident), []string{})
}
