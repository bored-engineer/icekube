package compactor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

func TestDailySnapshots(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "gone", "1", batch.OpAdded)
	f.append(dec(9, 2), "pod", "2", batch.OpAdded)
	f.append(dec(9, 3), "gone", "3", batch.OpDeleted)
	f.append(dec(11, 1), "pod", "4", batch.OpModified)
	f.append(dec(12, 0), "new", "5", batch.OpAdded)
	want := []string{
		"09T01 gone@1 ADDED", "09T02 pod@2 ADDED", "09T03 gone@3 DELETED",
		"10T00 pod@2 SNAPSHOT",
		"11T00 pod@2 SNAPSHOT", "11T01 pod@4 MODIFIED",
	}
	// The 12th is still open to late rows of the 11th for an hour.
	f.daily(dec(12, 0).Add(59 * time.Minute))
	assertRows(t, f.rows(f.ident), append(slices.Clone(want), "12T00 new@5 ADDED"))
	want = append(want, "12T00 new@5 ADDED", "12T00 pod@4 SNAPSHOT")
	for range 2 {
		f.daily(dec(12, 1))
		assertRows(t, f.rows(f.ident), want)
	}
	// Whole days are dropped once past retention, also after missed runs.
	f.daily(dec(18, 2))
	assertRows(t, f.rows(f.ident), []string{
		"11T00 pod@2 SNAPSHOT", "11T01 pod@4 MODIFIED",
		"12T00 new@5 ADDED", "12T00 pod@4 SNAPSHOT",
		"13T00 new@5 SNAPSHOT", "13T00 pod@4 SNAPSHOT",
		"14T00 new@5 SNAPSHOT", "14T00 pod@4 SNAPSHOT",
		"15T00 new@5 SNAPSHOT", "15T00 pod@4 SNAPSHOT",
		"16T00 new@5 SNAPSHOT", "16T00 pod@4 SNAPSHOT",
		"17T00 new@5 SNAPSHOT", "17T00 pod@4 SNAPSHOT",
		"18T00 new@5 SNAPSHOT", "18T00 pod@4 SNAPSHOT",
	})
}

// Days past retention are not worth a snapshot, but the first one kept needs the
// state from before them.
func TestDailySnapshotsAfterLongGap(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(1, 1), "pod", "1", batch.OpAdded)
	f.append(dec(2, 1), "gone", "2", batch.OpAdded)
	f.append(dec(3, 1), "gone", "3", batch.OpDeleted)
	if stats := f.daily(dec(30, 2)); stats.DaysSnapshotted != 8 {
		t.Fatalf("stats=%+v, want 8 days", stats)
	}
	if rows := f.rows(f.ident); len(rows) != 8 || rows[0] != "23T00 pod@1 SNAPSHOT" {
		t.Fatalf("rows=%q", rows)
	}
}

func TestClosedDayRejectsRows(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(9, 1), "pod", "1", batch.OpAdded)
	f.daily(dec(10, 2))
	late := f.record("a", dec(9, 23), "pod", "2", batch.OpDeleted)
	defer late.Release()
	cp := icebergstore.Checkpoint{RV: "2", Owner: "o"}
	if _, err := f.store.AppendWithCheckpoint(t.Context(), f.ident, "a", []arrow.RecordBatch{late}, f.checkpoint("a"), cp); !errors.Is(err, icebergstore.ErrDayClosed) {
		t.Fatalf("append: %v, want ErrDayClosed", err)
	}
	stage, err := f.store.NewResyncStage(t.Context(), f.ident)
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Abort()
	late.Retain()
	if err := stage.Write(t.Context(), late); err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Commit(t.Context(), "a", f.checkpoint("a"), cp, false); !errors.Is(err, icebergstore.ErrDayClosed) {
		t.Fatalf("resync: %v, want ErrDayClosed", err)
	}
	assertRows(t, f.rows(f.ident), []string{"09T01 pod@1 ADDED", "10T00 pod@1 SNAPSHOT"})
}

// Without live objects there are no rows to tell that a snapshot was taken.
func TestEmptyDailySnapshot(t *testing.T) {
	f := newFixture(t, true)
	f.append(dec(1, 1), "pod", "1", batch.OpAdded)
	f.append(dec(1, 2), "pod", "2", batch.OpDeleted)
	f.daily(dec(3, 2))
	f.daily(dec(20, 2))
	assertRows(t, f.rows(f.ident), []string{})
	tbl, err := f.cat.LoadTable(t.Context(), f.ident)
	if err != nil {
		t.Fatal(err)
	}
	day, _ := icebergstore.SnapshotDay(tbl, "a")
	floor, _ := icebergstore.SnapshotFloor(tbl)
	if want := dec(20, 0).UnixMicro(); day != want || floor != want {
		t.Fatalf("day=%d floor=%d, want %d", day, floor, want)
	}
}

// commitHook runs hook before every commit going through it.
type commitHook struct {
	catalog.Catalog
	hook func()
}

func (c *commitHook) CommitTable(ctx context.Context, id table.Identifier, r []table.Requirement, u []table.Update) (table.Metadata, string, error) {
	c.hook()
	return c.Catalog.CommitTable(ctx, id, r, u)
}

func (c *commitHook) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	t, err := c.Catalog.LoadTable(ctx, id)
	if err != nil {
		return nil, err
	}
	return table.New(id, t.Metadata(), t.MetadataLocation(), t.FS, c), nil
}

// Random histories, with streams committing during compactions and around midnight,
// must keep the table equal to a model of the full history.
func TestDailySnapshotModel(t *testing.T) {
	type event struct {
		ts          time.Time
		cluster, id string
		op          string
		rv          int64
	}
	for seed := range uint64(24) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 1))
			f := newFixture(t, true)
			var history []event
			now, rv := dec(1, 1), int64(0)
			// commit writes a random event, whose clock may be behind.
			commit := func() {
				cluster := []string{"a", "b"}[r.IntN(2)]
				now = now.Add(time.Second)
				rv++
				ev := event{now, cluster, fmt.Sprint("p", r.IntN(4)), []string{batch.OpAdded, batch.OpModified, batch.OpDeleted}[r.IntN(3)], rv}
				var last *event
				for i := range history {
					if history[i].cluster == cluster {
						last = &history[i]
					}
				}
				if r.IntN(3) == 0 {
					ev.ts = now.Add(-time.Duration(r.IntN(180)) * time.Minute)
				}
				if last != nil {
					if !ev.ts.After(last.ts) {
						ev.ts = last.ts.Add(time.Microsecond) // see rowTime
					}
					if r.IntN(4) == 0 {
						ev.id, ev.rv = last.id, last.rv // like a tombstone and its revival
					}
				}
				rec := f.record(ev.cluster, ev.ts, ev.id, fmt.Sprint(ev.rv), ev.op)
				defer rec.Release()
				_, err := f.store.AppendWithCheckpoint(context.Background(), f.ident, cluster, []arrow.RecordBatch{rec},
					f.checkpoint(cluster), icebergstore.Checkpoint{RV: fmt.Sprint(rv), Owner: "o"})
				if errors.Is(err, icebergstore.ErrDayClosed) {
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				history = append(history, ev)
			}
			state := func(events []event) map[string]event {
				out := map[string]event{}
				for _, e := range events {
					key := e.cluster + "/" + e.id
					p, ok := out[key]
					if !ok || icebergstore.Supersedes(e.rv, e.ts.UnixMicro(), e.op, p.rv, p.ts.UnixMicro(), p.op) {
						out[key] = e
					}
				}
				for key, e := range out {
					if e.op == batch.OpDeleted {
						delete(out, key)
					}
				}
				return out
			}
			before := func(day time.Time) (out []event) {
				for _, e := range history {
					if e.ts.Before(day) {
						out = append(out, e)
					}
				}
				return out
			}
			for step := range 9 {
				for range r.IntN(4) {
					now = now.Add(time.Duration(r.IntN(420)) * time.Minute)
					commit()
				}
				if r.IntN(3) == 0 {
					now = now.Add(24 * time.Hour)
				}
				if r.IntN(2) == 0 {
					// Just after the day was closed, when late rows are most likely.
					now = now.Truncate(24 * time.Hour).Add(25*time.Hour + time.Duration(r.IntN(30))*time.Minute)
				}
				at, budget := now, 2
				cat := &commitHook{f.cat, func() {
					if budget > 0 && r.IntN(3) == 0 {
						budget--
						commit()
					}
				}}
				if _, err := CompactTable(context.Background(), cat, f.ident, Options{
					Retention: 48 * time.Hour, DailySnapshots: true, CloseGrace: DefaultCloseGrace, Now: func() time.Time { return at },
				}); err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				tbl, err := f.cat.LoadTable(context.Background(), f.ident)
				if err != nil {
					t.Fatal(err)
				}
				var want []string
				full := state(history)
				for _, cluster := range []string{"a", "b"} {
					live, err := f.store.ScanLiveUIDs(context.Background(), f.ident, cluster)
					if err != nil {
						t.Fatal(err)
					}
					count := 0
					for key, e := range full {
						if e.cluster == cluster {
							count++
							if got, ok := live[e.id]; !ok || got != e.rv {
								t.Fatalf("step %d: %s is %d, want %d\n%v", step, key, got, e.rv, history)
							}
						}
					}
					if count != len(live) {
						t.Fatalf("step %d: live=%v want=%v\n%v", step, live, full, history)
					}
					// Kept days hold their events and the state before them.
					micros, ok := icebergstore.SnapshotDay(tbl, cluster)
					oldest := at.Add(-48 * time.Hour).Truncate(24 * time.Hour)
					first, last := oldest, time.UnixMicro(micros).UTC()
					for i := len(history) - 1; i >= 0; i-- {
						if e := history[i]; e.cluster == cluster && (!ok || !e.ts.Before(oldest)) {
							want = append(want, fmt.Sprintf("%s %s@%d %s", e.ts.Format("02T15"), e.id, e.rv, e.op))
						}
					}
					for day := first; ok && !day.After(last); day = day.Add(24 * time.Hour) {
						for _, e := range state(before(day)) {
							if e.cluster == cluster {
								want = append(want, fmt.Sprintf("%s %s@%d %s", day.Format("02T15"), e.id, e.rv, batch.OpSnapshot))
							}
						}
					}
				}
				slices.Sort(want)
				if got := f.rows(f.ident); !slices.Equal(got, want) {
					t.Fatalf("step %d at %v:\n got %q\nwant %q\nhistory %v", step, at, got, want, history)
				}
			}
		})
	}
}
