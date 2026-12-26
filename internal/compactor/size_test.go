package compactor

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

// The configured sizes must be met, keep the order of the rows across files, and not make
// every run rewrite partitions that need several files.
func TestTargetSizes(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	configure := func(target, rowGroup int) {
		t.Helper()
		f.store.Configure(icebergstore.Options{TableProperties: func(table.Identifier) map[string]string {
			return map[string]string{
				table.WriteTargetFileSizeBytesKey: fmt.Sprint(target),
				table.ParquetRowGroupSizeBytesKey: fmt.Sprint(rowGroup),
				// Row groups are only measured by the pages that are complete.
				table.ParquetPageSizeBytesKey: fmt.Sprint(rowGroup / 10),
			}
		}})
		if err := f.store.ApplyTableProperties(ctx, f.ident); err != nil {
			t.Fatal(err)
		}
	}
	appendRows := func(rv string, day, from, to, step int) {
		t.Helper()
		var events []batch.Event
		for i := from; i < to; i += step {
			// Random, so that the files do not become tiny.
			uid := fmt.Sprintf("%08d-%016x%016x%016x", i, rand.Uint64(), rand.Uint64(), rand.Uint64())
			events = append(events, batch.Event{UID: uid, ResourceVersion: rv, Op: batch.OpAdded})
		}
		rec, err := f.enc.Encode("a", dec(day, 1), events)
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Release()
		if _, err := f.store.AppendWithCheckpoint(ctx, f.ident, "a", []arrow.RecordBatch{rec}, f.checkpoint("a"), icebergstore.Checkpoint{RV: rv, Owner: "o"}); err != nil {
			t.Fatal(err)
		}
	}
	compact := func() *TableStats {
		t.Helper()
		stats, err := CompactTable(ctx, f.cat, f.ident, Options{Now: func() time.Time { return dec(20, 0) }})
		if err != nil {
			t.Fatal(err)
		}
		return stats
	}
	bounds := func(raw map[int][]byte) string { return string(raw[schema.FieldIDUID])[:8] }
	// files returns the files of a day in the order of their rows.
	files := func(day int) []iceberg.DataFile {
		t.Helper()
		tbl, err := f.cat.LoadTable(ctx, f.ident)
		if err != nil {
			t.Fatal(err)
		}
		tasks, err := tbl.Scan(table.WithRowFilter(timeRange(dec(day, 0).UnixMicro(), dec(day+1, 0).UnixMicro()))).PlanFiles(ctx)
		if err != nil {
			t.Fatal(err)
		}
		out := uniqueDataFiles(tasks)
		slices.SortFunc(out, func(a, b iceberg.DataFile) int {
			return strings.Compare(bounds(a.LowerBoundValues()), bounds(b.LowerBoundValues()))
		})
		return out
	}

	const target, rowGroup = 200_000, 50_000
	configure(target, rowGroup)
	const inputs = 8 // each with rows from the whole range, and small enough to be merged
	for i := range inputs {
		appendRows(fmt.Sprint(i+1), 9, i, 20_000, inputs)
	}
	appendRows("20", 10, 0, 10, 1)
	appendRows("21", 10, 10, 20, 1)
	want := f.rows(f.ident)
	compact()
	assertRows(t, f.rows(f.ident), want)
	split := files(9)
	if len(split) < 3 || len(files(10)) != 1 {
		t.Fatalf("day 9 has %d files and day 10 has %d, want several and 1", len(split), len(files(10)))
	}
	for i, file := range split {
		if i == len(split)-1 {
			break // whatever is left
		}
		if size := file.FileSizeBytes(); size < target || size > target+2*rowGroup {
			t.Errorf("file %d has %d bytes, want about %d", i, size, target)
		}
		if n := len(file.SplitOffsets()); n < 3 {
			t.Errorf("file %d has %d row groups, want several", i, n)
		}
		if last, next := bounds(file.UpperBoundValues()), bounds(split[i+1].LowerBoundValues()); last >= next {
			t.Errorf("file %d ends at %s, but the next one begins at %s", i, last, next)
		}
	}

	if stats := compact(); stats.FilesReplaced != 0 {
		t.Errorf("rewrote %d files again although nothing changed", stats.FilesReplaced)
	}
	configure(100*target, rowGroup)
	if stats := compact(); stats.FilesReplaced != len(split) || len(files(9)) != 1 {
		t.Errorf("larger target: replaced %d of %d files, %d left; want 1 left", stats.FilesReplaced, len(split), len(files(9)))
	}
	assertRows(t, f.rows(f.ident), want)

	tbl, err := f.cat.LoadTable(ctx, f.ident)
	if err != nil {
		t.Fatal(err)
	}
	at, err := tbl.Scan(table.WithRowFilter(timeRange(dec(9, 0).UnixMicro(), dec(10, 0).UnixMicro()))).ToArrowTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	if uids := extractStringCol(at.Column(at.Schema().FieldIndices(schema.ColUID)[0]), int(at.NumRows())); !slices.IsSorted(uids) {
		t.Error("the rows of a file with several row groups are out of order")
	}
}

func TestCloseGrace(t *testing.T) {
	for grace, want := range map[time.Duration]int{0: 1, 3 * time.Hour: 0} {
		f := newFixture(t, true)
		f.append(dec(9, 1), "a", "1", batch.OpAdded)
		stats, err := CompactTable(context.Background(), f.cat, f.ident, Options{
			DailySnapshots: true, CloseGrace: grace, Now: func() time.Time { return dec(10, 0).Add(2 * time.Hour) },
		})
		if err != nil {
			t.Fatal(err)
		}
		if int(stats.SnapshotRows) != want {
			t.Errorf("grace %v: %d snapshot rows, want %d", grace, stats.SnapshotRows, want)
		}
	}
}
