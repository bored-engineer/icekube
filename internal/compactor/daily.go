package compactor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

const dayMicros = int64(24 * time.Hour / time.Microsecond)

func startOfDay(t time.Time) int64 {
	return floorDiv(t.UnixMicro(), dayMicros) * dayMicros
}

func timeRange(from, to int64) iceberg.BooleanExpression {
	return iceberg.NewAnd(
		iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), from),
		iceberg.LessThan(iceberg.Reference(schema.ColTS), to),
	)
}

// snapshotDays brings the daily snapshots of all clusters up to date. A failed or
// missed run is made up for by the next one.
func (c *clusterCompactor) snapshotDays(ctx context.Context, stats *TableStats) error {
	store := icebergstore.NewStore(c.cat)
	store.Configure(icebergstore.Options{MaxCommitAttempts: c.opts.MaxAttempts, CommitTimeout: c.opts.CommitTimeout})
	today := startOfDay(c.now.Add(-c.opts.CloseGrace))
	if err := store.CloseDays(ctx, c.ident, today); err != nil {
		return err
	}
	// Clusters first seen after this only have rows from today on, so they cannot
	// make the floor below wrong.
	tbl, err := c.cat.LoadTable(ctx, c.ident)
	if err != nil {
		return fmt.Errorf("reload table %v: %w", c.ident, err)
	}
	clusters := discoverClustersFromProperties(tbl.Properties())
	if len(c.opts.Clusters) > 0 {
		clusters = c.opts.Clusters
	}
	var errs []error
	for _, cluster := range clusters {
		if err := c.snapshotCluster(ctx, store, cluster, today, stats); err != nil {
			if ctx.Err() != nil {
				return err
			}
			errs = append(errs, fmt.Errorf("snapshot cluster %q: %w", cluster, err))
		}
	}
	if tbl, err = c.cat.LoadTable(ctx, c.ident); err != nil {
		return errors.Join(append(errs, fmt.Errorf("reload table %v: %w", c.ident, err))...)
	}
	floor := today
	for _, cluster := range discoverClustersFromProperties(tbl.Properties()) {
		day, ok := icebergstore.SnapshotDay(tbl, cluster)
		if !ok && !slices.Contains(clusters, cluster) && len(c.opts.Clusters) == 0 {
			continue // first seen after closing
		}
		if !ok {
			return errors.Join(errs...)
		}
		floor = min(floor, day)
	}
	if err := store.SetSnapshotFloor(ctx, c.ident, floor); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// snapshotCluster writes the missing snapshots of one cluster up to today, whose
// earlier days must have been closed.
func (c *clusterCompactor) snapshotCluster(ctx context.Context, store *icebergstore.Store, cluster string, today int64, stats *TableStats) error {
	tbl, err := c.cat.LoadTable(ctx, c.ident)
	if err != nil {
		return fmt.Errorf("reload table %v: %w", c.ident, err)
	}
	from, ok := icebergstore.SnapshotDay(tbl, cluster)
	day := from + dayMicros
	if !ok {
		// The state at the start of the first day with rows is empty or unknown.
		if from, err = c.firstDay(ctx, tbl, cluster, today); err != nil {
			return err
		}
		day = from + dayMicros
	}
	if c.opts.Retention > 0 {
		// Days past retention are about to be dropped.
		day = max(day, min(startOfDay(c.now.Add(-c.opts.Retention)), today))
	}
	if !ok {
		day = min(day, today) // so that every cluster gets a snapshot, even if empty
	}
	for ; day <= today; from, day = day, day+dayMicros {
		if tbl, err = c.cat.LoadTable(ctx, c.ident); err != nil {
			return fmt.Errorf("reload table %v: %w", c.ident, err)
		}
		files, rows, err := writeSnapshot(ctx, tbl, cluster, from, day)
		if err != nil {
			return fmt.Errorf("write snapshot of %s: %w", formatDay(day), err)
		}
		if err := store.CommitSnapshot(ctx, c.ident, cluster, day, files); err != nil {
			return err
		}
		stats.DaysSnapshotted++
		stats.SnapshotRows += rows
		c.logger.Info("wrote daily snapshot", "table", stats.Table, "cluster", cluster, "day", formatDay(day), "objects", rows)
	}
	return nil
}

func formatDay(day int64) string { return time.UnixMicro(day).UTC().Format(time.DateOnly) }

// firstDay returns the start of the first day with rows of cluster, or today.
func (c *clusterCompactor) firstDay(ctx context.Context, tbl *table.Table, cluster string, today int64) (int64, error) {
	tasks, err := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster))).PlanFiles(ctx)
	if err != nil {
		return 0, fmt.Errorf("plan files: %w", err)
	}
	keys, byDay, ok := groupByPartition(tbl.Spec(), uniqueDataFiles(tasks))
	if !ok || !byDay {
		return 0, fmt.Errorf("daily snapshots need table %v to be partitioned by cluster and day", c.ident)
	}
	first := today
	for _, key := range keys {
		first = min(first, key.day*dayMicros)
	}
	return first, nil
}

// writeSnapshot writes, without committing, the state at the start of day given by
// the rows since from, which start with a snapshot unless there are none before.
func writeSnapshot(ctx context.Context, tbl *table.Table, cluster string, from, day int64) ([]iceberg.DataFile, int64, error) {
	if tbl.CurrentSnapshot() == nil || from >= day {
		return nil, 0, nil
	}
	// Both passes use the same immutable snapshot. Read the four narrow
	// columns first, then stream only the winning payloads to the writer.
	filter := iceberg.NewAnd(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster), timeRange(from, day))
	opts := []table.ScanOption{table.WithSnapshotID(tbl.CurrentSnapshot().SnapshotID), table.WithRowFilter(filter), table.WithMaxConcurrency(1), table.WithArrowBatchSize(1024)}
	keys := tbl.Scan(append(opts, table.WithSelectedFields(schema.ColUID, schema.ColRV, schema.ColTS, schema.ColOp))...)
	latest, err := icebergstore.LatestVersions(ctx, keys, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("scan snapshot keys: %w", err)
	}
	for uid, v := range latest {
		if v.Op == batch.OpDeleted {
			delete(latest, uid)
		}
	}
	count := int64(len(latest))
	if count == 0 {
		return nil, 0, nil
	}
	sc, records, err := tbl.Scan(opts...).ToArrowRecords(ctx)
	if err != nil {
		return nil, 0, err
	}
	winners := func(yield func(arrow.RecordBatch, error) bool) {
		// Sort bounded runs so a large live set never requires a second
		// full copy in memory. WriteRecords packs runs into target-sized files.
		var run []arrow.RecordBatch
		var size uint64
		release := func() {
			for _, r := range run {
				r.Release()
			}
			run = nil
			size = 0
		}
		defer release()
		flush := func() bool {
			if len(run) == 0 {
				return true
			}
			t := array.NewTableFromRecords(sc, run)
			defer t.Release()
			release()
			indices, err := selectAndSortRows(t, "", false, 0)
			if err != nil {
				yield(nil, err)
				return false
			}
			sorted, err := takeRecordBatch(ctx, t, indices)
			if err != nil {
				yield(nil, err)
				return false
			}
			return yield(sorted, nil)
		}
		for rec, err := range records {
			if err != nil {
				yield(nil, err)
				return
			}
			selected, err := snapshotBatch(ctx, rec, latest, day)
			rec.Release()
			if err != nil {
				yield(nil, err)
				return
			}
			if selected != nil {
				run = append(run, selected)
				for _, c := range selected.Columns() {
					size += uint64(c.Data().SizeInBytes())
				}
				if size >= 32<<20 && !flush() {
					return
				}
			}
		}
		if len(latest) != 0 {
			yield(nil, fmt.Errorf("snapshot missing %d live objects", len(latest)))
			return
		}
		flush()
	}
	var files []iceberg.DataFile
	for file, err := range table.WriteRecords(ctx, tbl, sc, winners, table.WithMaxWriteWorkers(1)) {
		if err != nil {
			return nil, 0, err
		}
		files = append(files, file)
	}
	return files, count, nil
}

func snapshotBatch(ctx context.Context, rec arrow.RecordBatch, latest map[string]icebergstore.Version, day int64) (arrow.RecordBatch, error) {
	col := func(name string) arrow.Array { return rec.Column(rec.Schema().FieldIndices(name)[0]) }
	uids := col(schema.ColUID).(*array.String)
	rvs := col(schema.ColRV).(*array.Int64)
	times := col(schema.ColTS).(*array.Timestamp)
	ops := col(schema.ColOp).(*array.String)
	var keep []int64
	for i := range uids.Len() {
		uid := uids.Value(i)
		if v, ok := latest[uid]; ok && v.RV == rvs.Value(i) && v.TS == int64(times.Value(i)) && v.Op == ops.Value(i) {
			keep = append(keep, int64(i))
			delete(latest, uid)
		}
	}
	if len(keep) == 0 {
		return nil, nil
	}
	t := array.NewTableFromRecords(rec.Schema(), []arrow.RecordBatch{rec})
	defer t.Release()
	selected, err := takeRecordBatch(ctx, t, keep)
	if err != nil {
		return nil, err
	}
	defer selected.Release()
	return asSnapshot(selected, day), nil
}

// asSnapshot returns rec with the _icekube_ts, _icekube_op and _icekube_synthetic of SNAPSHOT rows.
func asSnapshot(rec arrow.RecordBatch, day int64) arrow.RecordBatch {
	n := int(rec.NumRows())
	sc := rec.Schema()
	cols := make([]arrow.Array, rec.NumCols())
	for c := range cols {
		var b array.Builder
		switch sc.Field(c).Name {
		case schema.ColTS:
			b = array.NewTimestampBuilder(memory.DefaultAllocator, sc.Field(c).Type.(*arrow.TimestampType))
		case schema.ColOp:
			b = array.NewStringBuilder(memory.DefaultAllocator)
		case schema.ColSynthetic:
			b = array.NewBooleanBuilder(memory.DefaultAllocator)
		default:
			cols[c] = rec.Column(c)
			cols[c].Retain()
			continue
		}
		for range n {
			switch b := b.(type) {
			case *array.TimestampBuilder:
				b.Append(arrow.Timestamp(day))
			case *array.StringBuilder:
				b.Append(batch.OpSnapshot)
			case *array.BooleanBuilder:
				b.Append(true)
			}
		}
		cols[c] = b.NewArray()
		b.Release()
	}
	out := array.NewRecordBatch(sc, cols, rec.NumRows())
	for _, col := range cols {
		col.Release()
	}
	return out
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a^b) < 0 && a%b != 0 {
		q--
	}
	return q
}
