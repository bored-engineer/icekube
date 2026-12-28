package compactor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

type clusterLayout uint8

const (
	clusterLayoutIdentity clusterLayout = iota
	clusterLayoutBucket
	clusterLayoutNone
	clusterLayoutOther
)

// clusterPartitionLayout classifies how spec partitions _icekube_cluster.
func clusterPartitionLayout(spec iceberg.PartitionSpec) (layout clusterLayout, bucketField int) {
	layout = clusterLayoutNone
	for _, f := range spec.Fields() {
		if len(f.SourceIDs) != 1 {
			return clusterLayoutOther, 0
		}
		switch f.Transform.(type) {
		case iceberg.IdentityTransform:
			if f.SourceIDs[0] != schema.FieldIDCluster {
				return clusterLayoutOther, 0
			}
			layout = clusterLayoutIdentity
		case iceberg.BucketTransform:
			if f.SourceIDs[0] != schema.FieldIDCluster {
				return clusterLayoutOther, 0
			}
			layout = clusterLayoutBucket
			bucketField = f.FieldID
		case iceberg.DayTransform:
			if f.SourceIDs[0] != schema.FieldIDTS {
				return clusterLayoutOther, 0
			}
		default:
			return clusterLayoutOther, 0
		}
	}
	return layout, bucketField
}

func dayPartitionField(spec iceberg.PartitionSpec) int {
	for _, f := range spec.Fields() {
		if _, ok := f.Transform.(iceberg.DayTransform); ok && len(f.SourceIDs) == 1 && f.SourceIDs[0] == schema.FieldIDTS {
			return f.FieldID
		}
	}
	return 0
}

// compactByBuckets compacts a bucket(N, _icekube_cluster) or unpartitioned/day-only table.
// For bucketed tables it discovers active buckets from a single PlanFiles call and
// compacts up to concurrency buckets in parallel (with serialized commits).
func (c *clusterCompactor) compactByBuckets(
	ctx context.Context,
	tbl *table.Table,
	hasBucket bool,
	bucketField int,
	concurrency int,
	stats *TableStats,
) error {
	if !hasBucket {
		return c.compactBucket(ctx, 0, false, 0, stats)
	}

	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return nil
	}
	tasks, err := tbl.Scan(table.WithSnapshotID(snap.SnapshotID)).PlanFiles(ctx)
	if err != nil {
		return fmt.Errorf("plan files for %v: %w", c.ident, err)
	}
	bucketSet := make(map[int32]struct{})
	spec := tbl.Spec()
	specID := spec.ID()
	for _, t := range tasks {
		if int(t.File.SpecID()) != specID {
			continue
		}
		if b, ok := t.File.Partition()[bucketField].(int32); ok {
			bucketSet[b] = struct{}{}
		}
	}
	if tbl.Properties()["icekube.mode"] == "upsert" {
		if dels, err := icebergstore.BucketDeletes(ctx, tbl, 0, false); err == nil {
			for _, d := range dels {
				if int(d.SpecID()) != specID {
					continue
				}
				if b, ok := d.Partition()[bucketField].(int32); ok {
					bucketSet[b] = struct{}{}
				}
			}
		}
	}
	buckets := slices.Sorted(maps.Keys(bucketSet))
	if len(buckets) == 0 {
		return nil
	}

	var errs []error
	if len(buckets) == 1 || concurrency == 1 {
		for _, b := range buckets {
			if err := c.compactBucket(ctx, b, true, bucketField, stats); err != nil {
				if ctx.Err() != nil {
					return err
				}
				c.logger.Error("bucket compaction failed", "table", stats.Table, "bucket", b, "err", err)
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}

	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
		sem   = make(chan struct{}, min(concurrency, len(buckets)))
	)
	for _, b := range buckets {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(bucket int32) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := c.compactBucket(ctx, bucket, true, bucketField, stats); err != nil {
				if ctx.Err() != nil {
					errMu.Lock()
					errs = append(errs, err)
					errMu.Unlock()
					return
				}
				c.logger.Error("bucket compaction failed", "table", stats.Table, "bucket", bucket, "err", err)
				errMu.Lock()
				errs = append(errs, err)
				errMu.Unlock()
			}
		}(b)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (c *clusterCompactor) compactBucket(
	ctx context.Context,
	bucket int32,
	hasBucket bool,
	bucketField int,
	stats *TableStats,
) error {
	var (
		pending    *rewrite
		pendingTbl *table.Table
		ambiguous  bool
		lastErr    error
	)
	cleanupPending := func() {
		if pending == nil || ambiguous || len(pending.newFiles) == 0 || pendingTbl == nil {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		fsys, err := pendingTbl.FS(cleanCtx)
		if err != nil {
			return
		}
		for _, f := range pending.newFiles {
			_ = fsys.Remove(cleanCtx, f.FilePath())
		}
		pending.newFiles = nil
	}
	defer cleanupPending()

	label := "all"
	if hasBucket {
		label = "bucket-" + strconv.Itoa(int(bucket))
	}

	for attempt := 0; attempt < c.opts.MaxAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(50+rand.IntN(100)) * time.Millisecond):
			}
		}
		tbl, err := c.cat.LoadTable(ctx, c.ident)
		if err != nil {
			return fmt.Errorf("reload table %v: %w", c.ident, err)
		}
		snap := tbl.CurrentSnapshot()
		if snap == nil {
			return nil
		}
		scan := tbl.Scan(table.WithSnapshotID(snap.SnapshotID))
		allTasks, err := scan.PlanFiles(ctx)
		if err != nil {
			return fmt.Errorf("plan files for %v %s: %w", c.ident, label, err)
		}

		spec := tbl.Spec()
		specID := spec.ID()
		var bucketTasks []table.FileScanTask
		if !hasBucket {
			bucketTasks = allTasks
		} else {
			for _, t := range allTasks {
				if int(t.File.SpecID()) == specID {
					if b, ok := t.File.Partition()[bucketField].(int32); ok && b == bucket {
						bucketTasks = append(bucketTasks, t)
					}
				}
			}
		}

		oldFiles := uniqueDataFiles(bucketTasks)
		oldDeleteFiles := uniqueDeleteFiles(bucketTasks)
		if tbl.Properties()["icekube.mode"] == "upsert" {
			oldDeleteFiles, err = icebergstore.BucketDeletes(ctx, tbl, int(bucket), hasBucket)
			if err != nil {
				return fmt.Errorf("list bucket deletes: %w", err)
			}
		}

		inputs := filePaths(oldFiles, oldDeleteFiles)
		if pending == nil || !maps.Equal(pending.inputs, inputs) {
			cleanupPending()
			ambiguous = false
			pendingTbl = tbl
			pending, err = c.rewriteBucket(ctx, tbl, scan, bucketTasks, oldFiles, oldDeleteFiles, stats)
			if err != nil {
				return err
			}
			if pending == nil {
				return nil
			}
			pending.inputs = inputs
		}

		c.commitMu.Lock()
		err = c.commit(ctx, tbl, label, pending.oldFiles, oldDeleteFiles, pending.newFiles)
		c.commitMu.Unlock()
		if err == nil {
			pruned := pending.rowsBefore - pending.rowsAfter
			c.statsMu.Lock()
			stats.ClustersScanned++
			stats.FilesReplaced += len(pending.oldFiles)
			stats.FilesWritten += len(pending.newFiles)
			stats.RowsBefore += pending.rowsBefore
			stats.RowsAfter += pending.rowsAfter
			stats.RowsPruned += pruned
			c.statsMu.Unlock()
			c.logger.Info("compacted partition",
				"table", stats.Table,
				"partition", label,
				"files_replaced", len(pending.oldFiles),
				"files_written", len(pending.newFiles),
				"rows_before", pending.rowsBefore,
				"rows_after", pending.rowsAfter,
				"rows_pruned", pruned,
			)
			pending = nil
			return nil
		}
		if errors.Is(err, table.ErrCommitDiverged) {
			ambiguous = true
		} else if !errors.Is(err, table.ErrCommitFailed) {
			ambiguous = true
			return err
		}
		lastErr = err
	}
	return fmt.Errorf("gave up compacting %s after %d conflicting attempts: %w", label, c.opts.MaxAttempts, lastErr)
}

// expiredBeforeTable returns the earliest day safe to drop across all clusters
// tracked in tbl's properties when DailySnapshots and Retention are enabled.
func (c *clusterCompactor) expiredBeforeTable(tbl *table.Table) int64 {
	if !c.opts.DailySnapshots || c.opts.Retention <= 0 {
		return math.MinInt64
	}
	clusters := discoverClustersFromProperties(tbl.Properties())
	if len(clusters) == 0 {
		return math.MinInt64
	}
	earliest := startOfDay(c.now.Add(-c.opts.Retention))
	for _, cl := range clusters {
		snap, ok := icebergstore.SnapshotDay(tbl, cl)
		if !ok {
			return math.MinInt64
		}
		earliest = min(earliest, snap)
	}
	return earliest
}

func (c *clusterCompactor) rewriteBucket(
	ctx context.Context,
	tbl *table.Table,
	scan *table.Scan,
	bucketTasks []table.FileScanTask,
	oldFiles, oldDeleteFiles []iceberg.DataFile,
	stats *TableStats,
) (*rewrite, error) {
	if len(oldFiles) == 0 {
		if len(oldDeleteFiles) > 0 {
			return &rewrite{}, nil
		}
		return nil, nil
	}

	spec := tbl.Spec()
	dayField := dayPartitionField(spec)
	byDay := dayField != 0
	specID := spec.ID()

	fileDay := func(f iceberg.DataFile) (int64, bool) {
		if !byDay || int(f.SpecID()) != specID {
			return 0, !byDay
		}
		d, ok := f.Partition()[dayField].(iceberg.Date)
		if !ok {
			return 0, false
		}
		return int64(d), true
	}

	out := &rewrite{}
	filesInDay := make(map[int64]int)
	smallerThan := int64(smallFileRatio * float64(tbl.Properties().GetInt64(table.WriteTargetFileSizeBytesKey, table.WriteTargetFileSizeBytesDefault)))
	before := c.expiredBeforeTable(tbl)

	expiredFiles := make(map[string]bool)
	for _, f := range oldFiles {
		day, ok := fileDay(f)
		if byDay && ok && day*dayMicros < before && len(oldDeleteFiles) == 0 {
			expiredFiles[f.FilePath()] = true
			out.oldFiles = append(out.oldFiles, f)
			out.rowsBefore += f.Count()
			continue
		}
		if f.FileSizeBytes() < smallerThan {
			filesInDay[day]++
		} else {
			filesInDay[day] += 0
		}
	}

	dirtyDays := make(map[int64]bool)
	for day, count := range filesInDay {
		if count >= c.minFiles || len(oldDeleteFiles) > 0 {
			dirtyDays[day] = true
		}
	}
	pruneRows := c.opts.Retention > 0 && !c.opts.DailySnapshots
	if len(dirtyDays) == 0 && !pruneRows {
		if len(out.oldFiles) == 0 {
			return nil, nil
		}
		return out, nil
	}

	// Select only tasks belonging to dirty days (or all non-expired tasks when pruning rows).
	var tasksToRead []table.FileScanTask
	readFiles := make(map[string]bool)
	for _, t := range bucketTasks {
		p := t.File.FilePath()
		if expiredFiles[p] {
			continue
		}
		day, _ := fileDay(t.File)
		if pruneRows || dirtyDays[day] {
			tasksToRead = append(tasksToRead, t)
			readFiles[p] = true
		}
	}
	if len(tasksToRead) == 0 {
		if len(out.oldFiles) == 0 {
			return nil, nil
		}
		return out, nil
	}

	arrowTbl, err := readTasksToArrowTable(ctx, scan, tasksToRead)
	if err != nil {
		return nil, fmt.Errorf("read tasks for %v: %w", c.ident, err)
	}
	defer arrowTbl.Release()
	if arrowTbl.NumRows() == 0 && len(oldDeleteFiles) == 0 && len(out.oldFiles) == 0 {
		return nil, nil
	}

	keepIndices, err := selectAndSortRows(arrowTbl, stats.Table, pruneRows, c.now.Add(-c.opts.Retention).UnixMicro())
	if err != nil {
		return nil, fmt.Errorf("select rows for %v: %w", c.ident, err)
	}

	var rowDays []int64
	if byDay {
		sc := arrowTbl.Schema()
		tss := extractTimestampCol(arrowTbl.Column(sc.FieldIndices(schema.ColTS)[0]), int(arrowTbl.NumRows()))
		rowDays = make([]int64, len(tss))
		for i, ts := range tss {
			rowDays[i] = floorDiv(ts, dayMicros)
		}
	} else {
		rowDays = make([]int64, arrowTbl.NumRows())
	}

	kept := make([]bool, len(rowDays))
	for _, i := range keepIndices {
		kept[i] = true
	}
	for i, day := range rowDays {
		if !kept[i] {
			dirtyDays[day] = true
		}
	}
	if len(dirtyDays) == 0 && len(out.oldFiles) == 0 {
		c.statsMu.Lock()
		stats.ClustersScanned++
		stats.RowsBefore += arrowTbl.NumRows()
		stats.RowsAfter += arrowTbl.NumRows()
		c.statsMu.Unlock()
		return nil, nil
	}

	out.rowsBefore += arrowTbl.NumRows()
	out.rowsAfter = int64(len(keepIndices))
	for _, f := range oldFiles {
		if !readFiles[f.FilePath()] {
			continue
		}
		day, _ := fileDay(f)
		if dirtyDays[day] {
			out.oldFiles = append(out.oldFiles, f)
		}
	}

	keepIndices = slices.DeleteFunc(keepIndices, func(i int64) bool { return !dirtyDays[rowDays[i]] })
	if len(keepIndices) == 0 {
		return out, nil
	}

	compacted, err := takeRecordBatches(ctx, arrowTbl, keepIndices)
	if err != nil {
		return nil, fmt.Errorf("materialize compacted batch for %v: %w", c.ident, err)
	}
	if out.newFiles, err = writeRecords(ctx, tbl, arrowTbl.Schema(), compacted); err != nil {
		return nil, fmt.Errorf("write compacted parquet for %v: %w", c.ident, err)
	}
	return out, nil
}

func readTasksToArrowTable(ctx context.Context, scan *table.Scan, tasks []table.FileScanTask) (arrow.Table, error) {
	sc, itr, err := scan.ReadTasks(ctx, tasks)
	if err != nil {
		return nil, err
	}
	var records []arrow.RecordBatch
	defer func() {
		for _, rec := range records {
			rec.Release()
		}
	}()
	for rec, err := range itr {
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return array.NewTableFromRecords(sc, records), nil
}
