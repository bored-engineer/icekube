package compactor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/schema"
)

// Options configures file compaction, safe historical row pruning, and snapshot expiration.
type Options struct {
	// CommitTimeout bounds each catalog load and commit.
	CommitTimeout time.Duration
	// Retention specifies how long historical (superseded or DELETED) rows are kept.
	// When > 0, superseded rows and DELETED tombstones older than Now-Retention are pruned,
	// while the latest row for every currently-live (_icekube_op != 'DELETED') object is ALWAYS kept.
	// With DailySnapshots, whole UTC days are dropped instead.
	// When <= 0, no rows are dropped (pure file bin-packing & sorting).
	Retention time.Duration

	// DailySnapshots writes a SNAPSHOT row for every live object at the start of each
	// UTC day into the table itself, which must be partitioned by day.
	DailySnapshots bool

	// CloseGrace is how long after midnight UTC a day is closed for DailySnapshots.
	// Streams whose clocks are behind, or whose commits or resyncs began before midnight,
	// have to start over if it is closed too early. The command defaults to DefaultCloseGrace.
	CloseGrace time.Duration

	// MaxAttempts bounds how often a commit is tried if others conflict with it.
	// Defaults to 5.
	MaxAttempts int

	// Concurrency bounds how many clusters are compacted in parallel.
	// Defaults to DefaultCompactionConcurrency (4).
	Concurrency int

	// MinFilesToCompact is the number of data files below the target size (see
	// smallFileRatio) a partition needs before it is rewritten, unless it has delete
	// files or rows to prune. Defaults to 2.
	MinFilesToCompact int

	// ExpireSnapshotsOlderThan expires Iceberg snapshots older than this duration.
	// When <= 0, snapshot expiration is skipped.
	ExpireSnapshotsOlderThan time.Duration

	// RetainLastSnapshots is the minimum number of snapshots to keep during expiration.
	// Defaults to 1.
	RetainLastSnapshots int

	// ExpireMetadataOlderThan deletes table metadata files older than this duration
	// that the table no longer references. When <= 0, none are deleted.
	ExpireMetadataOlderThan time.Duration

	// Clusters optionally restricts compaction to specific cluster names.
	// When empty, all clusters found in icekube.checkpoint.* table properties are compacted.
	Clusters []string

	// Now overrides time.Now for deterministic testing.
	Now func() time.Time

	Logger *slog.Logger
}

// TableStats summarizes the work performed on one Iceberg table.
type TableStats struct {
	Table            string
	ClustersScanned  int
	FilesReplaced    int
	FilesWritten     int
	RowsBefore       int64
	RowsAfter        int64
	RowsPruned       int64
	DaysSnapshotted  int // summed over all clusters
	SnapshotRows     int64
	SnapshotsExpired bool
	MetadataDeleted  int
}

// CompactTable compacts small Parquet files, sorts rows by (namespace, name, _icekube_uid, _icekube_rv),
// optionally prunes superseded/deleted rows past Options.Retention, and
// optionally expires old Iceberg snapshots.
//
// Never blocks or overwrites concurrent commits from streaming icekube workers;
// conflicting rewrites are retried, and a cluster that still cannot be compacted
// is reported in the returned error after all others have been processed.
func CompactTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier, opts Options) (*TableStats, error) {
	if opts.CommitTimeout <= 0 {
		opts.CommitTimeout = icebergstore.DefaultCommitTimeout
	}
	cat = deadlineCatalog{cat, opts.CommitTimeout}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	minFiles := opts.MinFilesToCompact
	if minFiles <= 0 {
		minFiles = 2
	}
	retainLast := opts.RetainLastSnapshots
	if retainLast <= 0 {
		retainLast = 1
	}

	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = DefaultMaxAttempts
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultCompactionConcurrency
	}

	stats := &TableStats{Table: strings.Join(ident, ".")}

	tbl, err := cat.LoadTable(ctx, ident)
	if icebergstore.IsNotFound(err) {
		return stats, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}
	if tbl.CurrentSnapshot() == nil {
		return stats, nil
	}

	cat = icebergstore.BindCatalog(cat, tbl)
	clusters := opts.Clusters
	if len(clusters) == 0 {
		clusters = discoverClustersFromProperties(tbl.Properties())
	}
	if len(clusters) == 0 {
		// Fall back to whole-table compaction if no checkpoint properties exist.
		clusters = []string{""}
	}
	c := &clusterCompactor{
		cat:      cat,
		ident:    ident,
		opts:     opts,
		minFiles: minFiles,
		now:      nowFn().UTC(),
		logger:   logger,
	}
	// A cluster that cannot be compacted must not prevent the others from being
	// maintained, so collect errors instead of returning on the first one.
	var errs []error
	if opts.DailySnapshots {
		if err := c.snapshotDays(ctx, stats); err != nil {
			if ctx.Err() != nil {
				return stats, err
			}
			logger.Error("daily snapshots failed", "table", stats.Table, "err", err)
			errs = append(errs, err)
		}
	}

	layout, bucketField := clusterPartitionLayout(tbl.Spec())
	if len(opts.Clusters) == 0 && (layout == clusterLayoutBucket || layout == clusterLayoutNone) {
		if err := c.compactByBuckets(ctx, tbl, layout == clusterLayoutBucket, bucketField, concurrency, stats); err != nil {
			if ctx.Err() != nil {
				return stats, err
			}
			errs = append(errs, err)
		}
	} else if len(clusters) <= 1 || concurrency == 1 {
		for _, cluster := range clusters {
			if err := c.compact(ctx, cluster, stats); err != nil {
				if ctx.Err() != nil {
					return stats, err
				}
				logger.Error("cluster compaction failed", "table", stats.Table, "cluster", cluster, "err", err)
				errs = append(errs, err)
			}
		}
	} else {
		var (
			wg    sync.WaitGroup
			errMu sync.Mutex
			sem   = make(chan struct{}, min(concurrency, len(clusters)))
		)
		for _, cluster := range clusters {
			if ctx.Err() != nil {
				break
			}
			sem <- struct{}{}
			wg.Add(1)
			go func(cluster string) {
				defer wg.Done()
				defer func() { <-sem }()
				if err := c.compact(ctx, cluster, stats); err != nil {
					if ctx.Err() != nil {
						errMu.Lock()
						errs = append(errs, err)
						errMu.Unlock()
						return
					}
					logger.Error("cluster compaction failed", "table", stats.Table, "cluster", cluster, "err", err)
					errMu.Lock()
					errs = append(errs, err)
					errMu.Unlock()
				}
			}(cluster)
		}
		wg.Wait()
		if ctx.Err() != nil {
			return stats, errors.Join(errs...)
		}
	}

	if opts.ExpireSnapshotsOlderThan > 0 {
		if err := expireSnapshotsWithRetry(ctx, cat, ident, opts.ExpireSnapshotsOlderThan, retainLast, opts.MaxAttempts); err != nil {
			errs = append(errs, err)
		} else {
			stats.SnapshotsExpired = true
			logger.Info("expired old snapshots",
				"table", stats.Table,
				"older_than", opts.ExpireSnapshotsOlderThan,
				"retain_last", retainLast,
			)
		}
	}

	if opts.ExpireMetadataOlderThan > 0 {
		stats.MetadataDeleted, err = expireMetadata(ctx, cat, ident, nowFn().Add(-opts.ExpireMetadataOlderThan))
		if err != nil {
			errs = append(errs, fmt.Errorf("expire metadata files of %v: %w", ident, err))
		}
	}

	return stats, errors.Join(errs...)
}

// expireSnapshotsWithRetry commits ExpireSnapshots with OCC conflict retries so
// concurrent streaming writers do not fail the compaction job.
func expireSnapshotsWithRetry(ctx context.Context, cat catalog.Catalog, ident table.Identifier, olderThan time.Duration, retainLast, maxAttempts int) error {
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(50+rand.IntN(100)) * time.Millisecond):
			}
		}
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return fmt.Errorf("reload table %v for snapshot expiration: %w", ident, err)
		}
		txn := tbl.NewTransaction()
		if err := txn.ExpireSnapshots(
			table.WithOlderThan(olderThan),
			table.WithRetainLast(retainLast),
		); err != nil {
			return fmt.Errorf("stage ExpireSnapshots for %v: %w", ident, err)
		}
		_, err = txn.Commit(ctx)
		if err == nil {
			return nil
		}
		if !errors.Is(err, table.ErrCommitFailed) && !errors.Is(err, table.ErrCommitDiverged) {
			return fmt.Errorf("commit ExpireSnapshots for %v: %w", ident, err)
		}
		lastErr = err
	}
	return fmt.Errorf("commit ExpireSnapshots for %v failed after %d attempts: %w", ident, maxAttempts, lastErr)
}

const (
	DefaultMaxAttempts           = 5
	DefaultCompactionConcurrency = 4
	DefaultCloseGrace            = time.Hour

	// smallFileRatio is the share of the target size below which a file is small. Larger
	// ones are left alone: a partition that needs several files would otherwise be
	// rewritten by every run.
	smallFileRatio = 0.75
)

type clusterCompactor struct {
	cat      catalog.Catalog
	ident    table.Identifier
	opts     Options
	minFiles int
	now      time.Time
	logger   *slog.Logger
	commitMu sync.Mutex
	statsMu  sync.Mutex
}

// rewrite is a compacted replacement for one cluster's files, written to storage
// but not yet committed.
type rewrite struct {
	inputs     map[string]struct{} // paths of the cluster's data and delete files it is based on
	oldFiles   []iceberg.DataFile  // the data files it replaces
	newFiles   []iceberg.DataFile
	rowsBefore int64
	rowsAfter  int64
}

func filePaths(groups ...[]iceberg.DataFile) map[string]struct{} {
	out := make(map[string]struct{})
	for _, files := range groups {
		for _, f := range files {
			out[f.FilePath()] = struct{}{}
		}
	}
	return out
}

// compact rewrites and commits one cluster. Replacing delete files conflicts with
// every concurrent commit to the table, including other clusters', so on conflict
// it reloads the table and, if this cluster's own files are unchanged, re-commits
// the already written rewrite instead of starting over.
func (c *clusterCompactor) compact(ctx context.Context, cluster string, stats *TableStats) error {
	var (
		pending    *rewrite
		pendingTbl *table.Table
		ambiguous  bool // true if ErrCommitDiverged made pending's commit status unknown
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
		scanOpts := []table.ScanOption{table.WithSnapshotID(snap.SnapshotID)}
		if cluster != "" {
			scanOpts = append(scanOpts, table.WithRowFilter(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)))
		}
		scan := tbl.Scan(scanOpts...)
		tasks, err := scan.PlanFiles(ctx)
		if err != nil {
			return fmt.Errorf("plan files for %v cluster=%q: %w", c.ident, cluster, err)
		}
		oldFiles := uniqueDataFiles(tasks)
		oldDeleteFiles := uniqueDeleteFiles(tasks)
		if tbl.Properties()["icekube.mode"] == "upsert" {
			oldDeleteFiles, err = icebergstore.ClusterDeletes(ctx, tbl, cluster)
			if err != nil {
				return fmt.Errorf("list partition deletes: %w", err)
			}
		}

		inputs := filePaths(oldFiles, oldDeleteFiles)
		if pending == nil || !maps.Equal(pending.inputs, inputs) {
			cleanupPending()
			ambiguous = false
			pendingTbl = tbl
			pending, err = c.rewrite(ctx, tbl, scanOpts, cluster, oldFiles, oldDeleteFiles, stats)
			if err != nil {
				return err
			}
			if pending == nil {
				return nil
			}
			pending.inputs = inputs
		}

		c.commitMu.Lock()
		err = c.commit(ctx, tbl, cluster, pending.oldFiles, oldDeleteFiles, pending.newFiles)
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
			c.logger.Info("compacted cluster partition",
				"table", stats.Table,
				"cluster", cluster,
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
			ambiguous = true // unknown error: do not delete files that may have committed
			return err
		}
		lastErr = err
	}
	return fmt.Errorf("gave up after %d conflicting attempts: %w", c.opts.MaxAttempts, lastErr)
}

func (c *clusterCompactor) commit(ctx context.Context, tbl *table.Table, cluster string, oldFiles, oldDeleteFiles, newFiles []iceberg.DataFile) error {
	txn := tbl.NewTransaction()
	snapProps := iceberg.Properties{
		"icekube.operation": "compact",
		"icekube.cluster":   cluster,
	}
	if len(oldDeleteFiles) > 0 {
		if err := txn.ReplaceFiles(ctx, oldFiles, newFiles, oldDeleteFiles, snapProps); err != nil {
			return fmt.Errorf("stage ReplaceFiles for %v cluster=%q: %w", c.ident, cluster, err)
		}
	} else if err := txn.ReplaceDataFiles(ctx, oldFiles, newFiles, snapProps); err != nil {
		return fmt.Errorf("stage ReplaceDataFiles for %v cluster=%q: %w", c.ident, cluster, err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("commit compaction for %v cluster=%q: %w", c.ident, cluster, err)
	}
	return nil
}

// partitionKey identifies a partition of a table written by icekube.
type partitionKey struct {
	cluster string
	day     int64 // days since the epoch; 0 if the table is not partitioned by day
}

// groupByPartition returns the partition of each file, or false if the table has a
// layout other than icekube's own, in which case its files must be treated as one.
func groupByPartition(spec iceberg.PartitionSpec, files []iceberg.DataFile) (keys []partitionKey, byDay, ok bool) {
	var clusterField, dayField int
	for _, f := range spec.Fields() {
		if len(f.SourceIDs) != 1 {
			return nil, false, false
		}
		switch f.Transform.(type) {
		case iceberg.IdentityTransform:
			if f.SourceIDs[0] != schema.FieldIDCluster {
				return nil, false, false
			}
			clusterField = f.FieldID
		case iceberg.DayTransform:
			if f.SourceIDs[0] != schema.FieldIDTS {
				return nil, false, false
			}
			dayField = f.FieldID
		default:
			return nil, false, false
		}
	}
	if clusterField == 0 {
		return nil, false, false
	}
	for _, f := range files {
		if int(f.SpecID()) != spec.ID() {
			return nil, false, false
		}
		var key partitionKey
		if key.cluster, ok = f.Partition()[clusterField].(string); !ok {
			return nil, false, false
		}
		if dayField != 0 {
			day, ok := f.Partition()[dayField].(iceberg.Date)
			if !ok {
				return nil, false, false
			}
			key.day = int64(day)
		}
		keys = append(keys, key)
	}
	return keys, dayField != 0, true
}

// rowPartitions returns the partition of each row, matching groupByPartition.
func rowPartitions(arrowTbl arrow.Table, byDay bool) []partitionKey {
	n := int(arrowTbl.NumRows())
	sc := arrowTbl.Schema()
	keys := make([]partitionKey, n)
	for i, cluster := range extractStringCol(arrowTbl.Column(sc.FieldIndices(schema.ColCluster)[0]), n) {
		keys[i].cluster = cluster
	}
	if byDay {
		for i, ts := range extractTimestampCol(arrowTbl.Column(sc.FieldIndices(schema.ColTS)[0]), n) {
			keys[i].day = floorDiv(ts, dayMicros)
		}
	}
	return keys
}

// expiredBefore returns the start of the first day to keep for cluster. All earlier
// ones are past retention, and that day or a later one starts with a snapshot.
func (c *clusterCompactor) expiredBefore(tbl *table.Table, cluster string) int64 {
	snapshot, ok := icebergstore.SnapshotDay(tbl, cluster)
	if !c.opts.DailySnapshots || c.opts.Retention <= 0 || !ok {
		return math.MinInt64
	}
	return min(snapshot, startOfDay(c.now.Add(-c.opts.Retention)))
}

// rewrite writes the compacted files for one cluster. Only partitions that have
// enough files, delete files, or rows to prune are rewritten. It returns nil if
// there are none.
func (c *clusterCompactor) rewrite(
	ctx context.Context,
	tbl *table.Table,
	scanOpts []table.ScanOption,
	cluster string,
	oldFiles, oldDeleteFiles []iceberg.DataFile,
	stats *TableStats,
) (*rewrite, error) {
	if len(oldFiles) == 0 {
		if len(oldDeleteFiles) > 0 {
			return &rewrite{}, nil
		}
		return nil, nil
	}
	fileKeys, byDay, perPartition := groupByPartition(tbl.Spec(), oldFiles)
	if !perPartition {
		fileKeys, byDay = make([]partitionKey, len(oldFiles)), false
	}
	out := &rewrite{}
	filesIn := make(map[partitionKey]int) // small ones
	smallerThan := int64(smallFileRatio * float64(tbl.Properties().GetInt64(table.WriteTargetFileSizeBytesKey, table.WriteTargetFileSizeBytesDefault)))
	expired := make(map[partitionKey]bool)
	before := c.expiredBefore(tbl, cluster)
	for i, key := range fileKeys {
		if byDay && key.day*dayMicros < before && len(oldDeleteFiles) == 0 {
			// Dropped as a whole, without reading it.
			expired[key] = true
			out.oldFiles = append(out.oldFiles, oldFiles[i])
			out.rowsBefore += oldFiles[i].Count()
			continue
		}
		if oldFiles[i].FileSizeBytes() < smallerThan {
			filesIn[key]++
		} else {
			filesIn[key] += 0 // the partition must be known even without any
		}
	}
	dirty := make(map[partitionKey]bool)
	for key, files := range filesIn {
		// Delete files may span partitions, so they force rewriting all of them.
		if files >= c.minFiles || len(oldDeleteFiles) > 0 {
			dirty[key] = true
		}
	}
	pruneRows := c.opts.Retention > 0 && !c.opts.DailySnapshots
	if len(dirty) == 0 && !pruneRows {
		if len(out.oldFiles) == 0 {
			return nil, nil
		}
		return out, nil
	}
	if !pruneRows && cluster != "" && byDay && len(dirty) < len(filesIn)+len(expired) {
		// Only the days to be rewritten need to be read.
		var days iceberg.BooleanExpression = iceberg.AlwaysFalse{}
		for key := range dirty {
			days = iceberg.NewOr(days, timeRange(key.day*dayMicros, (key.day+1)*dayMicros))
		}
		scanOpts = append(slices.Clone(scanOpts), table.WithRowFilter(iceberg.NewAnd(
			iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster), days)))
	}

	arrowTbl, err := tbl.Scan(scanOpts...).ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan table %v cluster=%q: %w", c.ident, cluster, err)
	}
	defer arrowTbl.Release()
	if arrowTbl.NumRows() == 0 && len(oldDeleteFiles) == 0 && len(out.oldFiles) == 0 {
		return nil, nil
	}

	keepIndices, err := selectAndSortRows(arrowTbl, stats.Table, pruneRows, c.now.Add(-c.opts.Retention).UnixMicro())
	if err != nil {
		return nil, fmt.Errorf("select rows for %v cluster=%q: %w", c.ident, cluster, err)
	}

	rowKeys := make([]partitionKey, arrowTbl.NumRows())
	if perPartition {
		rowKeys = rowPartitions(arrowTbl, byDay)
	}
	kept := make([]bool, len(rowKeys))
	for _, i := range keepIndices {
		kept[i] = true
	}
	for i, key := range rowKeys {
		if !kept[i] {
			dirty[key] = true
		}
	}
	if len(dirty) == 0 && len(out.oldFiles) == 0 {
		c.statsMu.Lock()
		stats.ClustersScanned++
		stats.RowsBefore += arrowTbl.NumRows()
		stats.RowsAfter += arrowTbl.NumRows()
		c.statsMu.Unlock()
		return nil, nil
	}

	out.rowsBefore += arrowTbl.NumRows()
	out.rowsAfter = int64(len(keepIndices))
	var recorded, read int64
	for i, f := range oldFiles {
		if dirty[fileKeys[i]] {
			out.oldFiles = append(out.oldFiles, f)
			recorded += f.Count()
		}
	}
	for _, key := range rowKeys {
		if dirty[key] {
			read++
		}
	}
	// The files and rows of a partition are selected independently; never replace
	// files unless exactly their rows were read.
	if len(oldDeleteFiles) == 0 && recorded != read {
		return nil, fmt.Errorf("compaction of %v cluster=%q read %d rows from files containing %d", c.ident, cluster, read, recorded)
	}
	keepIndices = slices.DeleteFunc(keepIndices, func(i int64) bool { return !dirty[rowKeys[i]] })
	if len(keepIndices) == 0 {
		return out, nil
	}

	compacted, err := takeRecordBatches(ctx, arrowTbl, keepIndices)
	if err != nil {
		return nil, fmt.Errorf("materialize compacted batch for %v cluster=%q: %w", c.ident, cluster, err)
	}
	if out.newFiles, err = writeRecords(ctx, tbl, arrowTbl.Schema(), compacted); err != nil {
		return nil, fmt.Errorf("write compacted parquet for %v cluster=%q: %w", c.ident, cluster, err)
	}
	return out, nil
}

// writeRecords writes and releases all recs, including any unconsumed batches
// if WriteRecords returns an error mid-stream.
func writeRecords(ctx context.Context, tbl *table.Table, sc *arrow.Schema, recs []arrow.RecordBatch) ([]iceberg.DataFile, error) {
	defer func() {
		for _, rec := range recs {
			rec.Release()
		}
	}()
	rowGroupBytes := tbl.Properties().GetInt64(table.ParquetRowGroupSizeBytesKey, table.ParquetRowGroupSizeBytesDefault)
	var files []iceberg.DataFile
	// WriteRecords releases each batch it consumes; slicedSeq hands over ownership. More
	// than one worker would change the order of the rows.
	for df, err := range table.WriteRecords(ctx, tbl, sc, slicedSeq(recs, rowGroupBytes/slicesPerRowGroup), table.WithMaxWriteWorkers(1)) {
		if err != nil {
			return nil, err
		}
		files = append(files, df)
	}
	return files, nil
}

func discoverClustersFromProperties(props iceberg.Properties) []string {
	var clusters []string
	for k := range props {
		if strings.HasPrefix(k, icebergstore.CheckpointPrefix) {
			c := strings.TrimPrefix(k, icebergstore.CheckpointPrefix)
			if c != "" {
				clusters = append(clusters, c)
			}
		}
	}
	slices.Sort(clusters)
	return clusters
}

func uniqueDataFiles(tasks []table.FileScanTask) []iceberg.DataFile {
	seen := make(map[string]struct{}, len(tasks))
	out := make([]iceberg.DataFile, 0, len(tasks))
	for _, t := range tasks {
		p := t.File.FilePath()
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, t.File)
	}
	return out
}

func uniqueDeleteFiles(tasks []table.FileScanTask) []iceberg.DataFile {
	seen := make(map[string]struct{})
	var out []iceberg.DataFile
	add := func(files []iceberg.DataFile) {
		for _, f := range files {
			p := f.FilePath()
			if _, ok := seen[p]; ok {
				continue
			}
			seen[p] = struct{}{}
			out = append(out, f)
		}
	}
	for _, t := range tasks {
		add(t.EqualityDeleteFiles)
		add(t.DeleteFiles)
	}
	return out
}

// objectRows holds the ordering columns of a resource table.
type objectRows struct {
	clusters          []string
	namespaces, names []string // empty for rows without metadata, like inferred tombstones
	uids, ops         []string
	rvs, tss          []int64
}

// compare orders rows for storage. Sorting by _icekube_cluster first keeps each cluster's
// rows contiguous for min/max row-group pruning in bucketed/unpartitioned tables;
// sorting by name before the random UID puts near-identical objects of a workload
// next to each other, which is what Parquet compresses best.
func (o objectRows) compare(a, b int64) int {
	return cmp.Or(
		cmp.Compare(o.clusters[a], o.clusters[b]),
		cmp.Compare(o.namespaces[a], o.namespaces[b]),
		cmp.Compare(o.names[a], o.names[b]),
		cmp.Compare(o.uids[a], o.uids[b]),
		cmp.Compare(o.rvs[a], o.rvs[b]),
		cmp.Compare(o.tss[a], o.tss[b]),
		cmp.Compare(a, b),
	)
}

// readObjectRows returns false if arrowTbl is not a resource table.
func readObjectRows(arrowTbl arrow.Table) (objectRows, bool) {
	n := int(arrowTbl.NumRows())
	var cols []*arrow.Column
	for _, name := range []string{schema.ColUID, schema.ColOp, schema.ColRV, schema.ColTS} {
		idx := arrowTbl.Schema().FieldIndices(name)
		if len(idx) == 0 {
			return objectRows{}, false
		}
		cols = append(cols, arrowTbl.Column(idx[0]))
	}
	clusters := make([]string, n)
	if idx := arrowTbl.Schema().FieldIndices(schema.ColCluster); len(idx) > 0 {
		clusters = extractStringCol(arrowTbl.Column(idx[0]), n)
	}
	return objectRows{
		clusters:   clusters,
		namespaces: extractMetadataField(arrowTbl, "namespace"),
		names:      extractMetadataField(arrowTbl, "name"),
		uids:       extractStringCol(cols[0], n),
		ops:        extractStringCol(cols[1], n),
		rvs:        extractInt64Col(cols[2], n),
		tss:        extractTimestampCol(cols[3], n),
	}, true
}

func (o objectRows) key(i int) string {
	return o.clusters[i] + "\x00" + o.uids[i]
}

// latest maps each (cluster, uid) object to the index of its latest row.
func (o objectRows) latest() map[string]int {
	out := make(map[string]int)
	for i := range o.uids {
		k := o.key(i)
		prev, exists := out[k]
		if !exists || icebergstore.Supersedes(o.rvs[i], o.tss[i], o.ops[i], o.rvs[prev], o.tss[prev], o.ops[prev]) {
			out[k] = i
		}
	}
	return out
}

// selectAndSortRows computes which row indices survive retention pruning (if enabled)
// and returns them in the order of objectRows.compare for resource tables or (_icekube_cluster, _icekube_ts)
// for append-only metadata tables (icekube_clusters, icekube_errors).
func selectAndSortRows(arrowTbl arrow.Table, tableName string, prune bool, cutoffMicros int64) ([]int64, error) {
	rows, ok := readObjectRows(arrowTbl)
	if !ok {
		return selectAndSortMetadataRows(arrowTbl, tableName, prune, cutoffMicros), nil
	}
	latest := map[string]int{}
	recent := make(map[string]bool)
	if prune {
		latest = rows.latest()
		for i, ts := range rows.tss {
			if ts >= cutoffMicros {
				recent[rows.key(i)] = true
			}
		}
	}
	kept := make([]int64, 0, len(rows.uids))
	for i := range rows.uids {
		if prune && rows.tss[i] < cutoffMicros {
			k := rows.key(i)
			// Clock skew can place an older version inside the retention window.
			// Keep the winning tombstone as long as it masks any retained row.
			if latest[k] != i || rows.ops[i] == batch.OpDeleted && !recent[k] {
				continue
			}
		}
		kept = append(kept, int64(i))
	}
	slices.SortFunc(kept, rows.compare)
	return kept, nil
}

// selectAndSortMetadataRows handles append-only metadata tables (icekube_clusters,
// icekube_errors) that have (_icekube_cluster, _icekube_ts) without (_icekube_uid, _icekube_rv, _icekube_op):
// sorts by (_icekube_cluster, _icekube_ts), prunes rows older than cutoffMicros, and for
// icekube_clusters always preserves the latest probe row per _icekube_cluster.
func selectAndSortMetadataRows(arrowTbl arrow.Table, tableName string, prune bool, cutoffMicros int64) []int64 {
	n := int(arrowTbl.NumRows())
	sc := arrowTbl.Schema()
	clusterIdx := sc.FieldIndices(schema.ColCluster)
	tsIdx := sc.FieldIndices(schema.ColTS)
	if len(clusterIdx) == 0 || len(tsIdx) == 0 {
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			out[i] = int64(i)
		}
		return out
	}

	clusters := extractStringCol(arrowTbl.Column(clusterIdx[0]), n)
	tss := extractTimestampCol(arrowTbl.Column(tsIdx[0]), n)

	preserveLatestPerCluster := strings.HasSuffix(tableName, icebergstore.ClustersTableName)
	var latestTS map[string]int64
	if prune && preserveLatestPerCluster {
		latestTS = make(map[string]int64)
		for i := 0; i < n; i++ {
			if prev, ok := latestTS[clusters[i]]; !ok || tss[i] > prev {
				latestTS[clusters[i]] = tss[i]
			}
		}
	}

	type metaRow struct {
		idx     int64
		cluster string
		ts      int64
	}
	kept := make([]metaRow, 0, n)
	for i := 0; i < n; i++ {
		if prune && tss[i] < cutoffMicros {
			if !preserveLatestPerCluster || tss[i] != latestTS[clusters[i]] {
				continue
			}
		}
		kept = append(kept, metaRow{idx: int64(i), cluster: clusters[i], ts: tss[i]})
	}

	slices.SortFunc(kept, func(a, b metaRow) int {
		if c := cmp.Compare(a.cluster, b.cluster); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ts, b.ts); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})

	indices := make([]int64, len(kept))
	for i, k := range kept {
		indices[i] = k.idx
	}
	return indices
}

// takeRecordBatches returns the rows at indices, in order, in as few batches as
// possible. One batch cannot hold more than 2 GiB of any string column, which the
// history of a large cluster exceeds.
func takeRecordBatches(ctx context.Context, arrowTbl arrow.Table, indices []int64) ([]arrow.RecordBatch, error) {
	return splitOnOverflow(indices, func(part []int64) (arrow.RecordBatch, error) {
		return takeRecordBatch(ctx, arrowTbl, part)
	})
}

func splitOnOverflow(indices []int64, take func([]int64) (arrow.RecordBatch, error)) ([]arrow.RecordBatch, error) {
	rec, err := take(indices)
	if err == nil {
		return []arrow.RecordBatch{rec}, nil
	}
	// Arrow has no dedicated error for this.
	if len(indices) < 2 || !strings.Contains(err.Error(), "offset overflow") {
		return nil, err
	}
	half := len(indices) / 2
	first, err := splitOnOverflow(indices[:half], take)
	if err != nil {
		return nil, err
	}
	second, err := splitOnOverflow(indices[half:], take)
	if err != nil {
		for _, rec := range first {
			rec.Release()
		}
		return nil, err
	}
	return append(first, second...), nil
}

func takeRecordBatch(ctx context.Context, arrowTbl arrow.Table, indices []int64) (arrow.RecordBatch, error) {
	alloc := memory.DefaultAllocator
	ib := array.NewInt64Builder(alloc)
	defer ib.Release()
	ib.AppendValues(indices, nil)
	idxArr := ib.NewArray()
	defer idxArr.Release()

	// Concatenate each column's chunks into a single contiguous array via compute.Take.
	cols := make([]arrow.Array, arrowTbl.NumCols())
	idxDatum := compute.NewDatum(idxArr)
	defer idxDatum.Release()

	for c := 0; c < int(arrowTbl.NumCols()); c++ {
		colDatum := compute.NewDatum(arrowTbl.Column(c).Data())
		resDatum, err := compute.Take(ctx, *compute.DefaultTakeOptions(), colDatum, idxDatum)
		colDatum.Release()
		if err != nil {
			for j := 0; j < c; j++ {
				cols[j].Release()
			}
			return nil, fmt.Errorf("take column %s: %w", arrowTbl.Schema().Field(c).Name, err)
		}
		switch d := resDatum.(type) {
		case *compute.ArrayDatum:
			cols[c] = d.MakeArray()
		case *compute.ChunkedDatum:
			// Combine chunks into a single array.
			concat, err := array.Concatenate(d.Value.Chunks(), alloc)
			resDatum.Release()
			if err != nil {
				for j := 0; j < c; j++ {
					cols[j].Release()
				}
				return nil, fmt.Errorf("concatenate column %s: %w", arrowTbl.Schema().Field(c).Name, err)
			}
			cols[c] = concat
			continue
		default:
			resDatum.Release()
			for j := 0; j < c; j++ {
				cols[j].Release()
			}
			return nil, fmt.Errorf("unexpected Take datum type %T", resDatum)
		}
		resDatum.Release()
	}

	rec := array.NewRecordBatch(arrowTbl.Schema(), cols, int64(len(indices)))
	for _, col := range cols {
		col.Release()
	}
	return rec, nil
}

// slicesPerRowGroup is how precisely the target sizes are met.
const slicesPerRowGroup = 8

// slicedSeq yields recs in slices of about maxBytes. Iceberg only starts another row group
// or file between two batches, so a single large one would ignore their target sizes.
func slicedSeq(recs []arrow.RecordBatch, maxBytes int64) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, rec := range recs {
			rows := rec.NumRows()
			var bytes int64
			for _, col := range rec.Columns() {
				bytes += int64(col.Data().SizeInBytes())
			}
			slices := bytes/max(maxBytes, 1) + 1
			size := max(rows/slices, 1)
			for from := int64(0); from < rows; from += size {
				if !yield(rec.NewSlice(from, min(from+size, rows)), nil) {
					return
				}
			}
		}
	}
}

func extractStringCol(col *arrow.Column, n int) []string {
	out := make([]string, 0, n)
	for _, ch := range col.Data().Chunks() {
		a := ch.(*array.String)
		for i := 0; i < a.Len(); i++ {
			out = append(out, a.Value(i))
		}
	}
	return out
}

// extractMetadataField returns the given string field of the metadata column, or ""
// where it is null or the table does not have it.
func extractMetadataField(arrowTbl arrow.Table, field string) []string {
	out := make([]string, arrowTbl.NumRows())
	idx := arrowTbl.Schema().FieldIndices("metadata")
	if len(idx) == 0 {
		return out
	}
	row := 0
	for _, ch := range arrowTbl.Column(idx[0]).Data().Chunks() {
		if meta, ok := ch.(*array.Struct); ok {
			if f, ok := meta.DataType().(*arrow.StructType).FieldIdx(field); ok {
				if values, ok := meta.Field(f).(*array.String); ok {
					for i := range meta.Len() {
						if meta.IsValid(i) && values.IsValid(i) {
							out[row+i] = values.Value(i)
						}
					}
				}
			}
		}
		row += ch.Len()
	}
	return out
}

func extractInt64Col(col *arrow.Column, n int) []int64 {
	out := make([]int64, 0, n)
	for _, ch := range col.Data().Chunks() {
		a := ch.(*array.Int64)
		for i := 0; i < a.Len(); i++ {
			out = append(out, a.Value(i))
		}
	}
	return out
}

func extractTimestampCol(col *arrow.Column, n int) []int64 {
	out := make([]int64, 0, n)
	for _, ch := range col.Data().Chunks() {
		a := ch.(*array.Timestamp)
		for i := 0; i < a.Len(); i++ {
			out = append(out, int64(a.Value(i)))
		}
	}
	return out
}
