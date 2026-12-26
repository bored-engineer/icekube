package compactor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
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
	// Retention specifies how long historical (superseded or DELETED) rows are kept.
	// When > 0, superseded rows and DELETED tombstones older than Now-Retention are pruned,
	// while the latest row for every currently-live (__op != 'DELETED') object is ALWAYS kept.
	// With ArchiveSuffix set, pruning is aligned down to whole (archived) UTC days and also
	// keeps the row describing each object that was alive at the cutoff.
	// When <= 0, no rows are dropped (pure file bin-packing & sorting).
	Retention time.Duration

	// ArchiveSuffix enables self-contained daily archival when non-empty and Retention > 0.
	// Before pruning rows older than Now-Retention from the live table, each closed UTC day
	// is written to <namespace>.<table><ArchiveSuffix> (partitioned by day(__ts), __cluster)
	// starting with a __synthetic=true baseline snapshot of all objects alive at 00:00:00Z
	// followed by all events from that day.
	ArchiveSuffix string

	// MinFilesToCompact is the number of data files a partition needs before it is
	// rewritten, unless it has delete files or rows to prune. Defaults to 2.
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

	// ExpireOnly skips compaction and pruning and only expires snapshots and metadata.
	ExpireOnly bool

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
	DaysArchived     int
	RowsArchived     int64
	SnapshotsExpired bool
	MetadataDeleted  int
}

// CompactTable compacts small Parquet files, sorts rows by (__uid, __rv),
// optionally prunes superseded/deleted rows past Options.Retention, and
// optionally expires old Iceberg snapshots.
//
// Never blocks or overwrites concurrent commits from streaming icekube workers;
// conflicting rewrites are retried, and a cluster that still cannot be compacted
// is reported in the returned error after all others have been processed.
func CompactTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier, opts Options) (*TableStats, error) {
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

	stats := &TableStats{Table: strings.Join(ident, ".")}

	tbl, err := cat.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) {
		return stats, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}
	if tbl.CurrentSnapshot() == nil {
		return stats, nil
	}

	clusters := opts.Clusters
	if len(clusters) == 0 {
		clusters = discoverClustersFromProperties(tbl.Properties())
	}
	if len(clusters) == 0 {
		// Fall back to whole-table compaction if no checkpoint properties exist.
		clusters = []string{""}
	}
	if opts.ExpireOnly {
		clusters = nil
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
	for _, cluster := range clusters {
		if err := c.compact(ctx, cluster, stats); err != nil {
			if ctx.Err() != nil {
				return stats, err
			}
			logger.Error("cluster compaction failed", "table", stats.Table, "cluster", cluster, "err", err)
			errs = append(errs, err)
		}
	}

	if opts.ExpireSnapshotsOlderThan > 0 {
		tbl, err = cat.LoadTable(ctx, ident)
		if err != nil {
			return stats, errors.Join(append(errs, fmt.Errorf("reload table %v for snapshot expiration: %w", ident, err))...)
		}
		txn := tbl.NewTransaction()
		if err := txn.ExpireSnapshots(
			table.WithOlderThan(opts.ExpireSnapshotsOlderThan),
			table.WithRetainLast(retainLast),
		); err != nil {
			return stats, errors.Join(append(errs, fmt.Errorf("stage ExpireSnapshots for %v: %w", ident, err))...)
		}
		if _, err := txn.Commit(ctx); err != nil {
			return stats, errors.Join(append(errs, fmt.Errorf("commit ExpireSnapshots for %v: %w", ident, err))...)
		}
		stats.SnapshotsExpired = true
		logger.Info("expired old snapshots",
			"table", stats.Table,
			"older_than", opts.ExpireSnapshotsOlderThan,
			"retain_last", retainLast,
		)
	}

	if opts.ExpireMetadataOlderThan > 0 {
		stats.MetadataDeleted, err = expireMetadata(ctx, cat, ident, nowFn().Add(-opts.ExpireMetadataOlderThan))
		if err != nil {
			errs = append(errs, fmt.Errorf("expire metadata files of %v: %w", ident, err))
		}
	}

	return stats, errors.Join(errs...)
}

// maxCompactAttempts bounds how often one cluster is retried when concurrent
// commits conflict with its rewrite.
const maxCompactAttempts = 5

type clusterCompactor struct {
	cat      catalog.Catalog
	ident    table.Identifier
	opts     Options
	minFiles int
	now      time.Time
	logger   *slog.Logger
}

// rewrite is a compacted replacement for one cluster's files, written to storage
// but not yet committed.
type rewrite struct {
	inputs     map[string]struct{} // paths of the cluster's data and delete files it is based on
	oldFiles   []iceberg.DataFile  // the data files it replaces
	newFiles   []iceberg.DataFile
	rowsBefore int64
	rowsAfter  int64
	restored   int64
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
		pending *rewrite
		lastErr error
	)
	for attempt := 0; attempt < maxCompactAttempts; attempt++ {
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

		inputs := filePaths(oldFiles, oldDeleteFiles)
		if pending == nil || !maps.Equal(pending.inputs, inputs) {
			pending, err = c.rewrite(ctx, tbl, scanOpts, cluster, oldFiles, oldDeleteFiles, stats)
			if err != nil {
				return err
			}
			if pending == nil {
				return nil
			}
			pending.inputs = inputs
		}

		if err = c.commit(ctx, tbl, cluster, pending.oldFiles, oldDeleteFiles, pending.newFiles); err == nil {
			pruned := pending.rowsBefore - pending.rowsAfter + pending.restored
			stats.ClustersScanned++
			stats.FilesReplaced += len(pending.oldFiles)
			stats.FilesWritten += len(pending.newFiles)
			stats.RowsBefore += pending.rowsBefore
			stats.RowsAfter += pending.rowsAfter
			stats.RowsPruned += pruned
			c.logger.Info("compacted cluster partition",
				"table", stats.Table,
				"cluster", cluster,
				"files_replaced", len(pending.oldFiles),
				"files_written", len(pending.newFiles),
				"rows_before", pending.rowsBefore,
				"rows_after", pending.rowsAfter,
				"rows_pruned", pruned,
			)
			return nil
		}
		if !errors.Is(err, table.ErrCommitFailed) && !errors.Is(err, table.ErrCommitDiverged) {
			return err
		}
		lastErr = err
	}
	return fmt.Errorf("gave up after %d conflicting attempts: %w", maxCompactAttempts, lastErr)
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
			keys[i].day = floorDiv(ts, int64(24*time.Hour/time.Microsecond))
		}
	}
	return keys
}

// rewrite archives closed days (if enabled) and writes the compacted files for one
// cluster. Only partitions that have enough files, delete files, or rows to prune
// are rewritten. It returns nil if there are none.
func (c *clusterCompactor) rewrite(
	ctx context.Context,
	tbl *table.Table,
	scanOpts []table.ScanOption,
	cluster string,
	oldFiles, oldDeleteFiles []iceberg.DataFile,
	stats *TableStats,
) (*rewrite, error) {
	if len(oldFiles) == 0 {
		return nil, nil
	}
	fileKeys, byDay, perPartition := groupByPartition(tbl.Spec(), oldFiles)
	if !perPartition {
		fileKeys, byDay = make([]partitionKey, len(oldFiles)), false
	}
	filesIn := make(map[partitionKey]int)
	for _, key := range fileKeys {
		filesIn[key]++
	}
	dirty := make(map[partitionKey]bool)
	for key, files := range filesIn {
		// Delete files may span partitions, so they force rewriting all of them.
		if files >= c.minFiles || len(oldDeleteFiles) > 0 {
			dirty[key] = true
		}
	}
	if len(dirty) == 0 && c.opts.Retention <= 0 {
		return nil, nil
	}

	if c.opts.Retention <= 0 && cluster != "" && byDay && len(dirty) < len(filesIn) {
		// Without pruning only the days to be rewritten need to be read.
		var days iceberg.BooleanExpression = iceberg.AlwaysFalse{}
		for key := range dirty {
			start := time.Unix(key.day*24*60*60, 0)
			days = iceberg.NewOr(days, iceberg.NewAnd(
				iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), start.UnixMicro()),
				iceberg.LessThan(iceberg.Reference(schema.ColTS), start.Add(24*time.Hour).UnixMicro()),
			))
		}
		scanOpts = append(slices.Clone(scanOpts), table.WithRowFilter(iceberg.NewAnd(
			iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster), days)))
	}
	arrowTbl, err := tbl.Scan(scanOpts...).ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan table %v cluster=%q: %w", c.ident, cluster, err)
	}
	defer arrowTbl.Release()

	if arrowTbl.NumRows() == 0 && len(oldDeleteFiles) == 0 {
		return nil, nil
	}

	prune := pruneOptions{enabled: c.opts.Retention > 0}
	if prune.enabled {
		cutoff := c.now.Add(-c.opts.Retention)
		if c.opts.ArchiveSuffix != "" {
			// Only whole closed days are archived, so only those may be pruned, and
			// the state as of the cutoff must survive to seed the next day's baseline.
			cutoff = cutoff.Truncate(24 * time.Hour)
			prune.archive = make(archiveState)
			prune.restore = make(archiveState)

			// Archive BEFORE pruning any rows from the live table.
			daysArch, rowsArch, err := archiveClosedDays(
				ctx, c.cat, c.ident, tbl.Schema(), arrowTbl, cluster, cutoff, c.opts.ArchiveSuffix, c.logger, prune.archive,
			)
			stats.DaysArchived += daysArch
			stats.RowsArchived += rowsArch
			if err != nil {
				return nil, fmt.Errorf("archive closed days for %v cluster=%q: %w", c.ident, cluster, err)
			}
		}
		prune.cutoffMicros = cutoff.UnixMicro()
	}

	keepIndices, err := selectAndSortRows(arrowTbl, stats.Table, prune)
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
		if !kept[i] || len(prune.restore) > 0 {
			dirty[key] = true
		}
	}
	if len(dirty) == 0 {
		stats.ClustersScanned++
		stats.RowsBefore += arrowTbl.NumRows()
		stats.RowsAfter += arrowTbl.NumRows()
		return nil, nil
	}

	out := &rewrite{rowsBefore: arrowTbl.NumRows(), rowsAfter: int64(len(keepIndices))}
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
	if len(prune.restore) > 0 {
		rec := deleteMarkers(arrowTbl.Schema(), cluster, prune.restore)
		out.restored = rec.NumRows()
		out.rowsAfter += out.restored
		for df, err := range table.WriteRecords(ctx, tbl, rec.Schema(), recordSeq(rec)) {
			if err != nil {
				return nil, fmt.Errorf("restore archived deletes: %w", err)
			}
			out.newFiles = append(out.newFiles, df)
		}
	}
	if len(keepIndices) == 0 {
		return out, nil
	}
	compacted, err := takeRecordBatches(ctx, arrowTbl, keepIndices)
	if err != nil {
		return nil, fmt.Errorf("materialize compacted batch for %v cluster=%q: %w", c.ident, cluster, err)
	}
	// WriteRecords releases each batch as it consumes it.
	for df, err := range table.WriteRecords(ctx, tbl, arrowTbl.Schema(), recordSeq(compacted...)) {
		if err != nil {
			return nil, fmt.Errorf("write compacted parquet for %v cluster=%q: %w", c.ident, cluster, err)
		}
		out.newFiles = append(out.newFiles, df)
	}
	return out, nil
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

type rowKey struct {
	idx int64
	uid string
	rv  int64
	ts  int64
}

func compareRowKeys(a, b rowKey) int {
	return cmp.Or(
		cmp.Compare(a.uid, b.uid),
		cmp.Compare(a.rv, b.rv),
		cmp.Compare(a.ts, b.ts),
		cmp.Compare(a.idx, b.idx),
	)
}

// pruneOptions controls retention pruning in selectAndSortRows.
type pruneOptions struct {
	enabled      bool
	cutoffMicros int64 // rows with __ts before this may be pruned
	// Winners from live and archived events, including previously pruned deletes.
	archive archiveState
	restore archiveState // archived deletes needed to mask late arrivals
}

// selectAndSortRows computes which row indices survive retention pruning (if enabled)
// and returns them sorted by (__uid, __rv, __ts) for resource tables or (__cluster, __ts)
// for append-only metadata tables (icekube_clusters, icekube_errors).
func selectAndSortRows(arrowTbl arrow.Table, tableName string, prune pruneOptions) ([]int64, error) {
	sc := arrowTbl.Schema()
	uidIdxSlice := sc.FieldIndices(schema.ColUID)
	rvIdxSlice := sc.FieldIndices(schema.ColRV)
	opIdxSlice := sc.FieldIndices(schema.ColOp)
	tsIdxSlice := sc.FieldIndices(schema.ColTS)
	if len(uidIdxSlice) == 0 || len(rvIdxSlice) == 0 || len(opIdxSlice) == 0 || len(tsIdxSlice) == 0 {
		return selectAndSortMetadataRows(arrowTbl, tableName, prune.enabled, prune.cutoffMicros), nil
	}

	n := int(arrowTbl.NumRows())
	uids := extractStringCol(arrowTbl.Column(uidIdxSlice[0]), n)
	rvs := extractInt64Col(arrowTbl.Column(rvIdxSlice[0]), n)
	ops := extractStringCol(arrowTbl.Column(opIdxSlice[0]), n)
	tss := extractTimestampCol(arrowTbl.Column(tsIdxSlice[0]), n)

	// latest and atCutoff map each object to the index of its latest row overall
	// and its latest row before the cutoff.
	latest := make(map[string]int)
	atCutoff := make(map[string]int)
	recent := make(map[string]bool)
	advance := func(m map[string]int, i int) {
		prev, exists := m[uids[i]]
		if !exists || icebergstore.Supersedes(rvs[i], tss[i], ops[i], rvs[prev], tss[prev], ops[prev]) {
			m[uids[i]] = i
		}
	}
	if prune.enabled {
		for i := 0; i < n; i++ {
			advance(latest, i)
			if tss[i] >= prune.cutoffMicros {
				recent[uids[i]] = true
			} else if prune.archive != nil {
				advance(atCutoff, i)
			}
		}
	}
	// Retain the late event for history, and put the winning delete back
	// alongside it until both are outside retention.
	for uid := range recent {
		i := latest[uid]
		if k, ok := prune.archive[uid]; ok && k.op == batch.OpDeleted && ops[i] != batch.OpDeleted &&
			icebergstore.Supersedes(k.rv, k.ts, k.op, rvs[i], tss[i], ops[i]) {
			prune.restore[uid] = k
		}
	}
	keepOld := func(i int) bool {
		uid := uids[i]
		// Clock skew can place an older version inside the retention window.
		// Keep the winning tombstone as long as it masks any retained row.
		if ops[i] == batch.OpDeleted {
			return latest[uid] == i && recent[uid]
		}
		if winner, ok := prune.archive[uid]; ok && winner.op == batch.OpDeleted {
			return false
		}
		if latest[uid] == i {
			return true
		}
		cutoff, ok := atCutoff[uid]
		return ok && cutoff == i
	}

	kept := make([]rowKey, 0, n)
	for i := 0; i < n; i++ {
		if prune.enabled && tss[i] < prune.cutoffMicros && !keepOld(i) {
			continue
		}
		kept = append(kept, rowKey{idx: int64(i), uid: uids[i], rv: rvs[i], ts: tss[i]})
	}
	slices.SortFunc(kept, compareRowKeys)

	indices := make([]int64, len(kept))
	for i, k := range kept {
		indices[i] = k.idx
	}
	return indices, nil
}

// selectAndSortMetadataRows handles append-only metadata tables (icekube_clusters,
// icekube_errors) that have (__cluster, __ts) without (__uid, __rv, __op):
// sorts by (__cluster, __ts), prunes rows older than cutoffMicros, and for
// icekube_clusters always preserves the latest probe row per __cluster.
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

func recordSeq(recs ...arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, rec := range recs {
			if !yield(rec, nil) {
				return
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
