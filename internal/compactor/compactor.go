package compactor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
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
	// When <= 0, no rows are dropped (pure file bin-packing & sorting).
	Retention time.Duration

	// ArchiveSuffix enables self-contained daily archival when non-empty and Retention > 0.
	// Before pruning rows older than Now-Retention from the live table, each closed UTC day
	// is written to <namespace>.<table><ArchiveSuffix> (partitioned by day(__ts), __cluster)
	// starting with a __synthetic=true baseline snapshot of all objects alive at 00:00:00Z
	// followed by all events from that day.
	ArchiveSuffix string

	// MinFilesToCompact skips rewriting a cluster if it has fewer than this many
	// data files and Retention <= 0. Defaults to 2.
	MinFilesToCompact int

	// ExpireSnapshotsOlderThan expires Iceberg snapshots older than this duration.
	// When <= 0, snapshot expiration is skipped.
	ExpireSnapshotsOlderThan time.Duration

	// RetainLastSnapshots is the minimum number of snapshots to keep during expiration.
	// Defaults to 1.
	RetainLastSnapshots int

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
}

// CompactTable compacts small Parquet files, sorts rows by (__uid, __rv),
// optionally prunes superseded/deleted rows past Options.Retention, and
// optionally expires old Iceberg snapshots.
//
// Uses txn.ReplaceDataFiles so concurrent live FastAppend commits from
// streaming icekube workers are never blocked or overwritten.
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

	now := nowFn().UTC()
	var cutoffMicros int64
	if opts.Retention > 0 {
		cutoffMicros = now.Add(-opts.Retention).UnixMicro()
	}

	for _, cluster := range clusters {
		// Reload latest metadata before each cluster pass.
		tbl, err = cat.LoadTable(ctx, ident)
		if err != nil {
			return stats, fmt.Errorf("reload table %v: %w", ident, err)
		}
		snap := tbl.CurrentSnapshot()
		if snap == nil {
			continue
		}

		scanOpts := []table.ScanOption{table.WithSnapshotID(snap.SnapshotID)}
		if cluster != "" {
			scanOpts = append(scanOpts, table.WithRowFilter(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)))
		}
		scan := tbl.Scan(scanOpts...)

		tasks, err := scan.PlanFiles(ctx)
		if err != nil {
			return stats, fmt.Errorf("plan files for %v cluster=%q: %w", ident, cluster, err)
		}

		oldFiles := uniqueDataFiles(tasks)
		oldDeleteFiles := uniqueDeleteFiles(tasks)
		if len(oldFiles) == 0 && len(oldDeleteFiles) == 0 {
			continue
		}
		if len(oldFiles) < minFiles && len(oldDeleteFiles) == 0 && opts.Retention <= 0 {
			continue
		}

		stats.ClustersScanned++

		arrowTbl, err := scan.ToArrowTable(ctx)
		if err != nil {
			return stats, fmt.Errorf("scan table %v cluster=%q: %w", ident, cluster, err)
		}

		rowsBefore := arrowTbl.NumRows()
		stats.RowsBefore += rowsBefore

		if rowsBefore == 0 {
			arrowTbl.Release()
			continue
		}

		// If archival is enabled, write self-contained daily partitions for closed days
		// older than Retention BEFORE pruning any rows from the live table.
		if opts.ArchiveSuffix != "" && opts.Retention > 0 {
			cutoffTime := now.Add(-opts.Retention)
			daysArch, rowsArch, archErr := archiveClosedDays(
				ctx, cat, ident, tbl.Schema(), arrowTbl, cluster, cutoffTime, opts.ArchiveSuffix, logger,
			)
			if archErr != nil {
				arrowTbl.Release()
				return stats, fmt.Errorf("archive closed days for %v cluster=%q: %w", ident, cluster, archErr)
			}
			stats.DaysArchived += daysArch
			stats.RowsArchived += rowsArch
		}

		keepIndices, err := selectAndSortRows(arrowTbl, stats.Table, opts.Retention > 0, cutoffMicros)
		if err != nil {
			arrowTbl.Release()
			return stats, fmt.Errorf("select rows for %v cluster=%q: %w", ident, cluster, err)
		}

		rowsAfter := int64(len(keepIndices))
		pruned := rowsBefore - rowsAfter

		// If nothing was pruned, no delete files exist, and file count is already < minFiles, skip rewrite.
		if pruned == 0 && len(oldDeleteFiles) == 0 && len(oldFiles) < minFiles {
			arrowTbl.Release()
			stats.RowsAfter += rowsBefore
			continue
		}

		var newFiles []iceberg.DataFile
		if rowsAfter > 0 {
			compactedRec, err := takeRecordBatch(ctx, arrowTbl, keepIndices)
			arrowTbl.Release()
			if err != nil {
				return stats, fmt.Errorf("materialize compacted batch for %v cluster=%q: %w", ident, cluster, err)
			}

			// WriteRecords releases compactedRec as it consumes it.
			recordsSeq := singleRecordSeq(compactedRec)
			for df, writeErr := range table.WriteRecords(ctx, tbl, compactedRec.Schema(), recordsSeq) {
				if writeErr != nil {
					return stats, fmt.Errorf("write compacted parquet for %v cluster=%q: %w", ident, cluster, writeErr)
				}
				newFiles = append(newFiles, df)
			}
		} else {
			arrowTbl.Release()
		}

		txn := tbl.NewTransaction()
		snapProps := iceberg.Properties{
			"icekube.operation": "compact",
			"icekube.cluster":   cluster,
		}
		if len(oldDeleteFiles) > 0 {
			if err := txn.ReplaceFiles(ctx, oldFiles, newFiles, oldDeleteFiles, snapProps); err != nil {
				return stats, fmt.Errorf("stage ReplaceFiles for %v cluster=%q: %w", ident, cluster, err)
			}
		} else {
			if err := txn.ReplaceDataFiles(ctx, oldFiles, newFiles, snapProps); err != nil {
				return stats, fmt.Errorf("stage ReplaceDataFiles for %v cluster=%q: %w", ident, cluster, err)
			}
		}
		if _, err := txn.Commit(ctx); err != nil {
			return stats, fmt.Errorf("commit compaction for %v cluster=%q: %w", ident, cluster, err)
		}

		stats.FilesReplaced += len(oldFiles)
		stats.FilesWritten += len(newFiles)
		stats.RowsAfter += rowsAfter
		stats.RowsPruned += pruned

		logger.Info("compacted cluster partition",
			"table", stats.Table,
			"cluster", cluster,
			"files_replaced", len(oldFiles),
			"files_written", len(newFiles),
			"rows_before", rowsBefore,
			"rows_after", rowsAfter,
			"rows_pruned", pruned,
		)
	}

	if opts.ExpireSnapshotsOlderThan > 0 {
		tbl, err = cat.LoadTable(ctx, ident)
		if err != nil {
			return stats, fmt.Errorf("reload table %v for snapshot expiration: %w", ident, err)
		}
		txn := tbl.NewTransaction()
		if err := txn.ExpireSnapshots(
			table.WithOlderThan(opts.ExpireSnapshotsOlderThan),
			table.WithRetainLast(retainLast),
		); err != nil {
			return stats, fmt.Errorf("stage ExpireSnapshots for %v: %w", ident, err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			return stats, fmt.Errorf("commit ExpireSnapshots for %v: %w", ident, err)
		}
		stats.SnapshotsExpired = true
		logger.Info("expired old snapshots",
			"table", stats.Table,
			"older_than", opts.ExpireSnapshotsOlderThan,
			"retain_last", retainLast,
		)
	}

	return stats, nil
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
}

// selectAndSortRows computes which row indices survive retention pruning (if enabled)
// and returns them sorted by (__uid, __rv) for resource tables or (__cluster, __ts)
// for append-only metadata tables (icekube_clusters, icekube_errors).
func selectAndSortRows(arrowTbl arrow.Table, tableName string, prune bool, cutoffMicros int64) ([]int64, error) {
	sc := arrowTbl.Schema()
	uidIdxSlice := sc.FieldIndices(schema.ColUID)
	rvIdxSlice := sc.FieldIndices(schema.ColRV)
	opIdxSlice := sc.FieldIndices(schema.ColOp)
	tsIdxSlice := sc.FieldIndices(schema.ColTS)
	if len(uidIdxSlice) == 0 || len(rvIdxSlice) == 0 || len(opIdxSlice) == 0 || len(tsIdxSlice) == 0 {
		return selectAndSortMetadataRows(arrowTbl, tableName, prune, cutoffMicros), nil
	}

	n := int(arrowTbl.NumRows())
	uids := extractStringCol(arrowTbl.Column(uidIdxSlice[0]), n)
	rvs := extractInt64Col(arrowTbl.Column(rvIdxSlice[0]), n)
	ops := extractStringCol(arrowTbl.Column(opIdxSlice[0]), n)
	tss := extractTimestampCol(arrowTbl.Column(tsIdxSlice[0]), n)

	type latestState struct {
		rv int64
		op string
	}
	var latest map[string]latestState
	if prune {
		latest = make(map[string]latestState)
		for i := 0; i < n; i++ {
			prev, exists := latest[uids[i]]
			if !exists || rvs[i] > prev.rv || (rvs[i] == prev.rv && ops[i] == batch.OpDeleted) {
				latest[uids[i]] = latestState{rv: rvs[i], op: ops[i]}
			}
		}
	}

	kept := make([]rowKey, 0, n)
	for i := 0; i < n; i++ {
		if prune {
			st := latest[uids[i]]
			isLatestLive := st.op != batch.OpDeleted && rvs[i] == st.rv
			withinRetention := tss[i] >= cutoffMicros
			if !withinRetention && !isLatestLive {
				continue
			}
		}
		kept = append(kept, rowKey{idx: int64(i), uid: uids[i], rv: rvs[i]})
	}

	slices.SortFunc(kept, func(a, b rowKey) int {
		if c := cmp.Compare(a.uid, b.uid); c != 0 {
			return c
		}
		if c := cmp.Compare(a.rv, b.rv); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})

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

func singleRecordSeq(rec arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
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
