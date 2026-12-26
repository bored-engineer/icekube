package compactor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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

// ArchiveTableIdent returns the archive table identifier (<namespace>.<table><suffix>).
func ArchiveTableIdent(sourceIdent table.Identifier, suffix string) table.Identifier {
	out := make(table.Identifier, len(sourceIdent))
	copy(out, sourceIdent)
	if len(out) > 0 {
		out[len(out)-1] = out[len(out)-1] + suffix
	}
	return out
}

// archiveClosedDays writes self-contained daily partitions for every UTC day
// (including days without any events, as long as objects were alive)
// strictly before cutoffDayStart into <namespace>.<table><suffix>.
//
// Each archived day D contains:
//  1. Baseline rows for every object alive at D 00:00:00Z (stamped with
//     __ts = D 00:00:00Z, __op = "ADDED", __synthetic = true), followed by
//  2. All actual events that occurred during [D, D+24h) verbatim.
//
// Commits use day+cluster filtered Overwrite so re-running compaction is idempotent.
func archiveClosedDays(
	ctx context.Context,
	cat catalog.Catalog,
	sourceIdent table.Identifier,
	sourceSchema *iceberg.Schema,
	arrowTbl arrow.Table,
	cluster string,
	cutoffDayStart time.Time,
	suffix string,
	logger *slog.Logger,
) (daysArchived int, rowsArchived int64, err error) {
	sc := arrowTbl.Schema()
	uidIdxSlice := sc.FieldIndices(schema.ColUID)
	rvIdxSlice := sc.FieldIndices(schema.ColRV)
	opIdxSlice := sc.FieldIndices(schema.ColOp)
	tsIdxSlice := sc.FieldIndices(schema.ColTS)
	if len(uidIdxSlice) == 0 || len(rvIdxSlice) == 0 || len(opIdxSlice) == 0 || len(tsIdxSlice) == 0 {
		return 0, 0, nil
	}

	n := int(arrowTbl.NumRows())
	uids := extractStringCol(arrowTbl.Column(uidIdxSlice[0]), n)
	rvs := extractInt64Col(arrowTbl.Column(rvIdxSlice[0]), n)
	ops := extractStringCol(arrowTbl.Column(opIdxSlice[0]), n)
	tss := extractTimestampCol(arrowTbl.Column(tsIdxSlice[0]), n)

	// Group row indices by UTC day start (microseconds truncated to 00:00:00Z).
	const dayMicros = int64(24 * time.Hour / time.Microsecond)
	cutoffDayMicros := cutoffDayStart.UTC().Truncate(24 * time.Hour).UnixMicro()

	rowsByDay := make(map[int64][]int64)
	for i := 0; i < n; i++ {
		dayStart := floorDiv(tss[i], dayMicros) * dayMicros
		if dayStart < cutoffDayMicros {
			rowsByDay[dayStart] = append(rowsByDay[dayStart], int64(i))
		}
	}
	if len(rowsByDay) == 0 {
		return 0, 0, nil
	}

	// Cover every day up to the cutoff, including days without events: they still
	// need a baseline of the objects alive that day.
	firstDay := cutoffDayMicros
	for d := range rowsByDay {
		firstDay = min(firstDay, d)
	}

	archiveIdent := ArchiveTableIdent(sourceIdent, suffix)
	archiveTbl, err := ensureArchiveTable(ctx, cat, archiveIdent, sourceSchema)
	if err != nil {
		return 0, 0, err
	}

	// Determine the latest UTC day already archived for this cluster so we NEVER
	// overwrite a previously archived day with pruned live-table data, while still
	// using older surviving rows to seed liveAtStart for newly closed days.
	lastArchivedDayMicros, hasArchived, err := findLastArchivedDay(ctx, archiveTbl, cluster)
	if err != nil {
		return 0, 0, fmt.Errorf("inspect existing archive days for %v cluster=%q: %w", archiveIdent, cluster, err)
	}

	type liveEntry struct {
		rowIdx int64
		rv     int64
	}
	liveAtStart := make(map[string]liveEntry)

	for dayStartMicros := firstDay; dayStartMicros < cutoffDayMicros; dayStartMicros += dayMicros {
		dayStart := time.UnixMicro(dayStartMicros).UTC()
		dayEnd := dayStart.Add(24 * time.Hour)
		dayRows := rowsByDay[dayStartMicros]

		// Sort intra-day rows by (__rv, __ts) so liveAtStart advances in exact order.
		slices.SortFunc(dayRows, func(a, b int64) int {
			return cmp.Or(
				cmp.Compare(rvs[a], rvs[b]),
				cmp.Compare(tss[a], tss[b]),
				cmp.Compare(a, b),
			)
		})

		// If this day was already archived in a prior run, do NOT overwrite it
		// (its non-live events may already have been pruned from the live table);
		// just advance liveAtStart so subsequent unarchived days get the right baseline.
		if hasArchived && dayStartMicros <= lastArchivedDayMicros {
			for _, idx := range dayRows {
				uid := uids[idx]
				rv := rvs[idx]
				if ops[idx] == batch.OpDeleted {
					delete(liveAtStart, uid)
				} else if prev, exists := liveAtStart[uid]; !exists || rv >= prev.rv {
					liveAtStart[uid] = liveEntry{rowIdx: idx, rv: rv}
				}
			}
			continue
		}

		if len(liveAtStart) == 0 && len(dayRows) == 0 {
			continue
		}

		// Build baseline record batch (objects alive at 00:00:00Z of this day).
		var recs []arrow.RecordBatch
		if len(liveAtStart) > 0 {
			baseKeys := make([]rowKey, 0, len(liveAtStart))
			for uid, ent := range liveAtStart {
				baseKeys = append(baseKeys, rowKey{idx: ent.rowIdx, uid: uid, rv: ent.rv})
			}
			slices.SortFunc(baseKeys, compareRowKeys)
			baseIndices := make([]int64, len(baseKeys))
			for i, k := range baseKeys {
				baseIndices[i] = k.idx
			}
			baseRec, err := takeRecordBatch(ctx, arrowTbl, baseIndices)
			if err != nil {
				return daysArchived, rowsArchived, fmt.Errorf("build baseline batch for day %s: %w", dayStart.Format("2006-01-02"), err)
			}
			// Stamp baseline rows with __ts = dayStart, __op = ADDED, __synthetic = true.
			stampedBase := overrideBaselineMetadata(baseRec, dayStartMicros)
			baseRec.Release()
			recs = append(recs, stampedBase)
		}

		// Build intra-day event record batch (sorted by __uid, __rv).
		if len(dayRows) > 0 {
			dayKeys := make([]rowKey, len(dayRows))
			for i, idx := range dayRows {
				dayKeys[i] = rowKey{idx: idx, uid: uids[idx], rv: rvs[idx], ts: tss[idx]}
			}
			slices.SortFunc(dayKeys, compareRowKeys)
			dayIndices := make([]int64, len(dayKeys))
			for i, k := range dayKeys {
				dayIndices[i] = k.idx
			}
			dayRec, err := takeRecordBatch(ctx, arrowTbl, dayIndices)
			if err != nil {
				for _, r := range recs {
					r.Release()
				}
				return daysArchived, rowsArchived, fmt.Errorf("build day batch for %s: %w", dayStart.Format("2006-01-02"), err)
			}
			recs = append(recs, dayRec)
		}

		var totalDayRows int64
		for _, r := range recs {
			totalDayRows += r.NumRows()
		}

		// Reload archive table and atomically overwrite this (cluster, day) slice.
		archiveTbl, err = cat.LoadTable(ctx, archiveIdent)
		if err != nil {
			for _, r := range recs {
				r.Release()
			}
			return daysArchived, rowsArchived, fmt.Errorf("reload archive table %v: %w", archiveIdent, err)
		}

		rdr, err := array.NewRecordReader(recs[0].Schema(), recs)
		if err != nil {
			for _, r := range recs {
				r.Release()
			}
			return daysArchived, rowsArchived, fmt.Errorf("create archive record reader: %w", err)
		}

		filter := iceberg.NewAnd(
			iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), dayStart.UnixMicro()),
			iceberg.LessThan(iceberg.Reference(schema.ColTS), dayEnd.UnixMicro()),
		)
		if cluster != "" {
			filter = iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster),
				filter,
			)
		}

		txn := archiveTbl.NewTransaction()
		snapProps := iceberg.Properties{
			"icekube.operation": "archive",
			"icekube.cluster":   cluster,
			"icekube.day":       dayStart.Format("2006-01-02"),
		}
		owErr := txn.Overwrite(ctx, rdr, snapProps, table.WithOverwriteFilter(filter))
		rdr.Release()
		for _, r := range recs {
			r.Release()
		}
		if owErr != nil {
			return daysArchived, rowsArchived, fmt.Errorf("stage archive overwrite for %s: %w", dayStart.Format("2006-01-02"), owErr)
		}
		if _, err := txn.Commit(ctx); err != nil {
			return daysArchived, rowsArchived, fmt.Errorf("commit archive overwrite for %s: %w", dayStart.Format("2006-01-02"), err)
		}

		daysArchived++
		rowsArchived += totalDayRows
		logger.Info("archived self-contained day partition",
			"archive_table", archiveIdent,
			"cluster", cluster,
			"day", dayStart.Format("2006-01-02"),
			"baseline_rows", len(liveAtStart),
			"event_rows", len(dayRows),
		)

		// Advance liveAtStart with all events from this day for the next day's baseline.
		for _, idx := range dayRows {
			uid := uids[idx]
			rv := rvs[idx]
			op := ops[idx]
			if op == batch.OpDeleted {
				delete(liveAtStart, uid)
			} else {
				prev, exists := liveAtStart[uid]
				if !exists || rv >= prev.rv {
					liveAtStart[uid] = liveEntry{rowIdx: idx, rv: rv}
				}
			}
		}
	}

	return daysArchived, rowsArchived, nil
}

func ensureArchiveTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier, sourceSchema *iceberg.Schema) (*table.Table, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) {
		spec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{
				SourceIDs: []int{schema.FieldIDTS},
				FieldID:   1000,
				Transform: iceberg.DayTransform{},
				Name:      schema.ColTS + "_day",
			},
			iceberg.PartitionField{
				SourceIDs: []int{schema.FieldIDCluster},
				FieldID:   1001,
				Transform: iceberg.IdentityTransform{},
				Name:      schema.ColCluster,
			},
		)
		tbl, err = cat.CreateTable(ctx, ident, sourceSchema, catalog.WithPartitionSpec(&spec))
		if errors.Is(err, catalog.ErrTableAlreadyExists) {
			tbl, err = cat.LoadTable(ctx, ident)
		}
		if err != nil {
			return nil, fmt.Errorf("create archive table %v: %w", ident, err)
		}
		return tbl, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load archive table %v: %w", ident, err)
	}

	// Keep archive table schema additively aligned with the source table.
	txn := tbl.NewTransaction()
	if err := txn.UpdateSchema(true, false).UnionByNameWith(sourceSchema).Commit(); err != nil {
		return nil, fmt.Errorf("stage archive schema evolution for %v: %w", ident, err)
	}
	return txn.Commit(ctx)
}

// overrideBaselineMetadata returns a new RecordBatch identical to rec except
// __ts = dayStartMicros, __op = "ADDED", and __synthetic = true.
func overrideBaselineMetadata(rec arrow.RecordBatch, dayStartMicros int64) arrow.RecordBatch {
	alloc := memory.DefaultAllocator
	n := int(rec.NumRows())
	sc := rec.Schema()

	cols := make([]arrow.Array, rec.NumCols())
	for c := 0; c < int(rec.NumCols()); c++ {
		switch sc.Field(c).Name {
		case schema.ColTS:
			tb := array.NewTimestampBuilder(alloc, sc.Field(c).Type.(*arrow.TimestampType))
			for i := 0; i < n; i++ {
				tb.Append(arrow.Timestamp(dayStartMicros))
			}
			cols[c] = tb.NewArray()
			tb.Release()
		case schema.ColOp:
			sb := array.NewStringBuilder(alloc)
			for i := 0; i < n; i++ {
				sb.Append(batch.OpAdded)
			}
			cols[c] = sb.NewArray()
			sb.Release()
		case schema.ColSynthetic:
			bb := array.NewBooleanBuilder(alloc)
			for i := 0; i < n; i++ {
				bb.Append(true)
			}
			cols[c] = bb.NewArray()
			bb.Release()
		default:
			col := rec.Column(c)
			col.Retain()
			cols[c] = col
		}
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

func findLastArchivedDay(ctx context.Context, archiveTbl *table.Table, cluster string) (int64, bool, error) {
	if archiveTbl.CurrentSnapshot() == nil {
		return 0, false, nil
	}
	scanOpts := []table.ScanOption{table.WithSelectedFields(schema.ColTS)}
	if cluster != "" {
		scanOpts = append(scanOpts, table.WithRowFilter(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)))
	}
	arrowTbl, err := archiveTbl.Scan(scanOpts...).ToArrowTable(ctx)
	if err != nil {
		return 0, false, err
	}
	defer arrowTbl.Release()

	if arrowTbl.NumRows() == 0 {
		return 0, false, nil
	}
	const dayMicros = int64(24 * time.Hour / time.Microsecond)
	tsIdx := arrowTbl.Schema().FieldIndices(schema.ColTS)[0]
	var maxDay int64
	found := false
	for _, ch := range arrowTbl.Column(tsIdx).Data().Chunks() {
		a := ch.(*array.Timestamp)
		for i := 0; i < a.Len(); i++ {
			d := floorDiv(int64(a.Value(i)), dayMicros) * dayMicros
			if !found || d > maxDay {
				maxDay = d
				found = true
			}
		}
	}
	return maxDay, found, nil
}
