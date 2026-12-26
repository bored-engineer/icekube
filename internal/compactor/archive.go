package compactor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/batch"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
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
	state archiveState,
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
	archiveIdent := ArchiveTableIdent(sourceIdent, suffix)
	clusterFilter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
	if len(rowsByDay) == 0 {
		// Even an open day can contain an event older than a pruned delete.
		tbl, err := cat.LoadTable(ctx, archiveIdent)
		if errors.Is(err, catalog.ErrNoSuchTable) {
			return 0, 0, nil
		}
		if err != nil {
			return 0, 0, err
		}
		if err := CheckArchive(tbl, strings.Join(sourceIdent, ".")); err != nil {
			return 0, 0, err
		}
		return 0, 0, state.loadPriorDeletes(ctx, tbl, clusterFilter, arrowTbl, tss, cutoffDayMicros)
	}

	// Cover every day up to the cutoff, including days without events: they still
	// need a baseline of the objects alive that day.
	firstDay := cutoffDayMicros
	for d := range rowsByDay {
		firstDay = min(firstDay, d)
	}

	archiveTbl, err := ensureArchiveTable(ctx, cat, archiveIdent, sourceSchema, strings.Join(sourceIdent, "."))
	if err != nil {
		return 0, 0, err
	}

	// Replay one day at a time so a late event can also correct the baselines
	// of days already archived. Reconcile every day independently: a failed run
	// can resume safely even if only some baselines were repaired.
	if cluster == "" {
		return 0, 0, fmt.Errorf("daily archival requires a cluster checkpoint")
	}
	// The previous cutoff's retained live rows seed the next baseline. A
	// changed fingerprint means a late write or an interrupted prune, so
	// rebuild from archived history instead of trusting the surviving rows.
	key := "icekube.archive.cutoff." + cluster
	previous, digest, _ := strings.Cut(archiveTbl.Properties()[key], "/")
	through, parseErr := strconv.ParseInt(previous, 10, 64)
	var carry arrow.RecordBatch
	incremental := false
	if parseErr == nil && through <= cutoffDayMicros && through%dayMicros == 0 {
		prior, seed := archiveSeed(arrowTbl, tss, through)
		if seed != nil && seed.digest() == digest {
			maps.Copy(state, seed)
			if err := state.loadPriorDeletes(ctx, archiveTbl, clusterFilter, arrowTbl, tss, through); err != nil {
				return 0, 0, err
			}
			incremental = true
			firstDay = through
			if len(prior) > 0 {
				carry, err = takeRecordBatch(ctx, arrowTbl, prior)
				if err != nil {
					return 0, 0, err
				}
			}
		}
	}
	if !incremental && archiveTbl.CurrentSnapshot() != nil {
		tasks, e := archiveTbl.Scan(table.WithRowFilter(clusterFilter)).PlanFiles(ctx)
		if e != nil {
			return 0, 0, e
		}
		for _, task := range tasks {
			day, ok := task.File.Partition()[1000].(iceberg.Date)
			if !ok {
				return 0, 0, fmt.Errorf("unexpected archive day partition %v", task.File.Partition())
			}
			firstDay = min(firstDay, int64(day)*dayMicros)
		}
	}
	defer func() {
		if carry != nil {
			carry.Release()
		}
	}()
	for day := firstDay; day < cutoffDayMicros; day += dayMicros {
		if err := ctx.Err(); err != nil {
			return daysArchived, rowsArchived, err
		}
		filter := iceberg.NewAnd(clusterFilter, iceberg.NewAnd(iceberg.GreaterThanEqual(iceberg.Reference(schema.ColTS), day), iceberg.LessThan(iceberg.Reference(schema.ColTS), day+dayMicros)))
		next, updated, written, e := reconcileDay(ctx, archiveTbl, filter, cluster, day, carry, arrowTbl, rowsByDay[day], state)
		if e != nil {
			return daysArchived, rowsArchived, fmt.Errorf("archive day %s: %w", time.UnixMicro(day).UTC(), e)
		}
		if carry != nil {
			carry.Release()
		}
		carry = next
		if updated != nil {
			archiveTbl = updated
			daysArchived++
			rowsArchived += written
			logger.Info("reconciled archive day", "table", archiveIdent, "cluster", cluster, "day", time.UnixMicro(day).UTC(), "rows", written)
		}
	}
	// A marker is safe to publish before pruning: if the source rewrite
	// fails, extra unpruned rows invalidate it on the next run.
	marker := fmt.Sprintf("%d/%s", cutoffDayMicros, state.digest())
	if archiveTbl.Properties()[key] != marker {
		txn := archiveTbl.NewTransaction()
		if err := txn.SetProperties(iceberg.Properties{key: marker}); err != nil {
			return daysArchived, rowsArchived, err
		}
		if _, err := txn.Commit(ctx); err != nil {
			return daysArchived, rowsArchived, err
		}
	}
	return daysArchived, rowsArchived, nil
}

// archiveState tracks original event ordering across day boundaries.
// Synthetic midnight baselines must never replace the original timestamps.
type archiveState map[string]eventKey

func (s archiveState) advance(k eventKey) bool {
	prev, ok := s[k.uid]
	if ok && !icebergstore.Supersedes(k.rv, k.ts, k.op, prev.rv, prev.ts, prev.op) {
		return false
	}
	// The Arrow batch backing these strings is released after each day.
	k.uid = strings.Clone(k.uid)
	k.op = strings.Clone(k.op)
	s[k.uid] = k
	return true
}

func (s archiveState) digest() string {
	h := sha256.New()
	for _, uid := range slices.Sorted(maps.Keys(s)) {
		k := s[uid]
		if k.op != batch.OpDeleted {
			fmt.Fprintf(h, "%q/%d/%d/%q\n", uid, k.rv, k.ts, k.op)
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// Only a single surviving live row per UID can seed an incremental run.
func archiveSeed(tbl arrow.Table, tss []int64, cutoff int64) ([]int64, archiveState) {
	col := func(name string) *arrow.Column { return tbl.Column(tbl.Schema().FieldIndices(name)[0]) }
	uids := extractStringCol(col(schema.ColUID), len(tss))
	rvs := extractInt64Col(col(schema.ColRV), len(tss))
	ops := extractStringCol(col(schema.ColOp), len(tss))
	state := make(archiveState)
	var rows []int64
	for i, ts := range tss {
		if ts >= cutoff {
			continue
		}
		if _, ok := state[uids[i]]; ok || ops[i] == batch.OpDeleted {
			return nil, nil
		}
		state.advance(eventKey{uid: uids[i], rv: rvs[i], ts: ts, op: ops[i]})
		rows = append(rows, int64(i))
	}
	slices.SortFunc(rows, func(a, b int64) int { return strings.Compare(uids[a], uids[b]) })
	return rows, state
}

// An unseen UID in the live table might have been deleted in an
// earlier archive. Read only the ordering columns of matching tombstones.
func (s archiveState) loadPriorDeletes(ctx context.Context, tbl *table.Table, cluster iceberg.BooleanExpression, live arrow.Table, tss []int64, through int64) error {
	uids := extractStringCol(live.Column(live.Schema().FieldIndices(schema.ColUID)[0]), len(tss))
	missing := map[string]bool{}
	for i, ts := range tss {
		if ts >= through {
			if _, ok := s[uids[i]]; !ok {
				missing[uids[i]] = true
			}
		}
	}
	if len(missing) == 0 || tbl.CurrentSnapshot() == nil {
		return nil
	}
	filter := iceberg.NewAnd(cluster, iceberg.LessThan(iceberg.Reference(schema.ColTS), through), iceberg.EqualTo(iceberg.Reference(schema.ColOp), batch.OpDeleted), iceberg.IsIn(iceberg.Reference(schema.ColUID), slices.Collect(maps.Keys(missing))...))
	sc, records, err := tbl.Scan(table.WithRowFilter(filter), table.WithSelectedFields(schema.ColUID, schema.ColRV, schema.ColTS, schema.ColSynthetic)).ToArrowRecords(ctx)
	if err != nil {
		return err
	}
	for rec, err := range records {
		if err != nil {
			return err
		}
		ids := rec.Column(sc.FieldIndices(schema.ColUID)[0]).(*array.String)
		rv := rec.Column(sc.FieldIndices(schema.ColRV)[0]).(*array.Int64)
		ts := rec.Column(sc.FieldIndices(schema.ColTS)[0]).(*array.Timestamp)
		syn := rec.Column(sc.FieldIndices(schema.ColSynthetic)[0]).(*array.Boolean)
		for i := 0; i < ids.Len(); i++ {
			s.advance(eventKey{uid: ids.Value(i), rv: rv.Value(i), ts: int64(ts.Value(i)), op: batch.OpDeleted, synthetic: syn.Value(i)})
		}
		rec.Release()
	}
	return nil
}

type eventKey struct {
	uid       string
	rv, ts    int64
	op        string
	synthetic bool
}

func reconcileDay(ctx context.Context, tbl *table.Table, filter iceberg.BooleanExpression, cluster string, day int64, carry arrow.RecordBatch, live arrow.Table, indices []int64, state archiveState) (arrow.RecordBatch, *table.Table, int64, error) {
	sc := live.Schema()
	var records []arrow.RecordBatch
	defer func() {
		for _, rec := range records {
			rec.Release()
		}
	}()
	var baseEnd, oldEnd int64
	if carry != nil {
		records = append(records, overrideBaselineMetadata(carry, day))
		baseEnd = carry.NumRows()
	}
	oldEnd = baseEnd
	if tbl.CurrentSnapshot() != nil {
		old, err := tbl.Scan(table.WithRowFilter(filter)).ToArrowTable(ctx)
		if err != nil {
			return nil, nil, 0, err
		}
		defer old.Release()
		if old.NumRows() > 0 {
			rd := array.NewTableReader(old, -1)
			defer rd.Release()
			for rd.Next() {
				rec := rd.RecordBatch()
				if !rec.Schema().Equal(sc) {
					return nil, nil, 0, fmt.Errorf("archive and source schemas differ")
				}
				rec.Retain()
				records = append(records, rec)
				oldEnd += rec.NumRows()
			}
			if err := rd.Err(); err != nil {
				return nil, nil, 0, err
			}
		}
	}
	if len(indices) > 0 {
		recs, err := takeRecordBatches(ctx, live, indices)
		if err != nil {
			return nil, nil, 0, err
		}
		records = append(records, recs...)
	}
	if len(records) == 0 {
		return nil, nil, 0, nil
	}
	combined := array.NewTableFromRecords(sc, records)
	defer combined.Release()
	n := int(combined.NumRows())
	col := func(name string) *arrow.Column { return combined.Column(sc.FieldIndices(name)[0]) }
	uids := extractStringCol(col(schema.ColUID), n)
	rvs := extractInt64Col(col(schema.ColRV), n)
	ops := extractStringCol(col(schema.ColOp), n)
	tss := extractTimestampCol(col(schema.ColTS), n)
	synthetic := make([]bool, 0, n)
	for _, ch := range col(schema.ColSynthetic).Data().Chunks() {
		a := ch.(*array.Boolean)
		for i := 0; i < a.Len(); i++ {
			synthetic = append(synthetic, a.Value(i))
		}
	}
	var oldBase []int64
	existing := map[eventKey]int{}
	latest := map[string]int64{}
	var keep []int64
	changed := false
	for i := int64(0); i < combined.NumRows(); i++ {
		k := eventKey{uids[i], rvs[i], tss[i], ops[i], synthetic[i]}
		switch {
		case i < baseEnd: // baseline from the preceding day, already sorted by UID
		case i < oldEnd:
			if k.ts == day && k.synthetic && k.op == batch.OpAdded {
				oldBase = append(oldBase, i)
				continue
			}
			existing[k]++
		default:
			if existing[k] > 0 {
				existing[k]--
				continue
			}
			changed = true
		}
		keep = append(keep, i)
		if i < baseEnd || state.advance(k) {
			latest[k.uid] = i
		}
	}
	var updated *table.Table
	var written int64
	// Compare complete baseline rows. Two different opaque versions both
	// have RV zero and are stamped with the same midnight timestamp.
	if int64(len(oldBase)) != baseEnd {
		changed = true
	} else if !changed && baseEnd > 0 {
		slices.SortFunc(oldBase, func(a, b int64) int { return strings.Compare(uids[a], uids[b]) })
		prior, err := takeRecordBatch(ctx, combined, oldBase)
		if err != nil {
			return nil, nil, 0, err
		}
		changed = !array.RecordEqual(prior, records[0])
		prior.Release()
	}
	if changed {
		txn := tbl.NewTransaction()
		props := iceberg.Properties{"icekube.operation": "archive", "icekube.cluster": cluster, "icekube.day": time.UnixMicro(day).UTC().Format("2006-01-02")}
		if len(keep) == 0 {
			if err := txn.Delete(ctx, filter, props); err != nil {
				return nil, nil, 0, err
			}
		} else {
			recs, err := takeRecordBatches(ctx, combined, keep)
			if err != nil {
				return nil, nil, 0, err
			}
			defer func() {
				for _, rec := range recs {
					rec.Release()
				}
			}()
			rd, err := array.NewRecordReader(sc, recs)
			if err != nil {
				return nil, nil, 0, err
			}
			defer rd.Release()
			if err := txn.Overwrite(ctx, rd, props, table.WithOverwriteFilter(filter)); err != nil {
				return nil, nil, 0, err
			}
			written = int64(len(keep))
		}
		var err error
		updated, err = txn.Commit(ctx)
		if err != nil {
			return nil, nil, 0, err
		}
	}
	var alive []int64
	for _, uid := range slices.Sorted(maps.Keys(latest)) {
		if idx := latest[uid]; ops[idx] != batch.OpDeleted {
			alive = append(alive, idx)
		}
	}
	if len(alive) == 0 {
		return nil, updated, written, nil
	}
	next, err := takeRecordBatch(ctx, combined, alive)
	return next, updated, written, err
}

func CheckArchive(tbl *table.Table, source string) error {
	if tbl.Properties()["icekube.archive.source"] != source {
		return fmt.Errorf("refusing to write %v: expected icekube.archive.source=%s", tbl.Identifier(), source)
	}
	return nil
}

func ensureArchiveTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier, sourceSchema *iceberg.Schema, source string) (*table.Table, error) {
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
		tbl, err = cat.CreateTable(ctx, ident, sourceSchema, catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"icekube.archive.source": source}))
		if err == nil {
			return tbl, nil
		}
		if errors.Is(err, catalog.ErrTableAlreadyExists) {
			tbl, err = cat.LoadTable(ctx, ident)
		}
		if err != nil {
			return nil, fmt.Errorf("create archive table %v: %w", ident, err)
		}

	}
	if err != nil {
		return nil, fmt.Errorf("load archive table %v: %w", ident, err)
	}

	if err := CheckArchive(tbl, source); err != nil {
		return nil, err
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

// deleteMarkers copies the original ordering key so replay deduplicates the
// marker against the complete event already stored in the archive.
func deleteMarkers(sc *arrow.Schema, cluster string, deletes archiveState) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for _, uid := range slices.Sorted(maps.Keys(deletes)) {
		k := deletes[uid]
		for i, field := range sc.Fields() {
			switch field.Name {
			case schema.ColCluster:
				b.Field(i).(*array.StringBuilder).Append(cluster)
			case schema.ColUID:
				b.Field(i).(*array.StringBuilder).Append(uid)
			case schema.ColOp:
				b.Field(i).(*array.StringBuilder).Append(batch.OpDeleted)
			case schema.ColRV:
				b.Field(i).(*array.Int64Builder).Append(k.rv)
			case schema.ColTS:
				b.Field(i).(*array.TimestampBuilder).Append(arrow.Timestamp(k.ts))
			case schema.ColSynthetic:
				b.Field(i).(*array.BooleanBuilder).Append(k.synthetic)
			default:
				b.Field(i).AppendNull()
			}
		}
	}
	return b.NewRecordBatch()
}
