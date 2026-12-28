package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/schema"
)

// Daily snapshots make every UTC day of a CDC table self-contained: at 00:00:00Z a
// SNAPSHOT row is written for each object alive at that moment. They are written by
// the compactor, in this order:
//
//  1. CloseDays forbids commits of rows before a day. As it advances the table's
//     main branch, which every streaming commit asserts, no commit can slip through.
//  2. The now immutable rows before that day are reduced to the snapshot.
//  3. CommitSnapshot publishes it, together with a per-cluster marker.
//
// All times are in microseconds since the epoch, stored as decimal properties.
const (
	closedKey      = "icekube.closed-before"
	snapshotPrefix = "icekube.snapshot."
	floorKey       = "icekube.snapshot-floor"
)

// ErrDayClosed is returned for commits of rows belonging to a day that already
// has a snapshot following it. The rows must be encoded again with a current _icekube_ts.
var ErrDayClosed = errors.New("day is closed for writing")

func microsProperty(tbl *table.Table, key string) (int64, bool) {
	raw, ok := tbl.Properties()[key]
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	return n, err == nil
}

// SnapshotDay returns the start of the latest day cluster has a snapshot for. Rows
// from then on fully describe its current state.
func SnapshotDay(tbl *table.Table, cluster string) (int64, bool) {
	return microsProperty(tbl, snapshotPrefix+cluster)
}

// SnapshotFloor returns a time from which on the rows of every cluster fully
// describe its current state, if there is one.
func SnapshotFloor(tbl *table.Table) (int64, bool) {
	return microsProperty(tbl, floorKey)
}

func checkOpen(tbl *table.Table, minTS int64) error {
	if closed, ok := microsProperty(tbl, closedKey); ok && minTS < closed {
		return fmt.Errorf("%w: row at %s, closed before %s", ErrDayClosed,
			time.UnixMicro(minTS).UTC().Format(time.RFC3339), time.UnixMicro(closed).UTC().Format(time.RFC3339))
	}
	return nil
}

// minTimestamp returns the lowest _icekube_ts in records.
func minTimestamp(records ...arrow.RecordBatch) int64 {
	lowest := int64(math.MaxInt64)
	for _, rec := range records {
		for _, i := range rec.Schema().FieldIndices(schema.ColTS) {
			for _, ts := range rec.Column(i).(*array.Timestamp).TimestampValues() {
				lowest = min(lowest, int64(ts))
			}
		}
	}
	return lowest
}

// CloseDays rejects all later commits of rows before day.
func (s *Store) CloseDays(ctx context.Context, ident table.Identifier, day int64) error {
	return s.commitDaily(ctx, ident, closedKey, day, nil, "close")
}

// CommitSnapshot publishes the snapshot of cluster at the start of day, whose rows
// are in files. It does nothing if the cluster has a snapshot for that day already.
func (s *Store) CommitSnapshot(ctx context.Context, ident table.Identifier, cluster string, day int64, files []iceberg.DataFile) error {
	return s.commitDaily(ctx, ident, snapshotPrefix+cluster, day, files, "snapshot")
}

// SetSnapshotFloor records that every cluster has a snapshot for day or later.
func (s *Store) SetSnapshotFloor(ctx context.Context, ident table.Identifier, day int64) error {
	if err := s.commitDaily(ctx, ident, floorKey, day, nil, "snapshot_floor"); err != nil {
		return err
	}
	t := s.turnOf(ident)
	t.mu.Lock()
	t.viewAt = time.Time{}
	t.mu.Unlock()
	return nil
}

var errAlreadySet = errors.New("already set")

// commitDaily appends files and raises the property key to day in one commit.
func (s *Store) commitDaily(ctx context.Context, ident table.Identifier, key string, day int64, files []iceberg.DataFile, operation string) error {
	return s.commitTurn(ctx, ident, func(ctx context.Context) error {
		return s.tryCommitDaily(ctx, ident, key, day, files, operation)
	})
}

func (s *Store) tryCommitDaily(ctx context.Context, ident table.Identifier, key string, day int64, files []iceberg.DataFile, operation string) error {
	check := func(tbl *table.Table) error {
		if cur, ok := microsProperty(tbl, key); ok && cur >= day {
			return errAlreadySet
		}
		return nil
	}
	var lastErr error
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if err := waitToRetry(ctx, attempt); err != nil {
			return err
		}
		loaded, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return fmt.Errorf("load table %v: %w", ident, err)
		}
		// Also set if the previous attempt landed although it reported an error.
		if check(loaded) != nil {
			return nil
		}
		tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), loaded.FS,
			&fencedCatalog{CatalogIO: s.cat, check: check, head: snapshotID(loaded)})
		txn := tbl.NewTransaction()
		props := iceberg.Properties{"icekube.operation": operation}
		if len(files) > 0 {
			err = addNewFiles(ctx, txn, files, props)
		} else {
			err = appendNothing(ctx, tbl, txn, props)
		}
		if err != nil {
			return fmt.Errorf("stage %s for %v: %w", operation, ident, err)
		}
		if err := txn.SetProperties(iceberg.Properties{key: strconv.FormatInt(day, 10)}); err != nil {
			return fmt.Errorf("stage %s for %v: %w", operation, ident, err)
		}
		if _, err = txn.Commit(ctx); err == nil || errors.Is(err, errAlreadySet) {
			return nil
		}
		lastErr = err
	}
	return fmt.Errorf("commit %s for %v failed after %d attempts: %w", operation, ident, s.maxCommitAttempts, lastErr)
}

// appendNothing advances the main branch without adding rows.
func appendNothing(ctx context.Context, tbl *table.Table, txn *table.Transaction, props iceberg.Properties) error {
	sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		return err
	}
	empty, err := array.NewRecordReader(sc, nil)
	if err != nil {
		return err
	}
	defer empty.Release()
	return txn.Append(ctx, empty, props)
}
