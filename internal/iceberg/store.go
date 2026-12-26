package icebergstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	_ "github.com/apache/iceberg-go/catalog/rest"
	_ "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/table"
	_ "modernc.org/sqlite"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/schema"
)

const (
	CheckpointPrefix = "icekube.checkpoint."
	maxCommitRetries = 5
)

// ErrFenced is returned when another worker pod has already advanced the
// checkpoint for a cluster during a rebalance overlap.
var ErrFenced = errors.New("cluster checkpoint advanced by another owner")

// Checkpoint is the per-cluster sync cursor stored atomically in Iceberg table properties.
type Checkpoint struct {
	RV        string    `json:"rv"`
	Owner     string    `json:"owner"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CheckpointKey returns the Iceberg table property key for a cluster's checkpoint.
func CheckpointKey(cluster string) string {
	return CheckpointPrefix + cluster
}

// Store manages Apache Iceberg table lifecycle, additive schema evolution,
// atomic data appends, and per-cluster checkpoint properties.
type Store struct {
	cat catalog.Catalog
}

// Load opens an Iceberg catalog using iceberg-go's catalog registry (REST, SQL, etc.).
func Load(ctx context.Context, name string, props map[string]string) (*Store, error) {
	p := make(iceberg.Properties, len(props))
	for k, v := range props {
		p[k] = v
	}
	cat, err := catalog.Load(ctx, name, p)
	if err != nil {
		return nil, fmt.Errorf("load iceberg catalog %q: %w", name, err)
	}
	return &Store{cat: cat}, nil
}

// NewStore wraps an existing catalog.Catalog (useful for tests).
func NewStore(cat catalog.Catalog) *Store {
	return &Store{cat: cat}
}

// Catalog returns the underlying Iceberg catalog.
func (s *Store) Catalog() catalog.Catalog {
	return s.cat
}

// EnsureTable creates the Iceberg table if missing, or evolves its schema
// additively via UnionByNameWith if candidateSchema introduces new fields.
func (s *Store) EnsureTable(ctx context.Context, ident table.Identifier, candidateSchema *iceberg.Schema, partitionByDay bool) (*table.Table, error) {
	if len(ident) >= 2 {
		ns := ident[:len(ident)-1]
		if err := s.cat.CreateNamespace(ctx, ns, nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
			return nil, fmt.Errorf("ensure namespace %v: %w", ns, err)
		}
	}

	tbl, err := s.cat.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) {
		spec := buildPartitionSpec(partitionByDay)
		tbl, err = s.cat.CreateTable(ctx, ident, candidateSchema, catalog.WithPartitionSpec(&spec))
		if errors.Is(err, catalog.ErrTableAlreadyExists) {
			tbl, err = s.cat.LoadTable(ctx, ident)
		}
		if err != nil {
			return nil, fmt.Errorf("create table %v: %w", ident, err)
		}
		return tbl, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load table %v: %w", ident, err)
	}

	// Evolve schema additively if candidateSchema has new fields, retrying OCC conflicts
	// when multiple clusters start up concurrently.
	var lastErr error
	for attempt := 0; attempt < maxCommitRetries; attempt++ {
		if attempt > 0 {
			tbl, err = s.cat.LoadTable(ctx, ident)
			if err != nil {
				return nil, fmt.Errorf("reload table %v for schema evolution: %w", ident, err)
			}
		}
		txn := tbl.NewTransaction()
		if err := txn.UpdateSchema(true, false).UnionByNameWith(candidateSchema).Commit(); err != nil {
			return nil, fmt.Errorf("stage schema evolution for %v: %w", ident, err)
		}
		updated, err := txn.Commit(ctx)
		if err == nil {
			return updated, nil
		}
		lastErr = err
		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		jitter := time.Duration(rand.IntN(100)) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff + jitter):
		}
	}
	return nil, fmt.Errorf("commit schema evolution for %v after %d attempts: %w", ident, maxCommitRetries, lastErr)
}

func buildPartitionSpec(partitionByDay bool) iceberg.PartitionSpec {
	fields := []iceberg.PartitionField{
		{
			SourceIDs: []int{schema.FieldIDCluster},
			FieldID:   1000,
			Transform: iceberg.IdentityTransform{},
			Name:      schema.ColCluster,
		},
	}
	if partitionByDay {
		fields = append(fields, iceberg.PartitionField{
			SourceIDs: []int{schema.FieldIDTS},
			FieldID:   1001,
			Transform: iceberg.DayTransform{},
			Name:      schema.ColTS + "_day",
		})
	}
	return iceberg.NewPartitionSpec(fields...)
}

// ReadCheckpoint reads and decodes the per-cluster checkpoint from table properties.
// Returns (nil, nil) if no checkpoint exists yet for this cluster.
func ReadCheckpoint(tbl *table.Table, cluster string) (*Checkpoint, error) {
	raw, ok := tbl.Properties()[CheckpointKey(cluster)]
	if !ok || raw == "" {
		return nil, nil
	}
	var cp Checkpoint
	if err := json.Unmarshal([]byte(raw), &cp); err != nil {
		return nil, fmt.Errorf("unmarshal checkpoint for %q: %w", cluster, err)
	}
	return &cp, nil
}

// AppendWithCheckpoint atomically appends an Arrow RecordBatch (or nil for a
// metadata-only bookmark update) and updates icekube.checkpoint.<cluster> in
// the same Iceberg transaction, retrying OCC conflicts with backoff and fencing.
func (s *Store) AppendWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	records []arrow.RecordBatch,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = time.Now().UTC()
	}
	cpBytes, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("marshal checkpoint: %w", err)
	}
	props := iceberg.Properties{
		CheckpointKey(cluster): string(cpBytes),
	}

	var lastErr error
	for attempt := 0; attempt < maxCommitRetries; attempt++ {
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return nil, fmt.Errorf("load table %v: %w", ident, err)
		}

		curCP, err := ReadCheckpoint(tbl, cluster)
		if err != nil {
			return nil, err
		}
		if isFenced(curCP, expectedPrev, next.Owner) {
			return nil, fmt.Errorf("%w: cluster=%s current_owner=%s current_rv=%s",
				ErrFenced, cluster, curCP.Owner, curCP.RV)
		}

		txn := tbl.NewTransaction()
		if len(records) > 0 {
			rdr, err := array.NewRecordReader(records[0].Schema(), records)
			if err != nil {
				return nil, fmt.Errorf("create record reader: %w", err)
			}
			snapProps := iceberg.Properties{
				"icekube.cluster": cluster,
				"icekube.rv":      next.RV,
			}
			appendErr := txn.Append(ctx, rdr, snapProps)
			rdr.Release()
			if appendErr != nil {
				return nil, fmt.Errorf("stage append for %v: %w", ident, appendErr)
			}
		}

		if err := txn.SetProperties(props); err != nil {
			return nil, fmt.Errorf("stage checkpoint property: %w", err)
		}

		committed, err := txn.Commit(ctx)
		if err == nil {
			return committed, nil
		}
		lastErr = err

		// Backoff with jitter before retrying OCC conflict.
		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		jitter := time.Duration(rand.IntN(100)) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff + jitter):
		}
	}
	return nil, fmt.Errorf("commit failed after %d attempts: %w", maxCommitRetries, lastErr)
}

func isFenced(cur, expected *Checkpoint, selfOwner string) bool {
	if cur == nil || cur.Owner == "" || cur.Owner == selfOwner {
		return false
	}
	if expected == nil {
		// Another owner already initialized the checkpoint while we were cold-starting.
		return true
	}
	curRV, expRV := batch.ParseRV(cur.RV), batch.ParseRV(expected.RV)
	if curRV > 0 && expRV > 0 {
		return curRV > expRV
	}
	return cur.RV != expected.RV
}

// ScanLiveUIDs projects only (__uid, __rv, __op) for the given cluster from
// the Iceberg table and returns a map of currently-live UID -> latest __rv
// (excluding UIDs whose latest event is DELETED). Used during 410 Gone resync
// to compute minimal diffs and synthesize DELETED tombstones for offline deletes.
func (s *Store) ScanLiveUIDs(ctx context.Context, ident table.Identifier, cluster string) (map[string]int64, error) {
	tbl, err := s.cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("load table %v for live UID scan: %w", ident, err)
	}
	if tbl.CurrentSnapshot() == nil {
		return map[string]int64{}, nil
	}

	scan := tbl.Scan(
		table.WithRowFilter(iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)),
		table.WithSelectedFields(schema.ColUID, schema.ColRV, schema.ColOp),
	)
	arrowTbl, err := scan.ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan live UIDs for %v cluster=%s: %w", ident, cluster, err)
	}
	defer arrowTbl.Release()

	type state struct {
		rv int64
		op string
	}
	latest := make(map[string]state)

	uidIdx := arrowTbl.Schema().FieldIndices(schema.ColUID)[0]
	rvIdx := arrowTbl.Schema().FieldIndices(schema.ColRV)[0]
	opIdx := arrowTbl.Schema().FieldIndices(schema.ColOp)[0]

	uidChunks := arrowTbl.Column(uidIdx).Data().Chunks()
	rvChunks := arrowTbl.Column(rvIdx).Data().Chunks()
	opChunks := arrowTbl.Column(opIdx).Data().Chunks()

	for c := range uidChunks {
		uidArr := uidChunks[c].(*array.String)
		rvArr := rvChunks[c].(*array.Int64)
		opArr := opChunks[c].(*array.String)
		for row := 0; row < uidArr.Len(); row++ {
			uid := uidArr.Value(row)
			rv := rvArr.Value(row)
			op := opArr.Value(row)
			prev, exists := latest[uid]
			if !exists || rv > prev.rv || (rv == prev.rv && op == batch.OpDeleted) {
				latest[uid] = state{rv: rv, op: op}
			}
		}
	}

	live := make(map[string]int64, len(latest))
	for uid, st := range latest {
		if st.op != batch.OpDeleted {
			live[uid] = st.rv
		}
	}
	return live, nil
}

// UpsertWithCheckpoint atomically commits a micro-batch into a mode=upsert table
// using Iceberg V2 RowDelta: dataRecords (ADDED/MODIFIED rows) as new DataFiles
// and deleteUIDs (MODIFIED/DELETED keys) as Equality Delete files on (__cluster, __uid),
// alongside updating icekube.checkpoint.<cluster> in the same transaction.
func (s *Store) UpsertWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	dataRecords []arrow.RecordBatch,
	deleteUIDs []string,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = time.Now().UTC()
	}
	cpBytes, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("marshal checkpoint: %w", err)
	}
	props := iceberg.Properties{
		CheckpointKey(cluster): string(cpBytes),
	}

	var lastErr error
	for attempt := 0; attempt < maxCommitRetries; attempt++ {
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return nil, fmt.Errorf("load table %v: %w", ident, err)
		}
		curCP, err := ReadCheckpoint(tbl, cluster)
		if err != nil {
			return nil, err
		}
		if isFenced(curCP, expectedPrev, next.Owner) {
			return nil, fmt.Errorf("%w: cluster=%s current_owner=%s current_rv=%s",
				ErrFenced, cluster, curCP.Owner, curCP.RV)
		}

		txn := tbl.NewTransaction()
		snapProps := iceberg.Properties{
			"icekube.cluster": cluster,
			"icekube.rv":      next.RV,
			"icekube.mode":    "upsert",
		}

		var dataFiles []iceberg.DataFile
		if len(dataRecords) > 0 {
			seq := retainRecordsSeq(dataRecords)
			for df, writeErr := range table.WriteRecords(ctx, tbl, dataRecords[0].Schema(), seq) {
				if writeErr != nil {
					return nil, fmt.Errorf("write upsert data files for %v: %w", ident, writeErr)
				}
				dataFiles = append(dataFiles, df)
			}
		}

		var eqDeleteFiles []iceberg.DataFile
		if len(deleteUIDs) > 0 {
			eqRec := buildEqualityDeleteRecord(cluster, deleteUIDs)
			eqSeq := func(yield func(arrow.RecordBatch, error) bool) {
				yield(eqRec, nil)
			}
			eqDeleteFiles, err = txn.WriteEqualityDeletes(ctx, []int{schema.FieldIDCluster, schema.FieldIDUID}, eqSeq)
			if err != nil {
				return nil, fmt.Errorf("write equality deletes for %v: %w", ident, err)
			}
		}

		if len(dataFiles) > 0 || len(eqDeleteFiles) > 0 {
			rd := txn.NewRowDelta(snapProps)
			if len(dataFiles) > 0 {
				rd.AddRows(dataFiles...)
			}
			if len(eqDeleteFiles) > 0 {
				rd.AddDeletes(eqDeleteFiles...)
			}
			if err := rd.Commit(ctx); err != nil {
				return nil, fmt.Errorf("stage RowDelta for %v: %w", ident, err)
			}
		}

		if err := txn.SetProperties(props); err != nil {
			return nil, fmt.Errorf("stage checkpoint property: %w", err)
		}

		committed, err := txn.Commit(ctx)
		if err == nil {
			return committed, nil
		}
		lastErr = err

		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		jitter := time.Duration(rand.IntN(100)) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff + jitter):
		}
	}
	return nil, fmt.Errorf("upsert commit failed after %d attempts: %w", maxCommitRetries, lastErr)
}

// OverwriteClusterWithCheckpoint atomically replaces all data and delete files
// for __cluster == cluster in a mode=upsert table (used for cold start and 410 Gone).
func (s *Store) OverwriteClusterWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	records []arrow.RecordBatch,
	expectedPrev *Checkpoint,
	next Checkpoint,
) (*table.Table, error) {
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = time.Now().UTC()
	}
	cpBytes, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("marshal checkpoint: %w", err)
	}
	props := iceberg.Properties{
		CheckpointKey(cluster): string(cpBytes),
	}

	filter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)

	var lastErr error
	for attempt := 0; attempt < maxCommitRetries; attempt++ {
		tbl, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return nil, fmt.Errorf("load table %v: %w", ident, err)
		}
		curCP, err := ReadCheckpoint(tbl, cluster)
		if err != nil {
			return nil, err
		}
		if isFenced(curCP, expectedPrev, next.Owner) {
			return nil, fmt.Errorf("%w: cluster=%s current_owner=%s current_rv=%s",
				ErrFenced, cluster, curCP.Owner, curCP.RV)
		}

		txn := tbl.NewTransaction()
		snapProps := iceberg.Properties{
			"icekube.cluster": cluster,
			"icekube.rv":      next.RV,
			"icekube.mode":    "upsert",
		}

		if len(records) > 0 {
			rdr, err := array.NewRecordReader(records[0].Schema(), records)
			if err != nil {
				return nil, fmt.Errorf("create overwrite record reader: %w", err)
			}
			owErr := txn.Overwrite(ctx, rdr, snapProps, table.WithOverwriteFilter(filter))
			rdr.Release()
			if owErr != nil {
				return nil, fmt.Errorf("stage cluster overwrite for %v: %w", ident, owErr)
			}
		} else if tbl.CurrentSnapshot() != nil {
			if err := txn.Delete(ctx, filter, snapProps); err != nil {
				return nil, fmt.Errorf("stage cluster delete for %v: %w", ident, err)
			}
		}

		if err := txn.SetProperties(props); err != nil {
			return nil, fmt.Errorf("stage checkpoint property: %w", err)
		}

		committed, err := txn.Commit(ctx)
		if err == nil {
			return committed, nil
		}
		lastErr = err

		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		jitter := time.Duration(rand.IntN(100)) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff + jitter):
		}
	}
	return nil, fmt.Errorf("overwrite commit failed after %d attempts: %w", maxCommitRetries, lastErr)
}

// DeleteCluster atomically deletes all rows for __cluster == cluster from a
// mode=upsert table (used when a cluster is removed from kubeconfig).
func (s *Store) DeleteCluster(ctx context.Context, ident table.Identifier, cluster string) error {
	tbl, err := s.cat.LoadTable(ctx, ident)
	if err != nil {
		return err
	}
	if tbl.CurrentSnapshot() == nil {
		return nil
	}
	txn := tbl.NewTransaction()
	filter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
	if err := txn.Delete(ctx, filter, iceberg.Properties{"icekube.cluster": cluster, "icekube.operation": "cluster_removed"}); err != nil {
		return fmt.Errorf("stage cluster delete for %v: %w", ident, err)
	}
	_ = txn.RemoveProperties([]string{CheckpointKey(cluster)})
	_, err = txn.Commit(ctx)
	return err
}

func retainRecordsSeq(records []arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for _, rec := range records {
			// WriteRecords releases each record it consumes; Retain so caller retains ownership.
			rec.Retain()
			if !yield(rec, nil) {
				return
			}
		}
	}
}

func buildEqualityDeleteRecord(cluster string, uids []string) arrow.RecordBatch {
	alloc := memory.DefaultAllocator
	eqSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     schema.ColCluster,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprintf("%d", schema.FieldIDCluster)}),
		},
		{
			Name:     schema.ColUID,
			Type:     arrow.BinaryTypes.String,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprintf("%d", schema.FieldIDUID)}),
		},
	}, nil)

	rb := array.NewRecordBuilder(alloc, eqSchema)
	defer rb.Release()
	cb := rb.Field(0).(*array.StringBuilder)
	ub := rb.Field(1).(*array.StringBuilder)
	for _, uid := range uids {
		cb.Append(cluster)
		ub.Append(uid)
	}
	return rb.NewRecordBatch()
}
