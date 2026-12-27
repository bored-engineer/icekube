package icebergstore

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/schema"
)

// Stage holds only the descriptors of immutable, uncommitted Parquet
// files. No part of the new list is visible until Commit publishes the cursor.
type Stage struct {
	store     *Store
	tbl       *table.Table
	files     []iceberg.DataFile
	deletes   []iceberg.DataFile // equality deletes
	minTS     int64
	attempted bool
}

func (s *Store) NewStage(ctx context.Context, ident table.Identifier) (*Stage, error) {
	tbl, err := s.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	return &Stage{store: s, tbl: tbl, minTS: math.MaxInt64}, nil
}

func (s *Stage) Write(ctx context.Context, rec arrow.RecordBatch) error {
	return s.store.limited(ctx, fmt.Sprintf("upload to %v", s.tbl.Identifier()), func(ctx context.Context) error {
		return s.write(ctx, rec)
	})
}

func (s *Stage) write(ctx context.Context, rec arrow.RecordBatch) error {
	s.minTS = min(s.minTS, minTimestamp(rec))
	for df, err := range table.WriteRecords(ctx, s.tbl, rec.Schema(), retainRecordsSeq([]arrow.RecordBatch{rec})) {
		if err != nil {
			return fmt.Errorf("stage rows for %v: %w", s.tbl.Identifier(), err)
		}
		s.files = append(s.files, df)
	}
	return nil
}

// writeDeletes stages the removal of all committed rows with these UIDs.
func (s *Stage) writeDeletes(ctx context.Context, cluster string, uids []string) error {
	if len(uids) == 0 {
		return nil
	}
	rec := buildEqualityDeleteRecord(cluster, uids)
	defer rec.Release()
	var files []iceberg.DataFile
	err := s.store.limited(ctx, fmt.Sprintf("upload to %v", s.tbl.Identifier()), func(ctx context.Context) (err error) {
		files, err = s.tbl.NewTransaction().WriteEqualityDeletes(ctx, []int{schema.FieldIDCluster, schema.FieldIDUID}, retainRecordsSeq([]arrow.RecordBatch{rec}))
		return err
	})
	if err != nil {
		return fmt.Errorf("stage equality deletes for %v: %w", s.tbl.Identifier(), err)
	}
	s.deletes = files
	return nil
}

// Abort cleans up abandoned lists. After a commit attempt the outcome can be
// ambiguous, so only orphan-file maintenance may remove the files.
func (s *Stage) Abort() {
	if s.attempted || len(s.files)+len(s.deletes) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fs, err := s.tbl.FS(ctx)
	if err != nil {
		return
	}
	for _, f := range slices.Concat(s.files, s.deletes) {
		_ = fs.Remove(ctx, f.FilePath())
	}
	s.files, s.deletes = nil, nil
}

func (s *Stage) Commit(ctx context.Context, cluster string, prev *Checkpoint, next Checkpoint, overwrite bool) (*table.Table, error) {
	return s.store.commitWithCheckpoint(ctx, s.tbl.Identifier(), cluster, prev, next, s.minTS, func(ctx context.Context, tbl *table.Table, txn *table.Transaction) error {
		if s.tbl.Metadata().TableUUID() != tbl.Metadata().TableUUID() || !s.tbl.Spec().Equals(tbl.Spec()) {
			return fmt.Errorf("table %v was replaced or repartitioned", tbl.Identifier())
		}
		props := iceberg.Properties{"icekube.cluster": cluster, "icekube.rv": next.RV}
		if overwrite {
			props = upsertSnapshotProps(cluster, next.RV)
			if !tbl.Spec().Equals(buildPartitionSpec(false)) {
				return fmt.Errorf("upsert requires identity cluster partitioning")
			}
			if tbl.CurrentSnapshot() != nil {
				replaced, err := replaceCluster(ctx, tbl, txn, cluster, s.files, props)
				if err != nil {
					return err
				}
				if replaced {
					s.attempted = true
					return nil
				}
			}
		}
		if len(s.deletes) > 0 {
			rd := txn.NewRowDelta(upsertSnapshotProps(cluster, next.RV)).AddRows(s.files...).AddDeletes(s.deletes...)
			if err := rd.Commit(ctx); err != nil {
				return fmt.Errorf("stage RowDelta for %v: %w", tbl.Identifier(), err)
			}
			s.attempted = true
			return nil
		}
		if len(s.files) == 0 {
			return nil
		}
		if err := addNewFiles(ctx, txn, s.files, props); err != nil {
			return err
		}
		s.attempted = true
		return nil
	})
}

// addNewFiles adds files that this process has just written: their names are unique, so
// reading all manifests of the table to look for them would be wasted, and their columns
// have IDs.
func addNewFiles(ctx context.Context, txn *table.Transaction, files []iceberg.DataFile, props iceberg.Properties) error {
	return txn.AddDataFiles(ctx, files, props, table.WithoutDuplicateCheck(), table.WithoutAutoNameMapping())
}

// replaceCluster also handles partitions with nothing left but delete files.
func replaceCluster(ctx context.Context, tbl *table.Table, txn *table.Transaction, cluster string, files []iceberg.DataFile, props iceberg.Properties) (bool, error) {
	if cluster == "" {
		return false, fmt.Errorf("cannot replace a cluster without a name")
	}
	filter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
	tasks, err := tbl.Scan(table.WithRowFilter(filter)).PlanFiles(ctx)
	if err != nil {
		return false, err
	}
	deletes, err := ClusterDeletes(ctx, tbl, cluster)
	if err != nil {
		return false, err
	}
	var old []iceberg.DataFile
	seen := map[string]bool{}
	for _, task := range tasks {
		if path := task.File.FilePath(); !seen[path] {
			seen[path] = true
			old = append(old, task.File)
		}
	}
	if len(old)+len(deletes) > 0 {
		if err := txn.ReplaceFiles(ctx, old, files, deletes, props); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// ClusterDeletes returns all live delete files in an identity-partitioned
// upsert partition. Scan tasks only include deletes applicable to older data.
// Callers must replace the entire partition against this exact snapshot.
func ClusterDeletes(ctx context.Context, tbl *table.Table, cluster string) ([]iceberg.DataFile, error) {
	if err := ValidateTableMode(tbl, "upsert", false); err != nil {
		return nil, err
	}
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return nil, nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, err
	}
	manifests, err := snap.Manifests(ctx, fs)
	if err != nil {
		return nil, err
	}
	var deletes []iceberg.DataFile
	spec := tbl.Spec()
	field := spec.Field(0).FieldID
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for entry, err := range m.Entries(ctx, fs, true) {
			if err != nil {
				return nil, err
			}
			file := entry.DataFile()
			owner, ok := file.Partition()[field].(string)
			if !ok || int(file.SpecID()) != spec.ID() {
				return nil, fmt.Errorf("unexpected partition for delete file %s", file.FilePath())
			}
			if owner == cluster || cluster == "" {
				deletes = append(deletes, file)
			}
		}
	}
	return deletes, nil
}
