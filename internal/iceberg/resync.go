package icebergstore

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/bored-engineer/icekube/internal/schema"
)

// ResyncStage holds only the descriptors of immutable, uncommitted Parquet
// files. No part of the new list is visible until Commit publishes the cursor.
type ResyncStage struct {
	store     *Store
	tbl       *table.Table
	files     []iceberg.DataFile
	minTS     int64
	attempted bool
}

func (s *Store) NewResyncStage(ctx context.Context, ident table.Identifier) (*ResyncStage, error) {
	tbl, err := s.cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	return &ResyncStage{store: s, tbl: tbl, minTS: math.MaxInt64}, nil
}

func (s *ResyncStage) Write(ctx context.Context, rec arrow.RecordBatch) error {
	s.minTS = min(s.minTS, minTimestamp(rec))
	for df, err := range table.WriteRecords(ctx, s.tbl, rec.Schema(), retainRecordsSeq([]arrow.RecordBatch{rec})) {
		if err != nil {
			return fmt.Errorf("stage resync: %w", err)
		}
		s.files = append(s.files, df)
	}
	return nil
}

// Abort cleans up abandoned lists. After a commit attempt the outcome can be
// ambiguous, so only orphan-file maintenance may remove the files.
func (s *ResyncStage) Abort() {
	if s.attempted || len(s.files) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fs, err := s.tbl.FS(ctx)
	if err != nil {
		return
	}
	for _, f := range s.files {
		_ = fs.Remove(ctx, f.FilePath())
	}
	s.files = nil
}

func (s *ResyncStage) Commit(ctx context.Context, cluster string, prev *Checkpoint, next Checkpoint, overwrite bool) (*table.Table, error) {
	return s.store.commitWithCheckpoint(ctx, s.tbl.Identifier(), cluster, prev, next, s.minTS, func(tbl *table.Table, txn *table.Transaction) error {
		if s.tbl.Metadata().TableUUID() != tbl.Metadata().TableUUID() || !s.tbl.Spec().Equals(tbl.Spec()) {
			return fmt.Errorf("table changed during resync")
		}
		props := iceberg.Properties{"icekube.cluster": cluster, "icekube.rv": next.RV}
		if overwrite {
			props = upsertSnapshotProps(cluster, next.RV)
			if !tbl.Spec().Equals(buildPartitionSpec(false)) {
				return fmt.Errorf("upsert requires identity cluster partitioning")
			}
			if tbl.CurrentSnapshot() != nil {
				filter := iceberg.EqualTo(iceberg.Reference(schema.ColCluster), cluster)
				tasks, err := tbl.Scan(table.WithRowFilter(filter)).PlanFiles(ctx)
				if err != nil {
					return err
				}
				var old, deletes []iceberg.DataFile
				seen := map[string]bool{}
				add := func(dst *[]iceberg.DataFile, files ...iceberg.DataFile) {
					for _, f := range files {
						if !seen[f.FilePath()] {
							seen[f.FilePath()] = true
							*dst = append(*dst, f)
						}
					}
				}
				for _, task := range tasks {
					add(&old, task.File)
					add(&deletes, task.DeleteFiles...)
					add(&deletes, task.EqualityDeleteFiles...)
				}
				if len(old) > 0 {
					if err := txn.ReplaceFiles(ctx, old, s.files, deletes, props); err != nil {
						return err
					}
					s.attempted = true
					return nil
				}
			}
		}
		if len(s.files) == 0 {
			return nil
		}
		if err := txn.AddDataFiles(ctx, s.files, props); err != nil {
			return err
		}
		s.attempted = true
		return nil
	})
}
