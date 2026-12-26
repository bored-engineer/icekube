package icebergstore

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// DefaultCommitTimeout is how long a commit may take, including retries.
const DefaultCommitTimeout = 5 * time.Minute

// commitTurn runs commit while no other commit of this process to the same table does.
// Clusters share tables, and of commits at the same time only one succeeds: without
// taking turns, the number of attempts grows with the square of the number of clusters.
//
// The time limit starts when it is this commit's turn. The REST catalog has none of its
// own, so a request that is never answered would otherwise block the table forever.
func (s *Store) commitTurn(ctx context.Context, ident table.Identifier, commit func(context.Context) error) error {
	v, _ := s.turns.LoadOrStore(strings.Join(ident, "\x00"), make(chan struct{}, 1))
	turn := v.(chan struct{})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case turn <- struct{}{}:
	}
	defer func() { <-turn }()

	limited, cancel := context.WithTimeout(ctx, s.commitTimeout)
	defer cancel()
	err := commit(limited)
	if err != nil && limited.Err() != nil && ctx.Err() == nil {
		// Not wrapped, since a deadline is taken for a cluster that does not respond.
		return fmt.Errorf("commit to %v took longer than %v: %v", ident, s.commitTimeout, err)
	}
	return err
}

// appendRow appends to a table without checkpoints.
func (s *Store) appendRow(ctx context.Context, ident table.Identifier, rec arrow.RecordBatch, props iceberg.Properties) error {
	return s.commitTurn(ctx, ident, func(ctx context.Context) error {
		var lastErr error
		for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
			if attempt > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Duration(100*(1<<(attempt-1))+rand.IntN(100)) * time.Millisecond):
				}
			}
			tbl, err := s.cat.LoadTable(ctx, ident)
			if err != nil {
				return fmt.Errorf("load table %v: %w", ident, err)
			}
			rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
			if err != nil {
				return fmt.Errorf("read row for %v: %w", ident, err)
			}
			txn := tbl.NewTransaction()
			err = txn.Append(ctx, rdr, props)
			rdr.Release()
			if err != nil {
				return fmt.Errorf("stage append for %v: %w", ident, err)
			}
			if _, lastErr = txn.Commit(ctx); lastErr == nil {
				return nil
			}
		}
		return fmt.Errorf("append to %v after %d attempts: %w", ident, s.maxCommitAttempts, lastErr)
	})
}
