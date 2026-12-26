package icebergstore

import (
	"context"
	"errors"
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

// maxRetryWait keeps most of the commit timeout for attempts, however many there may be.
const maxRetryWait = 5 * time.Second

// waitToRetry waits before all attempts but the first (0), longer each time. Half of the
// time is random, so that writers that conflicted with each other do not do so again.
func waitToRetry(ctx context.Context, attempt int) error {
	if attempt == 0 {
		return nil
	}
	wait := min(100*time.Millisecond<<min(attempt, 10), maxRetryWait)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait/2 + rand.N(wait/2)):
		return nil
	}
}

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

	return s.limited(ctx, fmt.Sprintf("commit to %v", ident), commit)
}

// limited gives up on f after the commit timeout.
func (s *Store) limited(ctx context.Context, what string, f func(context.Context) error) error {
	limited, cancel := context.WithTimeout(ctx, s.commitTimeout)
	defer cancel()
	err := f(limited)
	if err != nil && limited.Err() != nil && ctx.Err() == nil {
		// Not wrapped, since a deadline is taken for a cluster that does not respond.
		return fmt.Errorf("%s took longer than %v: %v", what, s.commitTimeout, err)
	}
	return err
}

// LoadTable loads a table from the catalog, but does not wait forever for it.
func (s *Store) LoadTable(ctx context.Context, ident table.Identifier) (tbl *table.Table, err error) {
	err = s.limited(ctx, fmt.Sprintf("loading %v", ident), func(ctx context.Context) error {
		tbl, err = s.cat.LoadTable(ctx, ident)
		return err
	})
	return tbl, err
}

var errStalled = errors.New("storage does not respond")

// watchdog returns a context that is canceled unless progress is called at least once
// per commit timeout. It is for scans, which may well take longer than that in total.
func (s *Store) watchdog(parent context.Context) (ctx context.Context, progress, stop func()) {
	ctx, cancel := context.WithCancelCause(parent)
	timer := time.AfterFunc(s.commitTimeout, func() { cancel(errStalled) })
	return ctx, func() { timer.Reset(s.commitTimeout) }, func() { timer.Stop(); cancel(nil) }
}

// stalled returns errStalled if that is why ctx of a watchdog ended.
func stalled(ctx context.Context) error {
	if errors.Is(context.Cause(ctx), errStalled) {
		return errStalled
	}
	return nil
}

// appendRow appends to a table without checkpoints.
func (s *Store) appendRow(ctx context.Context, ident table.Identifier, rec arrow.RecordBatch, props iceberg.Properties) error {
	return s.commitTurn(ctx, ident, func(ctx context.Context) error {
		var lastErr error
		for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
			if err := waitToRetry(ctx, attempt); err != nil {
				return err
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
