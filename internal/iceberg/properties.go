package icebergstore

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// configuredKey lists the table properties that were set because of icekube's configuration,
// so that they can be removed once they are no longer part of it. Others are left alone.
const configuredKey = "icekube.configured-properties"

// propertyChanges returns what to set and remove for a table that has the properties current.
func (s *Store) propertyChanges(ident table.Identifier, current iceberg.Properties) (set iceberg.Properties, remove []string) {
	var want map[string]string
	if s.tableProperties != nil {
		want = s.tableProperties(ident)
	}
	set = iceberg.Properties{}
	for key, value := range want {
		if cur, ok := current[key]; !ok || cur != value {
			set[key] = value
		}
	}
	configured := strings.Join(slices.Sorted(maps.Keys(want)), ",")
	previous := current[configuredKey]
	if configured == previous {
		return set, nil
	}
	for key := range strings.SplitSeq(previous, ",") {
		if key == "" {
			continue
		}
		if _, ok := want[key]; !ok {
			if _, exists := current[key]; exists {
				remove = append(remove, key)
			}
		}
	}
	if configured == "" {
		remove = append(remove, configuredKey)
	} else {
		set[configuredKey] = configured
	}
	return set, remove
}

func (s *Store) stageProperties(tbl *table.Table, txn *table.Transaction) error {
	set, remove := s.propertyChanges(tbl.Identifier(), tbl.Properties())
	if err := txn.SetProperties(set); err != nil {
		return fmt.Errorf("stage properties of %v: %w", tbl.Identifier(), err)
	}
	if err := txn.RemoveProperties(remove); err != nil {
		return fmt.Errorf("stage removed properties of %v: %w", tbl.Identifier(), err)
	}
	return nil
}

// ApplyTableProperties updates the configured properties of a table, if it exists.
func (s *Store) ApplyTableProperties(ctx context.Context, ident table.Identifier) error {
	return s.commitTurn(ctx, ident, func(ctx context.Context) error { return s.applyTableProperties(ctx, ident) })
}

func (s *Store) applyTableProperties(ctx context.Context, ident table.Identifier) error {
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
		if IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("load table %v: %w", ident, err)
		}
		if set, remove := s.propertyChanges(ident, tbl.Properties()); len(set)+len(remove) == 0 {
			return nil
		}
		txn := tbl.NewTransaction()
		if err := s.stageProperties(tbl, txn); err != nil {
			return err
		}
		if _, lastErr = txn.Commit(ctx); lastErr == nil {
			return nil
		}
	}
	return fmt.Errorf("commit properties of %v after %d attempts: %w", ident, s.maxCommitAttempts, lastErr)
}
