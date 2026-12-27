package icebergstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// Clusters share tables, but the commits to a table happen one after the other, each with
// several requests to the catalog and to storage. Checkpointed commits that wait for their
// turn are therefore combined: the next one to get it takes along all others that wait. The
// time that commits take then no longer grows with the number of clusters.

// A turn is what commits of this process to the same table wait for.
type turn struct {
	taken chan struct{} // holds an element while a commit is under way

	mu      sync.Mutex
	waiting []*checkpointCommit

	recent recentTable

	// Cached table/view ensure state to avoid redundant catalog round-trips and
	// 1000-field schema comparisons when many clusters start up for the same table.
	ensuredSchema   *iceberg.Schema
	ensuredUUID     string
	ensuredMode     string
	ensuredDay      bool
	ensuredResource string

	viewMu       sync.Mutex
	viewUUID     string
	viewSchemaID int
	viewFloor    int64
	viewAt       time.Time
}

func (s *Store) turnOf(ident table.Identifier) *turn {
	t, _ := s.turns.LoadOrStore(strings.Join(ident, "\x00"), &turn{taken: make(chan struct{}, 1)})
	return t.(*turn)
}

// A checkpointCommit is the part of a single cluster in a commit.
type checkpointCommit struct {
	ctx       context.Context
	store     *Store
	cluster   string
	prev      *Checkpoint
	next      Checkpoint
	value     string // next as stored in the table
	stage     *Stage // nil to only advance the checkpoint
	overwrite bool   // replace all rows of the cluster by those of stage

	done chan struct{} // closed once tbl and err are set
	tbl  *table.Table
	err  error
}

func (c *checkpointCommit) finish(tbl *table.Table, err error) {
	c.tbl, c.err = tbl, err
	close(c.done)
}

func (c *checkpointCommit) finished() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// check reports why the commit must not be applied to tbl, if so.
func (c *checkpointCommit) check(tbl *table.Table) error {
	cur, err := ReadCheckpoint(tbl, c.cluster)
	if err != nil {
		return err
	}
	if isFenced(cur, c.prev) {
		return fmt.Errorf("%w: cluster=%s checkpoint changed", ErrFenced, c.cluster)
	}
	if c.stage == nil {
		return nil
	}
	if staged := c.stage.tbl; staged.Metadata().TableUUID() != tbl.Metadata().TableUUID() || !staged.Spec().Equals(tbl.Spec()) {
		return fmt.Errorf("table %v was replaced or repartitioned", tbl.Identifier())
	}
	return checkOpen(tbl, c.stage.minTS)
}

// joins reports whether both can be part of the same commit.
func (c *checkpointCommit) joins(other *checkpointCommit) bool {
	return c.overwrite == other.overwrite && c.cluster != other.cluster && c.store.sameTable(other.store)
}

// sameTable reports whether both stores accept the same incarnation of a table, see Bind.
func (s *Store) sameTable(other *Store) bool {
	a, aBound := s.cat.(*boundCatalog)
	b, bBound := other.cat.(*boundCatalog)
	if !aBound || !bBound {
		return s == other
	}
	return a.Catalog == b.Catalog && a.uuid == b.uuid && a.resource == b.resource && a.mode == b.mode && a.spec.Equals(b.spec)
}

// remove returns whether c was still waiting.
func (t *turn) remove(c *checkpointCommit) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	i := slices.Index(t.waiting, c)
	if i < 0 {
		return false
	}
	t.waiting = slices.Delete(t.waiting, i, i+1)
	return true
}

// take returns c with all commits that can join it, or nothing if c is not waiting anymore.
func (t *turn) take(c *checkpointCommit) []*checkpointCommit {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !slices.Contains(t.waiting, c) {
		return nil
	}
	group := []*checkpointCommit{c}
	t.waiting = slices.DeleteFunc(t.waiting, func(w *checkpointCommit) bool {
		if w == c {
			return true
		}
		for _, member := range group {
			if !member.joins(w) {
				return false
			}
		}
		group = append(group, w)
		return true
	})
	return group
}

// commitWithCheckpoint commits stage, if any, in a transaction that also advances
// icekube.checkpoint.<cluster>, retrying failures with backoff. Every attempt,
// including iceberg-go's internal conflict replays, is fenced: it returns
// ErrFenced once another owner has advanced the checkpoint past expectedPrev, and
// ErrDayClosed if the lowest __ts of the committed rows is in a closed day.
func (s *Store) commitWithCheckpoint(
	ctx context.Context,
	ident table.Identifier,
	cluster string,
	expectedPrev *Checkpoint,
	next Checkpoint,
	stage *Stage,
	overwrite bool,
) (*table.Table, error) {
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = time.Now().UTC()
	}
	value, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("marshal checkpoint: %w", err)
	}
	c := &checkpointCommit{
		ctx: ctx, store: s, cluster: cluster, prev: expectedPrev, next: next, value: string(value),
		stage: stage, overwrite: overwrite, done: make(chan struct{}),
	}
	t := s.turnOf(ident)
	t.mu.Lock()
	t.waiting = append(t.waiting, c)
	t.mu.Unlock()

	select {
	case <-c.done:
		return c.tbl, c.err
	case <-ctx.Done():
		if t.remove(c) {
			return nil, ctx.Err()
		}
		// Whoever stops a cluster relies on nothing being committed for it afterwards.
		<-c.done
		return c.tbl, c.err
	case t.taken <- struct{}{}:
	}
	defer func() { <-t.taken }()
	if group := t.take(c); group != nil {
		s.commitGroup(ident, group)
	}
	return c.tbl, c.err
}

// commitGroup finishes all commits of the group. It must be the turn of the caller.
func (s *Store) commitGroup(ident table.Identifier, group []*checkpointCommit) {
	// One cluster being stopped must not fail the commits of the others.
	ctx, cancel := context.WithCancel(context.WithoutCancel(group[0].ctx))
	defer cancel()
	for _, c := range group {
		stop := context.AfterFunc(c.ctx, func() {
			if !slices.ContainsFunc(group, func(c *checkpointCommit) bool { return c.ctx.Err() == nil && !c.finished() }) {
				cancel()
			}
		})
		defer stop()
	}
	err := s.limited(ctx, fmt.Sprintf("commit to %v", ident), func(ctx context.Context) error {
		return s.tryCommitGroup(ctx, ident, group, false)
	})
	for _, c := range group {
		if !c.finished() {
			c.finish(nil, err)
		}
	}
}

// tryCommitGroup finishes the commits that succeed or fail on their own. The error is that of
// all others. Set retried if an earlier attempt may have landed.
func (s *Store) tryCommitGroup(ctx context.Context, ident table.Identifier, group []*checkpointCommit, retried bool) error {
	var lastErr error
	for attempt := 0; attempt < s.maxCommitAttempts; attempt++ {
		if err := waitToRetry(ctx, attempt); err != nil {
			return err
		}
		begin := time.Now()
		loaded, err := s.cat.LoadTable(ctx, ident)
		if err != nil {
			return fmt.Errorf("load table %v: %w", ident, err)
		}
		s.remember(loaded, begin)
		var left []*checkpointCommit
		for _, c := range group {
			if (retried || attempt > 0) && loaded.Properties()[CheckpointKey(c.cluster)] == c.value {
				// The previous attempt landed although it reported an error (e.g. the
				// response was lost); committing again would duplicate rows.
				c.finish(loaded, nil)
			} else if err := c.check(loaded); err != nil {
				c.finish(nil, err)
			} else {
				left = append(left, c)
			}
		}
		if group = left; len(group) == 0 {
			return nil
		}

		check := func(tbl *table.Table) error {
			for _, c := range group {
				if err := c.check(tbl); err != nil {
					return err
				}
			}
			return nil
		}
		tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), loaded.FS,
			&fencedCatalog{CatalogIO: s.cat, check: check, head: snapshotID(loaded)})
		txn := tbl.NewTransaction()
		if err := stageGroup(ctx, tbl, txn, group); err != nil {
			if len(group) == 1 || ctx.Err() != nil {
				return err
			}
			// Nothing was committed. Find out whose files are at fault.
			for _, c := range group {
				if err := s.tryCommitGroup(ctx, ident, []*checkpointCommit{c}, true); err != nil {
					c.finish(nil, err)
				}
			}
			return nil
		}
		for _, c := range group {
			if c.stage != nil {
				c.stage.attempted = true
			}
		}
		committed, err := txn.Commit(ctx)
		if err == nil {
			s.remember(committed, time.Now())
			for _, c := range group {
				c.finish(committed, nil)
			}
			return nil
		}
		lastErr = err
		if errors.Is(err, ErrFenced) || errors.Is(err, ErrDayClosed) {
			if len(group) == 1 {
				return err
			}
			// Only some are affected, which the next attempt leaves out. This must
			// not look like the error of the others.
			lastErr = errors.New(err.Error())
		}
	}
	return fmt.Errorf("commit failed after %d attempts: %w", s.maxCommitAttempts, lastErr)
}

// stageGroup adds the files and checkpoints of all commits to txn.
func stageGroup(ctx context.Context, tbl *table.Table, txn *table.Transaction, group []*checkpointCommit) error {
	props := iceberg.Properties{"icekube.clusters": strconv.Itoa(len(group))}
	if len(group) == 1 {
		props = iceberg.Properties{"icekube.cluster": group[0].cluster, "icekube.rv": group[0].next.RV}
	}
	var files, deletes []iceberg.DataFile
	checkpoints := make(iceberg.Properties, len(group))
	for _, c := range group {
		checkpoints[CheckpointKey(c.cluster)] = c.value
		if c.stage != nil {
			files = append(files, c.stage.files...)
			deletes = append(deletes, c.stage.deletes...)
		}
	}

	replaced := false
	if group[0].overwrite {
		props["icekube.mode"] = "upsert"
		if !tbl.Spec().Equals(buildPartitionSpec(false)) {
			return fmt.Errorf("upsert requires identity cluster partitioning")
		}
		if tbl.CurrentSnapshot() != nil {
			clusters := make([]string, len(group))
			for i, c := range group {
				clusters[i] = c.cluster
			}
			var err error
			if replaced, err = replaceClusters(ctx, tbl, txn, clusters, files, props); err != nil {
				return err
			}
		}
	}
	switch {
	case replaced:
	case len(deletes) > 0:
		// The deletes only apply to older rows, and those of a cluster to its partition.
		props["icekube.mode"] = "upsert"
		if err := txn.NewRowDelta(props).AddRows(files...).AddDeletes(deletes...).Commit(ctx); err != nil {
			return fmt.Errorf("stage RowDelta for %v: %w", tbl.Identifier(), err)
		}
	case len(files) > 0:
		if err := addNewFiles(ctx, txn, files, props); err != nil {
			return err
		}
	}
	if err := advanceCheckpointSnapshot(ctx, tbl, txn, props); err != nil {
		return fmt.Errorf("advance checkpoint snapshot: %w", err)
	}
	if err := txn.SetProperties(checkpoints); err != nil {
		return fmt.Errorf("stage checkpoint property: %w", err)
	}
	return nil
}
