package runner

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
)

func (r *Runner) resyncFullList(
	ctx context.Context,
	store *icebergstore.Store,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
	checkSchema func() error,
) (*icebergstore.Checkpoint, error) {
	select {
	case r.resyncSlots <- struct{}{}:
		defer func() { <-r.resyncSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	cp, err := r.tryResync(ctx, store, client, enc, ident, cluster, rc, prevCP, log, checkSchema)
	if errors.Is(err, k8s.ErrWatchListIncomplete) && ctx.Err() == nil {
		// Restart with fresh buffers. WatchList may already have delivered items.
		cp, err = r.tryResync(ctx, store, client, enc, ident, cluster, rc, prevCP, log, checkSchema)
	}
	if errors.Is(err, k8s.ErrListExpired) {
		// Paging took longer than etcd keeps old revisions, and would again.
		log.Warn("list expired before its last page; retrying without pagination")
		client.DisablePaging()
		cp, err = r.tryResync(ctx, store, client, enc, ident, cluster, rc, prevCP, log, checkSchema)
	}
	return cp, err
}

func (r *Runner) tryResync(
	ctx context.Context,
	store *icebergstore.Store,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
	checkSchema func() error,
) (*icebergstore.Checkpoint, error) {
	if rc.IsUpsert() {
		var prevOpaque int64
		if prevCP != nil {
			prevOpaque = prevCP.OpaqueMicros
		}
		enc.SetOpaqueClock(prevOpaque)
		return r.resyncUpsertOverwrite(ctx, store, client, enc, ident, cluster, rc, prevCP, log, checkSchema)
	}

	// Append-only mode: scan the known objects (__uid, __rv, __op) of this cluster so we emit
	// only diffs (ADDED/MODIFIED) plus synthetic DELETED tombstones for offline deletes.
	known, err := store.ScanClusterState(ctx, ident, cluster)
	if err != nil {
		return nil, fmt.Errorf("scan live UIDs before resync: %w", err)
	}
	nextCP := r.nextCheckpoint(prevCP, "")
	if uid := client.ClusterUID(ctx); uid != "" {
		nextCP.ClusterUID = uid
	}
	// Retention can remove even the last row of a restored cluster.
	// The last committed cursor still bounds all previously written versions.
	if prevCP != nil && prevCP.OpaqueMicros == 0 {
		known.MaxRV = max(known.MaxRV, batch.OrderedRV(prevCP.RV, prevCP.RVOffset))
	}
	cp, err := r.resyncDiff(ctx, store, client, enc, ident, cluster, rc, known, prevCP, nextCP, log, checkSchema)
	if errors.Is(err, errRVRegressed) {
		// Lift all new rows above every existing one so that they supersede them.
		nextCP.RVOffset = known.MaxRV
		log.Warn("cluster resourceVersions went backwards; raising __rv offset", "rv_offset", nextCP.RVOffset)
		cp, err = r.resyncDiff(ctx, store, client, enc, ident, cluster, rc, known, prevCP, nextCP, log, checkSchema)
	}
	return cp, err
}

// errRVRegressed reports that rows written with the current __rv offset would not
// supersede older rows of the same objects.
var errRVRegressed = errors.New("cluster resourceVersion went backwards")

// resyncDiff lists the cluster and commits the difference to known as nextCP, with
// its RV set to that of the List.
func (r *Runner) resyncDiff(
	ctx context.Context,
	store *icebergstore.Store,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	known *icebergstore.ClusterState,
	prevCP *icebergstore.Checkpoint,
	nextCP icebergstore.Checkpoint,
	log *slog.Logger,
	checkSchema func() error,
) (*icebergstore.Checkpoint, error) {
	enc.SetRVOffset(nextCP.RVOffset)
	enc.SetOpaqueClock(nextCP.OpaqueMicros)
	liveInIceberg := maps.Clone(known.Live)
	opaque := enc.OpaqueClock() != 0

	var (
		chunk     []batch.Event
		chunkSz   int64
		added     int
		modified  int
		unchanged int
		deleted   int
	)
	stage, err := store.NewStage(ctx, ident)
	if err != nil {
		return nil, err
	}
	defer stage.Abort()

	syncedAt := nextCP.UpdatedAt
	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rec, err := enc.Encode(cluster, syncedAt, chunk)
		if err != nil {
			return err
		}
		defer rec.Release()
		if err := stage.Write(ctx, rec); err != nil {
			return err
		}
		clear(chunk)
		chunk = chunk[:0]
		chunkSz = 0
		return nil
	}

	appendEvent := func(ev batch.Event) error {
		chunk = append(chunk, ev)
		chunkSz += int64(len(ev.Raw) + len(ev.UID) + len(ev.ResourceVersion) + 64)
		if chunkSz >= rc.MaxBatchBytes {
			return flushChunk()
		}
		return nil
	}

	onItem := func(ev batch.Event) error {
		ev.Synthetic = true
		curRV := batch.OrderedRV(ev.ResourceVersion, nextCP.RVOffset)
		opaque = opaque || curRV == 0
		if opaque {
			curRV = 0
		} else if curRV < max(known.Live[ev.UID], known.Deleted[ev.UID]) {
			return errRVRegressed
		}
		if ev.Op == batch.OpModified || ev.Op == batch.OpDeleted {
			// Changed while the initial WatchList sync was still streaming. Its
			// higher __rv supersedes the row emitted for the initial state, if any.
			delete(liveInIceberg, ev.UID)
			if ev.Op == batch.OpDeleted {
				deleted++
			} else {
				modified++
			}
			return appendEvent(ev)
		}
		prevRV, existed := liveInIceberg[ev.UID]
		if !existed {
			ev.Op = batch.OpAdded
			added++
			return appendEvent(ev)
		}
		delete(liveInIceberg, ev.UID)
		if curRV != prevRV || curRV == 0 {
			ev.Op = batch.OpModified
			modified++
			return appendEvent(ev)
		}
		unchanged++
		return nil
	}

	// Prefer K8s 1.30+ WatchList (SendInitialEvents=true); fall back to paginated ListAll if unsupported.
	listRV, supported, err := client.WatchList(ctx, rc.GVR(), onItem)
	if err != nil {
		return nil, fmt.Errorf("watchlist resync: %w", err)
	}
	if !supported {
		listRV, err = client.ListAll(ctx, rc.GVR(), onItem)
		if err != nil {
			return nil, fmt.Errorf("full list resync: %w", err)
		}
	}
	if checkSchema != nil {
		if err := checkSchema(); err != nil {
			return nil, err
		}
	}
	if batch.ParseRV(listRV) == 0 {
		// The cursor follows all listed objects. Finish any numeric rows before
		// switching, regardless of the configured chunk size.
		if err := flushChunk(); err != nil {
			return nil, err
		}
		opaque = true
		enc.UseOpaqueOrdering()
	}
	// The tombstones below use listRV, so it must not be behind any existing row.
	if rv := batch.OrderedRV(listRV, nextCP.RVOffset); !opaque && rv > 0 && rv < known.MaxRV {
		return nil, errRVRegressed
	}

	// Synthesize DELETED tombstones for UIDs present in Iceberg but absent from the live List.
	if len(liveInIceberg) > 0 {
		goneUIDs := make([]string, 0, len(liveInIceberg))
		for uid := range liveInIceberg {
			goneUIDs = append(goneUIDs, uid)
		}
		slices.Sort(goneUIDs)
		for _, uid := range goneUIDs {
			deleted++
			if err := appendEvent(batch.Event{
				UID:             uid,
				ResourceVersion: listRV,
				Op:              batch.OpDeleted,
				Synthetic:       true,
			}); err != nil {
				return nil, err
			}
		}
	}

	if err := flushChunk(); err != nil {
		return nil, err
	}

	nextCP.RV = listRV
	nextCP.OpaqueMicros = enc.OpaqueClock()
	// The rows were stamped when the list began, which may be long ago by now.
	if now := time.Now().UTC(); now.After(nextCP.UpdatedAt) {
		nextCP.UpdatedAt = now
	}
	if _, err := stage.Commit(ctx, cluster, prevCP, nextCP, false); err != nil {
		return nil, fmt.Errorf("commit resync rv=%s: %w", listRV, err)
	}

	log.Info("completed UID/RV diff resync",
		"rv", listRV,
		"added", added,
		"modified", modified,
		"unchanged", unchanged,
		"deleted", deleted,
	)
	return &nextCP, nil
}

// resyncUpsertOverwrite atomically replaces the entire cluster partition in a
// mode=upsert table with the live List/WatchList snapshot (zero Iceberg read-back,
// zero ghost rows, and free partition compaction).
func (r *Runner) resyncUpsertOverwrite(
	ctx context.Context,
	store *icebergstore.Store,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
	checkSchema func() error,
) (*icebergstore.Checkpoint, error) {
	var (
		chunk   []batch.Event
		chunkSz int64
		count   int
		// late collects objects changed while the initial WatchList sync was still
		// streaming. Their initial rows may already be encoded, so they are applied
		// on top of the overwrite as a regular upsert.
		late = batch.NewBuffer(true, rc.MaxBatchBytes)
	)
	stage, err := store.NewStage(ctx, ident)
	if err != nil {
		return nil, err
	}
	defer stage.Abort()

	syncedAt := rowTime(prevCP)
	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rec, err := enc.Encode(cluster, syncedAt, chunk)
		if err != nil {
			return err
		}
		defer rec.Release()
		if err := stage.Write(ctx, rec); err != nil {
			return err
		}
		clear(chunk)
		chunk = chunk[:0]
		chunkSz = 0
		return nil
	}

	onItem := func(ev batch.Event) error {
		ev.Synthetic = true
		if ev.Op == batch.OpModified || ev.Op == batch.OpDeleted {
			late.Add(ev)
			if late.ShouldFlush() {
				return k8s.ErrWatchListIncomplete
			}
			return nil
		}
		ev.Op = batch.OpAdded
		count++
		chunk = append(chunk, ev)
		chunkSz += int64(len(ev.Raw) + len(ev.UID) + len(ev.ResourceVersion) + 64)
		if chunkSz >= rc.MaxBatchBytes {
			return flushChunk()
		}
		return nil
	}

	// Read before listing: a cluster replaced in between is then noticed later on
	// instead of having the old cluster's objects attributed to it.
	clusterUID := client.ClusterUID(ctx)
	listRV, supported, err := client.WatchList(ctx, rc.GVR(), onItem)
	if err != nil {
		return nil, fmt.Errorf("watchlist upsert resync: %w", err)
	}
	if !supported {
		listRV, err = client.ListAll(ctx, rc.GVR(), onItem)
		if err != nil {
			return nil, fmt.Errorf("full list upsert resync: %w", err)
		}
	}
	if err := flushChunk(); err != nil {
		return nil, err
	}

	if checkSchema != nil {
		if err := checkSchema(); err != nil {
			return nil, err
		}
	}
	if batch.ParseRV(listRV) == 0 || late.Opaque() {
		enc.UseOpaqueOrdering()
	}
	nextCP := r.nextCheckpoint(prevCP, listRV)
	nextCP.OpaqueMicros = enc.OpaqueClock()
	if clusterUID != "" {
		nextCP.ClusterUID = clusterUID
	}
	overwriteCP := nextCP
	if late.Len() > 0 {
		// An empty RV makes a crash before the second commit redo the whole resync.
		overwriteCP.RV = ""
		overwriteCP.Generation = crand.Text()
	}
	if _, err := stage.Commit(ctx, cluster, prevCP, overwriteCP, true); err != nil {
		return nil, fmt.Errorf("commit upsert partition overwrite rv=%s: %w", listRV, err)
	}
	if late.Len() > 0 {
		if err := r.upsertEvents(ctx, store, enc, ident, cluster, late.Drain(), &overwriteCP, &nextCP); err != nil {
			return nil, fmt.Errorf("commit changes during upsert resync rv=%s: %w", listRV, err)
		}
	}

	log.Info("completed upsert partition overwrite resync", "rv", listRV, "objects", count)
	return &nextCP, nil
}
