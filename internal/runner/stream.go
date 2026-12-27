package runner

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/table"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
	"github.com/bored-engineer/icekube/internal/metrics"
	"github.com/bored-engineer/icekube/internal/schema"
)

func (r *Runner) runStreamLoop(ctx context.Context, entry config.ClusterEntry, rc config.ResourceConfig) {
	r.runStreamLoopWithClients(ctx, entry, nil, nil, rc)
}

func (r *Runner) runStreamLoopWithClients(ctx context.Context, entry config.ClusterEntry, hc *http.Client, disc discovery.DiscoveryInterface, rc config.ResourceConfig) {
	log := r.logger.With("cluster", entry.Name, "resource", rc.Resource, "group", rc.Group, "version", rc.Version)
	ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)

	maxBackoff := cmp.Or(r.cfg.MaxStreamBackoff, config.DefaultMaxStreamBackoff)
	maxClusterBackoff := cmp.Or(r.cfg.MaxClusterBackoff, config.DefaultMaxClusterBackoff)
	backoff := min(time.Second, maxBackoff)
	failures := 0 // since the stream last ran healthily
	jsonRev := "" // see runStreamOnce
	for {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		err := r.runStreamOnceWithClients(ctx, entry, hc, disc, rc, ident, &jsonRev, log)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= 30*time.Second {
			backoff, failures = min(time.Second, maxBackoff), 0
		}
		stale := r.sourceStale(entry.Name, rc, err)
		if errors.Is(err, errSchemaChanged) {
			log.Info("cluster openapi schema changed; restarting stream")
			backoff, failures = min(time.Second, maxBackoff), 0
			continue
		}
		if errors.Is(err, errRestartWithJSON) {
			log.Warn("restarting stream with JSON", "err", err)
			continue
		}
		failures++
		wait := backoff
		if errors.Is(err, icebergstore.ErrDayClosed) {
			log.Info("day closed for daily snapshot; restarting stream from checkpoint", "err", err)
			if failures == 1 {
				continue
			}
			// The clock of this worker may be too far behind for any row to be accepted.
			r.recordErrorIfNeeded(ctx, entry.Name, rc, "commit", err)
		} else if errors.Is(err, icebergstore.ErrFenced) {
			log.Warn("fenced by another owner; backing off", "err", err)
			r.recordErrorIfNeeded(ctx, entry.Name, rc, "commit", err)
		} else if err != nil {
			reason, httpStatus := classifyError(err)
			// Once can be a token that just expired or a dropped connection.
			if failures > 1 && (reason == "timeout" || httpStatus == 401 || httpStatus == 403) {
				wait = max(wait, maxClusterBackoff)
			}
			log.Error("stream loop error; retrying", "err", err, "reason", reason, "http_status", httpStatus, "backoff", wait)
			r.recordErrorIfNeeded(ctx, entry.Name, rc, "stream", err)
			if stale {
				r.enforceStaleTTL(ctx, entry.Name, []config.ResourceConfig{rc})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(jitteredBackoff(wait)):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// errSchemaChanged ends a stream so that it restarts with the new schema.
var errSchemaChanged = errors.New("openapi schema changed")

// errRestartWithJSON ends a stream that got an object which protobuf cannot represent, so
// that it restarts with JSON from its last checkpoint.
var errRestartWithJSON = errors.New("protobuf cannot be used")

const minReconnectDelay = 100 * time.Millisecond

// loadProjection negotiates the wire format and evolves both the table and
// its current-state view before building the encoder. It returns whether to use JSON, which
// forceJSON demands.
func loadProjection(ctx context.Context, store *icebergstore.Store, disc discovery.DiscoveryInterface, discTimeout time.Duration, rc config.ResourceConfig, ident []string, forceJSON bool, log *slog.Logger) (*table.Table, *encoder.BatchEncoder, bool, error) {
	schemaCtx, cancel := context.WithTimeout(ctx, discTimeout)
	iceSchema, err := schema.FetchGVKSchema(schemaCtx, disc, rc.GVK())
	cancel()
	if err != nil {
		return nil, nil, false, fmt.Errorf("fetch openapi schema: %w", err)
	}

	tbl, err := store.EnsureResourceTable(ctx, ident, iceSchema, rc.ShouldPartitionByDay(), rc.EffectiveMode(), rc.ResourceID(), rc.EffectiveClusterBuckets())
	if err != nil {
		return nil, nil, false, fmt.Errorf("ensure iceberg table: %w", err)
	}
	if !rc.IsUpsert() {
		if err := store.EnsureCurrentStateView(ctx, tbl); err != nil {
			log.Warn("failed to ensure current-state iceberg view", "table", ident, "err", err)
		}
	}

	protoDesc := encoder.DescriptorForGVK(rc.GVK())
	preferJSON := forceJSON || rc.PreferJSON || protoDesc == nil

	enc, err := encoder.NewBatchEncoder(tbl.Schema(), protoDesc)
	if err != nil {
		return nil, nil, false, err
	}
	if !preferJSON {
		if missing := encoder.FindMissingProtoFields(iceSchema, protoDesc); len(missing) > 0 {
			// Often these are alpha fields that no object has.
			log.Info("cluster openapi schema has fields missing from compiled protobuf descriptor; using JSON once an object has one",
				"missing_fields", missing)
			enc.RejectUnknownFields()
		}
	}

	enc.SetGVK(rc.GVK())

	return tbl, enc, preferJSON, nil
}

// runStreamOnce runs a stream until it fails. jsonRev is the schema revision for which the
// stream has to use JSON; it is set if that turns out to be necessary.
func (r *Runner) runStreamOnce(
	ctx context.Context,
	entry config.ClusterEntry,
	rc config.ResourceConfig,
	ident []string,
	jsonRev *string,
	log *slog.Logger,
) error {
	return r.runStreamOnceWithClients(ctx, entry, nil, nil, rc, ident, jsonRev, log)
}

func (r *Runner) runStreamOnceWithClients(
	ctx context.Context,
	entry config.ClusterEntry,
	hc *http.Client,
	disc discovery.DiscoveryInterface,
	rc config.ResourceConfig,
	ident []string,
	jsonRev *string,
	log *slog.Logger,
) (err error) {
	metrics.ActiveStreams.Inc()
	defer metrics.ActiveStreams.Dec()

	discTimeout := r.cfg.ProbeTimeout
	if discTimeout <= 0 {
		discTimeout = config.DefaultProbeTimeout
	}
	if disc == nil {
		if hc != nil {
			disc, err = discovery.NewDiscoveryClientForConfigAndClient(entry.RestConfig, hc)
		} else {
			discCfg := rest.CopyConfig(entry.RestConfig)
			discCfg.Timeout = discTimeout
			disc, err = discovery.NewDiscoveryClientForConfig(discCfg)
		}
		if err != nil {
			return fmt.Errorf("create discovery client: %w", err)
		}
	}

	// Read the revision first: if the schema changes in between, it is refetched.
	revCtx, cancelRev := context.WithTimeout(ctx, discTimeout)
	schemaRev, err := schema.Revision(revCtx, disc, rc.GVK())
	cancelRev()
	if err != nil {
		return fmt.Errorf("fetch openapi index: %w", err)
	}
	defer func() {
		if schemaRev != "" && errors.Is(err, encoder.ErrNeedsJSON) {
			*jsonRev = schemaRev
			err = fmt.Errorf("%w: %w", errRestartWithJSON, err)
		}
	}()
	// A watch or a long list can span a schema change. Never publish a
	// cursor for data projected against an obsolete document.
	checkSchema := func() error {
		cCtx, cancel := context.WithTimeout(ctx, discTimeout)
		defer cancel()
		rev, err := schema.Revision(cCtx, disc, rc.GVK())
		if err != nil {
			return fmt.Errorf("verify openapi revision: %w", err)
		}
		if rev != schemaRev {
			return errSchemaChanged
		}
		return nil
	}
	tbl, enc, preferJSON, err := loadProjection(ctx, r.store, disc, discTimeout, rc, ident, *jsonRev != "" && *jsonRev == schemaRev, log)
	if err != nil {
		return err
	}
	store := r.store.Bind(tbl)
	gvkLabel := rc.GVK().String()
	client, err := k8s.NewStreamClientWithHTTPClient(entry.RestConfig, hc, preferJSON)
	if err != nil {
		return err
	}
	client.SetTimeouts(r.cfg.ListPageTimeout, r.cfg.WatchTimeout)
	client.SetListPageSize(r.cfg.ListPageSize)
	var watchOpened atomic.Bool // whether the server accepted the current watch
	client.SetOnWatchOpen(func() {
		watchOpened.Store(true)
		r.openWatches.Add(1)
	})

	cp, err := icebergstore.ReadCheckpoint(tbl, entry.Name)
	if err != nil {
		return err
	}

	// synced is set while cp comes from a List that was just completed.
	synced := false
	resync := func(reason string) error {
		metrics.ResyncTotal.WithLabelValues(gvkLabel, reason).Inc()
		next, err := r.resyncFullList(ctx, store, client, enc, ident, entry.Name, rc, cp, log, checkSchema)
		if err != nil {
			return err
		}
		cp = next
		synced = true
		r.markHealthy(entry.Name, rc)
		return nil
	}

	if cp == nil || cp.Retired || cp.RV == "" {
		if err := resync("cold_start"); err != nil {
			return err
		}
	}
	enc.SetRVOffset(cp.RVOffset)
	enc.ResumeOpaqueClock(cp.OpaqueMicros)

	// Keep lastBookmarkFlush and watchRV across watch reconnects so a watchTimeout
	// (< BookmarkFlush) does not reset the bookmark timer or lose bookmark progress,
	// while keeping cp strictly equal to the last checkpoint committed in Iceberg
	// for accurate optimistic fencing.
	lastBookmarkFlush := time.Now()
	lastCommit := cp.UpdatedAt
	if lastCommit.IsZero() {
		lastCommit = lastBookmarkFlush
	}
	watchRV := cp.RV
	opaqueWatch := cp.OpaqueMicros != 0 || batch.ParseRV(cp.RV) == 0
	// Checkpoints must also be renewed well within staleTTL; see heartbeat below.
	bookmarkEvery := r.cfg.BookmarkFlush
	if r.cfg.StaleTTL > 0 {
		bookmarkEvery = min(bookmarkEvery, max(r.cfg.StaleTTL/3, time.Millisecond))
	}
	var reconnectDelay time.Duration
	maxReconnectDelay := cmp.Or(r.cfg.MaxStreamBackoff, config.DefaultMaxStreamBackoff)

	// Watch loop.
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// A replacement can have a higher RV. Recheck identity before
		// resuming any watch that did not just complete a full list.
		if !synced {
			if uid := client.ClusterUID(ctx); uid != "" && uid != cp.ClusterUID {
				log.Info("cluster identity changed or became available", "old_cluster_uid", cp.ClusterUID, "new_cluster_uid", uid)
				if err := resync("cluster_replaced"); err != nil {
					return err
				}
				watchRV, lastCommit = cp.RV, time.Now()
			}
		}
		// A future RV can leave the watch silent after an etcd restore.
		if !synced {
			serverRV, err := client.CurrentRV(ctx, rc.GVR())
			if err != nil {
				return fmt.Errorf("check resourceVersion: %w", err)
			}
			if serverRV != "" && batch.ParseRV(serverRV) == 0 {
				opaqueWatch = true
			}
			if rv := batch.ParseRV(serverRV); !opaqueWatch && cp.OpaqueMicros == 0 && rv > 0 && rv < batch.ParseRV(watchRV) {
				log.Warn("cluster resourceVersion went backwards; performing full resync",
					"old_rv", watchRV, "server_rv", serverRV)
				if err := resync("rv_regressed"); err != nil {
					return err
				}
				watchRV, lastCommit = cp.RV, time.Now()
			}
		}
		synced = false
		watchOpened.Store(false)

		buf := batch.NewBuffer(rc.ShouldCoalesce(), rc.MaxBatchBytes)
		var (
			bufMu   sync.Mutex
			flushMu sync.Mutex
			// flushErr (guarded by flushMu) is the first flush failure. A failed flush
			// has already drained its events, so any later commit would advance the
			// checkpoint past them; the stream must restart from the committed one.
			flushErr error
		)

		flushLocked := func(forceBookmark bool) error {
			bufMu.Lock()
			events := buf.Drain()
			lastRV := buf.LastRV()
			curCP := cp
			opaque := opaqueWatch || buf.Opaque()
			if lastRV == "" {
				lastRV = watchRV
			}
			// Without events or newer bookmarks, still renew UpdatedAt well within
			// staleTTL so that a quiet stream is not mistaken for a dead one.
			heartbeat := r.cfg.StaleTTL > 0 && watchOpened.Load() && time.Since(lastCommit) >= r.cfg.StaleTTL/3
			bufMu.Unlock()

			if opaque {
				enc.UseOpaqueOrdering()
			}
			if len(events) == 0 {
				if !forceBookmark || (lastRV == curCP.RV && !heartbeat && curCP.OpaqueMicros == enc.OpaqueClock()) {
					return nil
				}
				nextCP := r.nextCheckpoint(curCP, lastRV)
				nextCP.OpaqueMicros = enc.OpaqueClock()
				if _, err := store.AppendWithCheckpoint(ctx, ident, entry.Name, nil, curCP, nextCP); err != nil {
					return err
				}
				bufMu.Lock()
				cp = &nextCP
				watchRV = nextCP.RV
				lastBookmarkFlush = time.Now()
				lastCommit = lastBookmarkFlush
				bufMu.Unlock()
				return nil
			}

			rev, err := schema.Revision(ctx, disc, rc.GVK())
			if err != nil {
				return fmt.Errorf("check schema before flushing: %w", err)
			}
			if rev != schemaRev {
				// JSON still contains the complete object. Re-project this batch
				// immediately. Protobuf may need a new wire format, so replay it.
				for _, ev := range events {
					if ev.ContentType == batch.ContentTypeProtobuf {
						return errSchemaChanged
					}
				}
				_, refreshed, needJSON, err := loadProjection(ctx, store, disc, discTimeout, rc, ident, false, log)
				if err != nil {
					return err
				}
				// Keep the old revision if the client must renegotiate on reconnect.
				if preferJSON || !needJSON {
					schemaRev = rev
				}
				refreshed.SetRVOffset(curCP.RVOffset)
				refreshed.ResumeOpaqueClock(enc.OpaqueClock())
				enc = refreshed
			}
			start := time.Now()
			nextRV := lastRV
			if nextRV == "" {
				nextRV = curCP.RV
			}
			nextCP := r.nextCheckpoint(curCP, nextRV)

			var commitErr error
			if rc.IsUpsert() {
				commitErr = r.upsertEvents(ctx, store, enc, ident, entry.Name, events, curCP, &nextCP)
			} else {
				rec, err := enc.Encode(entry.Name, nextCP.UpdatedAt, events)
				if err != nil {
					return err
				}
				defer rec.Release()
				nextCP.OpaqueMicros = enc.OpaqueClock()
				_, commitErr = store.AppendWithCheckpoint(ctx, ident, entry.Name, []arrow.RecordBatch{rec}, curCP, nextCP)
			}

			if commitErr != nil {
				reason := "commit_error"
				if errors.Is(commitErr, icebergstore.ErrFenced) {
					reason = "fenced"
				}
				metrics.CommitErrorsTotal.WithLabelValues(gvkLabel, reason).Inc()
				return commitErr
			}
			metrics.BatchFlushDuration.WithLabelValues(gvkLabel).Observe(time.Since(start).Seconds())
			metrics.BatchFlushRowsTotal.WithLabelValues(gvkLabel).Add(float64(len(events)))
			r.clearError(entry.Name, rc)
			bufMu.Lock()
			cp = &nextCP
			watchRV = nextCP.RV
			lastBookmarkFlush = time.Now()
			lastCommit = lastBookmarkFlush
			bufMu.Unlock()
			return nil
		}

		flush := func(forceBookmark bool) error {
			flushMu.Lock()
			defer flushMu.Unlock()
			if flushErr == nil {
				flushErr = flushLocked(forceBookmark)
			}
			return flushErr
		}

		// Background wall-clock flusher ensures buffered events and bookmarks commit
		// on schedule even when the watch stream goes completely idle.
		watchCtx, cancelWatch := context.WithCancel(ctx)
		startRV := watchRV // the flusher may advance watchRV from here on
		flusherDone := make(chan struct{})
		go func() {
			defer close(flusherDone)
			flushTicker := time.NewTicker(rc.FlushInterval)
			bookmarkTicker := time.NewTicker(bookmarkEvery)
			defer flushTicker.Stop()
			defer bookmarkTicker.Stop()

			for {
				select {
				case <-watchCtx.Done():
					return
				case <-flushTicker.C:
					if err := flush(false); err != nil {
						cancelWatch()
						return
					}
				case <-bookmarkTicker.C:
					bufMu.Lock()
					due := time.Since(lastBookmarkFlush) >= bookmarkEvery
					bufMu.Unlock()
					if due {
						if err := flush(true); err != nil {
							cancelWatch()
							return
						}
					}
				}
			}
		}()

		// A 200 response can be followed immediately by an ERROR frame.
		// Only clear failures on progress or successful watch completion.
		healthy := sync.OnceFunc(func() { r.markHealthy(entry.Name, rc) })
		watchStarted := time.Now()
		watchErr := client.WatchFrom(
			watchCtx,
			rc.GVR(),
			startRV,
			func(ev batch.Event) error {
				healthy()
				metrics.WatchEventsTotal.WithLabelValues(gvkLabel, ev.Op).Inc()
				bufMu.Lock()
				buf.Add(ev)
				shouldFlush := buf.ShouldFlush()
				bufMu.Unlock()
				if shouldFlush {
					return flush(false)
				}
				return nil
			},
			func(rv string) error {
				healthy()
				metrics.WatchEventsTotal.WithLabelValues(gvkLabel, "BOOKMARK").Inc()
				bufMu.Lock()
				buf.SetBookmarkRV(rv)
				// A bookmark may be the only evidence that this API uses opaque
				// tokens. Persist that transition before a disconnect can lose it.
				firstOpaque := cp.OpaqueMicros == 0 && buf.Opaque()
				bufMu.Unlock()
				if firstOpaque {
					return flush(true)
				}
				return nil
			},
		)

		if watchOpened.Load() {
			r.openWatches.Add(-1)
		}
		cancelWatch()
		<-flusherDone

		if flushErr != nil {
			return flushErr
		}

		// Flush any remaining buffered events or carry forward bookmark RV before
		// reconnecting. This includes 410 Gone: a resync only diffs against the current
		// state, so buffered events (e.g. of short-lived objects) would be lost.
		bufMu.Lock()
		hasPending := buf.Len() > 0
		lastSeenRV := buf.LastRV()
		opaqueWatch = opaqueWatch || buf.Opaque()
		bookmarkDue := time.Since(lastBookmarkFlush) >= bookmarkEvery ||
			(r.cfg.StaleTTL > 0 && time.Since(lastCommit) >= r.cfg.StaleTTL/3)
		bufMu.Unlock()
		if hasPending {
			if fErr := flush(false); fErr != nil {
				return fErr
			}
		} else {
			if lastSeenRV != "" {
				// Carry forward latest bookmark RV in memory for the next WatchFrom
				// without mutating committed cp (preserving optimistic fencing accuracy).
				watchRV = lastSeenRV
			}
			// Only flush a bookmark/heartbeat when the watch ended cleanly; an ERROR
			// frame after HTTP 200 must not renew UpdatedAt and mask staleTTL, and
			// 410 Gone is about to commit a full resync anyway.
			if watchErr == nil && bookmarkDue {
				if fErr := flush(true); fErr != nil {
					return fErr
				}
			}
		}

		if watchErr == nil && watchOpened.Load() {
			healthy()
		}
		if watchErr != nil && !errors.Is(watchErr, k8s.ErrGone) {
			return watchErr
		}
		// Only now has the stream recovered. Clearing the error any earlier would
		// defeat errorCooldown for failures that recur on every attempt.
		r.clearError(entry.Name, rc)

		// Back off if watches keep ending right away without an error to retry.
		if time.Since(watchStarted) >= min(maxReconnectDelay, r.cfg.WatchTimeout/2) {
			reconnectDelay = 0
		} else {
			reconnectDelay = min(max(2*reconnectDelay, minReconnectDelay), maxReconnectDelay)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(jitteredBackoff(reconnectDelay)):
			}
		}

		if errors.Is(watchErr, k8s.ErrGone) {
			log.Warn("watch returned 410 Gone; performing UID/RV diff resync", "old_rv", watchRV)
			if err := resync("410_gone"); err != nil {
				return err
			}
			watchRV, lastCommit = cp.RV, time.Now()
			continue
		}

		// CRDs can gain fields at any time; pick them up on the next reconnect.
		if rev, err := schema.Revision(ctx, disc, rc.GVK()); err != nil {
			log.Warn("failed to check for openapi schema changes", "err", err)
		} else if rev != "" && rev != schemaRev { // "" while temporarily not served
			return errSchemaChanged
		}
	}
}

// upsertEvents commits coalesced events (at most one per UID) to a mode=upsert table.
func (r *Runner) upsertEvents(
	ctx context.Context,
	store *icebergstore.Store,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	events []batch.Event,
	prevCP *icebergstore.Checkpoint,
	nextCP *icebergstore.Checkpoint,
) error {
	var dataEvents []batch.Event
	deleteUIDs := make([]string, 0, len(events))
	for _, ev := range events {
		if ev.UID != "" {
			deleteUIDs = append(deleteUIDs, ev.UID)
		}
		if ev.Op != batch.OpDeleted {
			dataEvents = append(dataEvents, ev)
		}
	}
	var dataRecs []arrow.RecordBatch
	if len(dataEvents) > 0 {
		rec, err := enc.Encode(cluster, nextCP.UpdatedAt, dataEvents)
		if err != nil {
			return err
		}
		defer rec.Release()
		dataRecs = []arrow.RecordBatch{rec}
	}
	nextCP.OpaqueMicros = enc.OpaqueClock()
	_, err := store.UpsertWithCheckpoint(ctx, ident, cluster, dataRecs, deleteUIDs, prevCP, *nextCP)
	return err
}
