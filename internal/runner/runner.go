package runner

import (
	"cmp"
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/table"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/k8s"
	"github.com/bored-engineer/icekube/internal/metrics"
	"github.com/bored-engineer/icekube/internal/schema"
	"github.com/bored-engineer/icekube/internal/shard"
)

type activeCluster struct {
	ctx         context.Context
	fingerprint string
	metadata    string
	updates     chan config.ClusterEntry // of the metadata
	cancel      context.CancelFunc
	done        chan struct{}
}

// Runner manages dynamic kubeconfig reloading, Rendezvous Hashing cluster
// assignment, and per-(cluster, GVK) streaming workers.
type Runner struct {
	cfg             *config.Config
	store           *icebergstore.Store
	logger          *slog.Logger
	reloadCh        <-chan struct{}
	resyncSlots     chan struct{}
	leaseDiscoverer *shard.LeasePeerDiscoverer

	// reprobeInterval is how often clusters with skipped resources are re-probed.
	reprobeInterval time.Duration
	// staleGrace is how long requests must keep failing, on top of the checkpoint
	// being older than staleTTL, before objects are tombstoned. Without it a single
	// failed request after a long icekube outage would delete a healthy cluster.
	staleGrace time.Duration
	mu         sync.Mutex // guards clusters; held for the whole of a reconcile
	clusters   map[string]*activeCluster
	// removed holds clusters gone from the kubeconfig that still have objects to
	// tombstone (guarded by mu). Without staleTTL nothing else would retry them.
	removed           map[string]bool
	removedRetry      time.Duration
	removedRetryTimer *time.Timer // at most one, however many clusters are left

	// stateMu guards the desired-state inputs. It is only ever held briefly so
	// Lease renewal never waits for a reconcile.
	stateMu     sync.Mutex
	lastAll     map[string]config.ClusterEntry
	configured  map[string]bool
	activePeers []string
	leaseCtx    context.Context
	cancelLease context.CancelFunc
	reconcileCh chan struct{} // capacity 1: a pending request covers later changes

	errMu         sync.Mutex
	lastErrors    map[string]reportedError
	failingSince  map[string]time.Time // first failure since the last success
	errorCooldown time.Duration
}

type reportedError struct {
	phase      string
	reason     string
	httpStatus int32
	at         time.Time
}

// New creates a new Runner.
func New(cfg *config.Config, store *icebergstore.Store, logger *slog.Logger) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	slots := cfg.MaxConcurrentResyncs
	if slots <= 0 {
		slots = config.DefaultMaxConcurrentResyncs
	}
	return &Runner{
		resyncSlots:     make(chan struct{}, slots),
		cfg:             cfg,
		store:           store,
		logger:          logger,
		reprobeInterval: cmp.Or(cfg.ReprobeInterval, config.DefaultReprobeInterval),
		staleGrace:      cmp.Or(cfg.StaleGrace, config.DefaultStaleGrace),
		clusters:        make(map[string]*activeCluster),
		removed:         make(map[string]bool),
		removedRetry:    time.Minute,
		activePeers:     shard.StatefulSetPeers(cfg.Shard.Count),
		reconcileCh:     make(chan struct{}, 1),
		lastErrors:      make(map[string]reportedError),
		failingSince:    make(map[string]time.Time),
		errorCooldown:   cmp.Or(cfg.ErrorInterval, config.DefaultErrorInterval),
	}
}

// SetReloadCh configures an optional channel (e.g., SIGHUP) to force kubeconfig reload.
func (r *Runner) SetReloadCh(ch <-chan struct{}) {
	r.reloadCh = ch
}

// SetLeaseDiscoverer configures optional Lease-based dynamic peer discovery for Deployment HA mode.
func (r *Runner) SetLeaseDiscoverer(d *shard.LeasePeerDiscoverer) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.leaseDiscoverer = d
	if d != nil && d.Self != "" {
		// Unknown until the first discovery. Assuming to be alone would make every
		// starting pod briefly take over the clusters of all others.
		r.activePeers = nil
	}
}

// Run watches the kubeconfig on disk and keeps cluster workers reconciled until
// ctx is canceled, then gracefully shuts down all active streams and peer Leases.
func (r *Runner) Run(ctx context.Context) error {
	// Also stops the Lease heartbeat if the kubeconfig watcher fails, so that the
	// error is returned (and the pod restarted) instead of idling forever.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var leaseDone chan struct{}
	if r.leaseDiscoverer != nil {
		leaseDone = make(chan struct{})
		go func() {
			defer close(leaseDone)
			_ = r.leaseDiscoverer.Run(ctx, func(peers []string) {
				r.stateMu.Lock()
				if len(peers) == 0 {
					if r.cancelLease != nil {
						r.cancelLease()
					}
					r.leaseCtx = nil
				} else if r.leaseCtx == nil {
					r.leaseCtx, r.cancelLease = context.WithCancel(ctx)
				}
				r.activePeers = peers
				r.stateMu.Unlock()
				r.requestReconcile()
			})
		}()
	}

	reconcileDone := make(chan struct{})
	go func() {
		defer close(reconcileDone)
		r.reconcileLoop(ctx)
	}()

	onClusters := func(allClusters map[string]config.ClusterEntry, names map[string]bool) {
		r.stateMu.Lock()
		r.lastAll, r.configured = allClusters, names
		r.stateMu.Unlock()
		r.requestReconcile()
	}
	err := r.watchClusters(ctx, onClusters)

	cancel()
	<-reconcileDone
	r.stopAll()
	if leaseDone != nil {
		<-leaseDone
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// watchClusters reports the clusters to stream until ctx is done: those of the kubeconfig
// or, if none is set, only the one that the pod runs in.
func (r *Runner) watchClusters(ctx context.Context, onChange func(map[string]config.ClusterEntry, map[string]bool)) error {
	if r.cfg.Kubeconfig == "" {
		entry, err := config.InCluster(r.cfg.ClusterName)
		if err != nil {
			return err
		}
		r.logger.Info("no kubeconfig is set; streaming the cluster of this pod", "cluster", entry.Name, "server", entry.RestConfig.Host)
		onChange(map[string]config.ClusterEntry{entry.Name: entry}, map[string]bool{entry.Name: true})
		<-ctx.Done()
		return ctx.Err()
	}
	watcher := &config.KubeconfigWatcher{
		Path:     r.cfg.Kubeconfig,
		Match:    r.cfg.MatchCluster,
		ReloadCh: r.reloadCh,
		Logger:   r.logger,

		PollInterval: r.cfg.KubeconfigPollInterval,
	}
	if r.cfg.RemovalGrace != nil {
		watcher.RemovalGrace = *r.cfg.RemovalGrace
	}
	return watcher.RunWithConfigured(ctx, onChange)
}

// requestReconcile schedules a reconcile without blocking.
func (r *Runner) requestReconcile() {
	select {
	case r.reconcileCh <- struct{}{}:
	default:
	}
}

// reconcileLoop is the only goroutine that reconciles, always against the latest
// kubeconfig and peer set. Running it separately from the Lease heartbeat keeps
// slow shutdowns and tombstone scans from expiring this pod's Lease.
func (r *Runner) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(cmp.Or(r.cfg.OrphanSweepInterval, config.DefaultOrphanSweepInterval))
	defer ticker.Stop()
	swept := false
	for {
		sweep := false
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweep = true
		case <-r.reconcileCh:
		}

		r.stateMu.Lock()
		all, names, peers := r.lastAll, r.configured, r.activePeers
		workCtx := ctx
		if r.leaseCtx != nil {
			workCtx = r.leaseCtx
		}
		r.stateMu.Unlock()
		if len(peers) == 0 {
			r.stopAll()
			continue
		}
		if all == nil {
			continue
		}
		r.reconcileClusters(workCtx, all, peers)
		if sweep || !swept {
			swept = true
			r.sweepOrphanedClusters(workCtx, names, peers)
		}
	}
}

func (r *Runner) selfPeer() string {
	if r.leaseDiscoverer != nil {
		return r.leaseDiscoverer.Self
	}
	return strconv.Itoa(r.cfg.Shard.Ordinal)
}

// sweepOrphanedClusters tombstones clusters that have a checkpoint but are absent
// from the kubeconfig, i.e. that were removed while no worker was running. Another
// icekube deployment may share these tables, so a cluster only counts as orphaned
// once its checkpoint is older than staleTTL.
func (r *Runner) sweepOrphanedClusters(ctx context.Context, names map[string]bool, peers []string) {
	if r.cfg.StaleTTL <= 0 {
		return
	}
	self := r.selfPeer()
	for _, rc := range r.cfg.Resources {
		if ctx.Err() != nil {
			return
		}
		tbl, err := r.store.LoadTable(ctx, rc.EffectiveTableIdent(r.cfg.Catalog.Namespace))
		if err != nil {
			continue // Not created yet, or the catalog is unavailable; retried next sweep.
		}
		for key := range tbl.Properties() {
			cluster, ok := strings.CutPrefix(key, icebergstore.CheckpointPrefix)
			if !ok {
				continue
			}
			if names[cluster] || shard.Owner(cluster, peers) != self {
				continue
			}
			if cp, err := icebergstore.ReadCheckpoint(tbl, cluster); err == nil && r.isStale(cp) {
				if err := r.tombstoneObserved(ctx, tbl, cluster, rc, "cluster_removed"); err != nil {
					r.logger.Error("failed to clean up stale cluster", "cluster", cluster, "resource", rc.Resource, "err", err)
				}
			}
		}
	}
}

// isStale reports whether cp is older than staleTTL and has not already been
// reset by tombstoning.
func (r *Runner) isStale(cp *icebergstore.Checkpoint) bool {
	return r.cfg.StaleTTL > 0 && cp != nil && !cp.Retired && !cp.UpdatedAt.IsZero() &&
		time.Since(cp.UpdatedAt) >= r.cfg.StaleTTL
}

func (r *Runner) reconcileClusters(parentCtx context.Context, all map[string]config.ClusterEntry, peers []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	self := r.selfPeer()

	desired := make(map[string]config.ClusterEntry)
	for name, entry := range all {
		if shard.Owner(name, peers) == self {
			desired[name] = entry
		}
	}

	// Stop removed or modified clusters, canceling all before waiting for any.
	var stopping []string
	for name, act := range r.clusters {
		entry, stillDesired := desired[name]
		if !stillDesired || entry.Fingerprint != act.fingerprint || (act.ctx != nil && act.ctx.Err() != nil) {
			_, stillInKubeconfig := all[name]
			r.logger.Info("stopping cluster workers",
				"cluster", name,
				"removed_from_kubeconfig", !stillInKubeconfig,
				"rebalanced", stillInKubeconfig && !stillDesired,
			)
			act.cancel()
			stopping = append(stopping, name)
			if !stillInKubeconfig {
				r.removed[name] = true
			}
		}
	}
	for _, name := range stopping {
		<-r.clusters[name].done
		delete(r.clusters, name)
	}

	// For clusters actually removed from kubeconfig (not merely rebalanced to another shard),
	// synthesize DELETED tombstones (__synthetic=true) for all remaining live objects.
	for name := range r.removed {
		if _, returned := all[name]; returned {
			delete(r.removed, name)
			continue
		}
		if shard.Owner(name, peers) != self {
			continue // Kept in case this shard becomes the owner again.
		}
		if err := r.tombstoneRemovedCluster(parentCtx, name); err != nil {
			r.logger.Error("failed to clean up removed cluster; retrying", "cluster", name, "retry_in", r.removedRetry, "err", err)
			if r.removedRetryTimer != nil {
				r.removedRetryTimer.Stop()
			}
			r.removedRetryTimer = time.AfterFunc(r.removedRetry, r.requestReconcile)
			continue
		}
		delete(r.removed, name)
	}

	// Start newly added or restarted clusters.
	for name, entry := range desired {
		if act, running := r.clusters[name]; running {
			if act.updates != nil && entry.Metadata != act.metadata {
				act.metadata = entry.Metadata
				// Only the latest entry matters. Nothing else sends, so this cannot block.
				select {
				case <-act.updates:
				default:
				}
				act.updates <- entry
			}
			continue
		}
		cCtx, cancel := context.WithCancel(parentCtx)
		done := make(chan struct{})
		updates := make(chan config.ClusterEntry, 1)
		r.clusters[name] = &activeCluster{
			ctx:         cCtx,
			fingerprint: entry.Fingerprint,
			metadata:    entry.Metadata,
			updates:     updates,
			cancel:      cancel,
			done:        done,
		}
		r.logger.Info("starting cluster workers", "cluster", name, "resources", len(r.cfg.Resources))
		go r.runCluster(cCtx, entry, updates, done)
	}
	metrics.ActiveClusters.Set(float64(len(r.clusters)))
}

func (r *Runner) stopAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removedRetryTimer != nil {
		r.removedRetryTimer.Stop()
		r.removedRetryTimer = nil
	}
	for name, act := range r.clusters {
		r.logger.Info("shutting down cluster workers", "cluster", name)
		act.cancel()
	}
	for name, act := range r.clusters {
		<-act.done
		delete(r.clusters, name)
	}
	metrics.ActiveClusters.Set(0)
}

// tombstoneRemovedCluster emits synthetic DELETED tombstones (__synthetic=true)
// (or drops the partition in upsert mode) for every live UID belonging to a
// cluster that was removed from kubeconfig. It is safe to repeat after an error.
func (r *Runner) tombstoneRemovedCluster(ctx context.Context, cluster string) error {
	var errs []error
	for _, rc := range r.cfg.Resources {
		ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)
		tbl, err := r.store.LoadTable(ctx, ident)
		if icebergstore.IsNotFound(err) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("load table %v: %w", ident, err))
			continue
		}
		// Being fenced means that another worker is syncing the cluster again.
		if err := r.tombstoneObserved(ctx, tbl, cluster, rc, "cluster_removed"); err != nil && !errors.Is(err, icebergstore.ErrFenced) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// enforceStaleTTL checks whether the last successful sync (checkpoint.UpdatedAt)
// for cluster on each resource in resources has exceeded cfg.StaleTTL, and if so
// synthetically deletes its live objects so unreachable clusters do not leave
// ghost rows indefinitely.
func (r *Runner) enforceStaleTTL(ctx context.Context, cluster string, resources []config.ResourceConfig) {
	if r.cfg.StaleTTL <= 0 || ctx.Err() != nil {
		return
	}
	for _, rc := range resources {
		ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)
		tbl, err := r.store.LoadTable(ctx, ident)
		if err != nil {
			continue
		}
		cp, err := icebergstore.ReadCheckpoint(tbl, cluster)
		if err != nil || !r.isStale(cp) {
			continue
		}
		if err := r.tombstoneObserved(ctx, tbl, cluster, rc, "stale_ttl"); err != nil {
			r.logger.Error("failed to clean up stale cluster", "cluster", cluster, "resource", rc.Resource, "err", err)
		}
	}
}

// tombstoneObserved deletes the live objects of cluster, provided that its
// checkpoint is still the one in tbl.
func (r *Runner) tombstoneObserved(ctx context.Context, tbl *table.Table, cluster string, rc config.ResourceConfig, reason string) error {
	log := r.logger.With("cluster", cluster, "reason", reason)
	ident := tbl.Identifier()
	if err := icebergstore.ValidateTableMode(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay()); err != nil {
		return fmt.Errorf("refusing cluster cleanup: %w", err)
	}
	if rc.IsUpsert() {
		if err := r.store.DeleteClusterAt(ctx, tbl, cluster); icebergstore.IsNotFound(err) {
			return nil
		} else if err != nil {
			return fmt.Errorf("delete cluster partition: %w", err)
		}
		metrics.SyntheticDeletesTotal.WithLabelValues(reason).Inc()
		log.Info("deleted cluster partition from upsert table", "table", ident)
		return nil
	}
	live, err := r.store.ScanLiveUIDs(ctx, ident, cluster)
	if err != nil {
		return fmt.Errorf("scan live UIDs for tombstoning in %v: %w", ident, err)
	}
	prevCP, err := icebergstore.ReadCheckpoint(tbl, cluster)
	if err != nil {
		return fmt.Errorf("read checkpoint for tombstoning in %v: %w", ident, err)
	}
	nextCP := r.nextCheckpoint(prevCP, "")
	nextCP.Retired = true
	if prevCP != nil {
		nextCP.RV = prevCP.RV
	}
	if len(live) == 0 {
		if prevCP != nil && !prevCP.Retired {
			// Nothing to delete, but reset the checkpoint so this is not repeated.
			if _, err := r.store.AppendWithCheckpoint(ctx, ident, cluster, nil, prevCP, nextCP); err != nil {
				return fmt.Errorf("reset checkpoint in %v: %w", ident, err)
			}
		}
		return nil
	}

	// Each tombstone reuses the __rv of the row it supersedes (winning by its later
	// __ts). These objects may still exist: if the cluster comes back, the resync
	// re-adds them at that same or a higher __rv, which must supersede the tombstone.
	uids := slices.Sorted(maps.Keys(live))

	events := make([]batch.Event, 0, len(uids))
	for _, uid := range uids {
		events = append(events, batch.Event{
			UID:             uid,
			ResourceVersion: strconv.FormatInt(live[uid], 10),
			Op:              batch.OpDeleted,
			Synthetic:       true,
		})
	}

	enc, err := encoder.NewBatchEncoder(tbl.Schema(), nil)
	if err != nil {
		return fmt.Errorf("create encoder for tombstones in %v: %w", ident, err)
	}
	enc.ResumeOpaqueClock(nextCP.OpaqueMicros)
	rec, err := enc.Encode(cluster, nextCP.UpdatedAt, events)
	if err != nil {
		return fmt.Errorf("encode tombstones in %v: %w", ident, err)
	}

	nextCP.OpaqueMicros = enc.OpaqueClock()
	_, commitErr := r.store.AppendWithCheckpoint(ctx, ident, cluster, []arrow.RecordBatch{rec}, prevCP, nextCP)
	rec.Release()
	if commitErr != nil {
		return fmt.Errorf("commit synthetic DELETED tombstones to %v: %w", ident, commitErr)
	}
	metrics.SyntheticDeletesTotal.WithLabelValues(reason).Inc()
	log.Info("synthesized DELETED tombstones",
		"table", ident,
		"deleted", len(events),
	)
	return nil
}

// maxClockLead bounds how far ahead of this worker's clock rows may be stamped to
// stay behind those of a previous owner, whose clock may have been entirely wrong.
const maxClockLead = time.Hour

// rowTime returns the current time, or one just after prev if that was written by a
// worker whose clock is ahead. Otherwise the changes of an object could end up on
// different sides of midnight in the wrong order, and in the wrong daily snapshot.
func rowTime(prev *icebergstore.Checkpoint) time.Time {
	now := time.Now().UTC().Truncate(time.Microsecond)
	if prev != nil {
		if next := prev.UpdatedAt.UTC().Truncate(time.Microsecond).Add(time.Microsecond); next.After(now) && next.Sub(now) <= maxClockLead {
			return next
		}
	}
	return now
}

// nextCheckpoint returns a checkpoint at rv owned by this worker, carrying over
// the cluster identity and __rv offset from prev (which may be nil). Its UpdatedAt
// is the __ts for rows committed with it.
func (r *Runner) nextCheckpoint(prev *icebergstore.Checkpoint, rv string) icebergstore.Checkpoint {
	next := icebergstore.Checkpoint{RV: rv, Owner: r.cfg.Owner, Generation: crand.Text(), UpdatedAt: rowTime(prev)}
	if prev != nil {
		next.RVOffset, next.ClusterUID = prev.RVOffset, prev.ClusterUID
		next.OpaqueMicros = prev.OpaqueMicros
	}
	return next
}

func jitteredBackoff(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	// +/- 20% jitter to avoid thundering herds across clusters.
	maxJitter := int64(base / 5)
	if maxJitter <= 0 {
		return base
	}
	delta := rand.Int64N(2*maxJitter) - maxJitter
	return base + time.Duration(delta)
}

// runCluster streams a cluster until ctx is done. Entries received from updates only
// differ in metadata, which is recorded without restarting any stream.
func (r *Runner) runCluster(ctx context.Context, entry config.ClusterEntry, updates <-chan config.ClusterEntry, done chan struct{}) {
	defer close(done)
	log := r.logger.With("cluster", entry.Name)

	// Failures from an earlier assignment of this cluster say nothing about now.
	r.markHealthy(entry.Name, config.ResourceConfig{})
	for _, rc := range r.cfg.Resources {
		r.markHealthy(entry.Name, rc)
	}

	// Probe cluster /version and aggregated API discovery (retrying until cluster is reachable).
	var probe *k8s.ClusterProbe
	backoff := time.Second
	maxBackoff := cmp.Or(r.cfg.MaxClusterBackoff, config.DefaultMaxClusterBackoff)
	for {
		if ctx.Err() != nil {
			return
		}
		var err error
		probe, err = k8s.ProbeCluster(ctx, entry.RestConfig, entry.Name, entry.ClusterName, entry.RawCluster, r.cfg.ProbeTimeout)
		if err == nil {
			r.clearError(entry.Name, config.ResourceConfig{})
			r.markHealthy(entry.Name, config.ResourceConfig{})
			break
		}
		reason, httpStatus := classifyError(err)
		if reason == "timeout" || httpStatus == 401 || httpStatus == 403 {
			backoff = max(backoff, min(2*time.Minute, maxBackoff))
		}
		log.Error("cluster probe failed; retrying", "err", err, "reason", reason, "http_status", httpStatus, "backoff", backoff)
		r.recordErrorIfNeeded(ctx, entry.Name, config.ResourceConfig{}, "probe", err)
		if r.failingPersistently(entry.Name, config.ResourceConfig{}) {
			r.enforceStaleTTL(ctx, entry.Name, r.cfg.Resources)
		}
		select {
		case <-ctx.Done():
			return
		case entry = <-updates:
			continue
		case <-time.After(jitteredBackoff(backoff)):
		}
		backoff = min(2*backoff, maxBackoff)
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	started := make(map[int]bool, len(r.cfg.Resources))
	// Retry recording the probe on reprobeInterval if writing to icekube_clusters failed.
	updated := !r.startSupportedStreams(ctx, entry, probe, true, started, &wg, log)

	// CRDs may be installed, or failed API groups recover, after the first probe.
	for {
		var retry <-chan time.Time
		if updated || len(started) < len(r.cfg.Resources) {
			retry = time.After(jitteredBackoff(r.reprobeInterval))
		}
		select {
		case <-ctx.Done():
			return
		case entry = <-updates:
			updated = true
		case <-retry:
		}
		probe, err := k8s.ProbeCluster(ctx, entry.RestConfig, entry.Name, entry.ClusterName, entry.RawCluster, r.cfg.ProbeTimeout)
		if err != nil {
			log.Warn("cluster re-probe failed; retrying", "err", err)
			continue
		}
		updated = !r.startSupportedStreams(ctx, entry, probe, updated, started, &wg, log)
	}
}

// startSupportedStreams starts a stream for every configured resource that probe
// reports as supported (with list+watch) and that is not in started yet (keyed by
// index into cfg.Resources), recording the probe if it started any or record is set.
// It returns false only when recording to icekube_clusters was attempted and failed.
// Objects of resources the cluster no longer serves are subject to staleTTL.
func (r *Runner) startSupportedStreams(
	ctx context.Context,
	entry config.ClusterEntry,
	probe *k8s.ClusterProbe,
	record bool,
	started map[int]bool,
	wg *sync.WaitGroup,
	log *slog.Logger,
) bool {
	if len(probe.FailedGroupVersions) > 0 {
		log.Warn("discovery failed for some API groups", "groups", probe.FailedGroupVersions)
	}
	var (
		activeResources []config.ResourceConfig
		supportedNames  []string
		skippedNames    []string
		unserved        []config.ResourceConfig
	)
	for i, resCfg := range r.cfg.Resources {
		gvr := resCfg.GVR()
		gvrStr := fmt.Sprintf("%s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
		discRes, ok := probe.SupportsListWatch(gvr)
		if !ok {
			skippedNames = append(skippedNames, gvrStr)
			if !started[i] {
				log.Info("skipping unsupported resource on cluster", "gvr", gvrStr)
				if _, inconclusive := probe.FailedGroupVersions[gvr.GroupVersion()]; !inconclusive && r.failingPersistently(entry.Name, resCfg) {
					unserved = append(unserved, resCfg)
				}
			}
			continue
		}
		supportedNames = append(supportedNames, gvrStr)
		if started[i] {
			continue
		}
		started[i] = true
		if resCfg.Kind == "" && discRes.Kind != "" {
			resCfg.Kind = discRes.Kind
		}
		activeResources = append(activeResources, resCfg)
	}
	r.enforceStaleTTL(ctx, entry.Name, unserved)
	if len(activeResources) == 0 && !record {
		return true
	}

	for _, resCfg := range activeResources {
		wg.Add(1)
		go func(rc config.ResourceConfig) {
			defer wg.Done()
			r.runStreamLoop(ctx, entry, rc)
		}(resCfg)
	}

	// Clusters take turns to write to this table, which must not delay their streams.
	recorded := true
	if err := r.store.RecordClusterProbe(ctx, r.cfg.Catalog.Namespace, r.cfg.Owner, probe, supportedNames, skippedNames); err != nil {
		recorded = false
		log.Error("failed to record cluster probe to icekube_clusters", "err", err)
	} else {
		gitVer := ""
		if probe.Version != nil {
			gitVer = probe.Version.GitVersion
		}
		log.Info("recorded cluster probe",
			"version", gitVer,
			"api_groups", len(probe.APIGroups),
			"supported_resources", len(supportedNames),
			"skipped_resources", len(skippedNames),
		)
	}
	return recorded
}

func (r *Runner) runStreamLoop(ctx context.Context, entry config.ClusterEntry, rc config.ResourceConfig) {
	log := r.logger.With("cluster", entry.Name, "resource", rc.Resource, "group", rc.Group, "version", rc.Version)
	ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)

	maxBackoff := cmp.Or(r.cfg.MaxStreamBackoff, config.DefaultMaxStreamBackoff)
	maxClusterBackoff := cmp.Or(r.cfg.MaxClusterBackoff, config.DefaultMaxClusterBackoff)
	backoff := min(time.Second, maxBackoff)
	failures := 0 // since the stream last ran healthily
	for {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		err := r.runStreamOnce(ctx, entry, rc, ident, log)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= 30*time.Second {
			backoff, failures = min(time.Second, maxBackoff), 0
		}
		if errors.Is(err, errSchemaChanged) {
			log.Info("cluster openapi schema changed; restarting stream")
			backoff, failures = min(time.Second, maxBackoff), 0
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
			if r.failingPersistently(entry.Name, rc) {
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

func (r *Runner) errorKey(cluster string, rc config.ResourceConfig) string {
	return fmt.Sprintf("%s|%s/%s/%s", cluster, rc.Group, rc.Version, rc.Resource)
}

func (r *Runner) clearError(cluster string, rc config.ResourceConfig) {
	r.errMu.Lock()
	delete(r.lastErrors, r.errorKey(cluster, rc))
	r.errMu.Unlock()
}

// markHealthy records that the cluster is serving rc (or, for a zero rc, probes).
func (r *Runner) markHealthy(cluster string, rc config.ResourceConfig) {
	r.errMu.Lock()
	delete(r.failingSince, r.errorKey(cluster, rc))
	r.errMu.Unlock()
}

// failingPersistently records a failure and reports whether failures have gone on
// for staleGrace without a success in between.
func (r *Runner) failingPersistently(cluster string, rc config.ResourceConfig) bool {
	key := r.errorKey(cluster, rc)
	r.errMu.Lock()
	defer r.errMu.Unlock()
	since, ok := r.failingSince[key]
	if !ok {
		since = time.Now()
		r.failingSince[key] = since
	}
	return time.Since(since) >= min(r.staleGrace, r.cfg.StaleTTL)
}

func (r *Runner) recordErrorIfNeeded(ctx context.Context, cluster string, rc config.ResourceConfig, phase string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	reason, httpStatus := classifyError(err)
	metrics.StreamErrorsTotal.WithLabelValues(phase, reason).Inc()
	key := r.errorKey(cluster, rc)
	now := time.Now().UTC()

	r.errMu.Lock()
	prev, exists := r.lastErrors[key]
	shouldRecord := !exists ||
		prev.phase != phase ||
		prev.reason != reason ||
		prev.httpStatus != httpStatus ||
		now.Sub(prev.at) >= r.errorCooldown
	if shouldRecord {
		r.lastErrors[key] = reportedError{
			phase:      phase,
			reason:     reason,
			httpStatus: httpStatus,
			at:         now,
		}
	}
	r.errMu.Unlock()

	if !shouldRecord {
		return
	}
	rec := icebergstore.ErrorRecord{
		Cluster:    cluster,
		TS:         now,
		Owner:      r.cfg.Owner,
		Group:      rc.Group,
		Version:    rc.Version,
		Resource:   rc.Resource,
		Kind:       rc.Kind,
		Phase:      phase,
		Reason:     reason,
		HTTPStatus: httpStatus,
		Message:    err.Error(),
	}
	if recErr := r.store.RecordError(ctx, r.cfg.Catalog.Namespace, rec); recErr != nil {
		r.logger.Warn("failed to record error to icekube_errors", "cluster", cluster, "resource", rc.Resource, "err", recErr)
	}
}

func classifyError(err error) (reason string, httpStatus int32) {
	if errors.Is(err, icebergstore.ErrFenced) {
		return "fenced", 0
	}
	if errors.Is(err, icebergstore.ErrDayClosed) {
		return "day_closed", 0
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout", 0
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout", 0
	}
	var httpErr *k8s.HTTPError
	if errors.As(err, &httpErr) {
		return reasonFromStatus(httpErr.StatusCode), int32(httpErr.StatusCode)
	}
	var statusErr *apierrors.StatusError
	if errors.As(err, &statusErr) {
		code := int(statusErr.ErrStatus.Code)
		return reasonFromStatus(code), int32(code)
	}
	return "unknown", 0
}

func reasonFromStatus(code int) string {
	switch code {
	case 401:
		return "unauthorized"
	case 403:
		return "forbidden"
	case 404:
		return "not_found"
	case 429:
		return "rate_limited"
	default:
		if code >= 500 {
			return "server_error"
		}
		return "http_error"
	}
}

// errSchemaChanged ends a stream so that it restarts with the new schema.
var errSchemaChanged = errors.New("openapi schema changed")

const minReconnectDelay = 100 * time.Millisecond

func (r *Runner) runStreamOnce(
	ctx context.Context,
	entry config.ClusterEntry,
	rc config.ResourceConfig,
	ident []string,
	log *slog.Logger,
) error {
	metrics.ActiveStreams.Inc()
	defer metrics.ActiveStreams.Dec()

	discCfg := rest.CopyConfig(entry.RestConfig)
	discCfg.Timeout = r.cfg.ProbeTimeout
	if discCfg.Timeout <= 0 {
		discCfg.Timeout = config.DefaultProbeTimeout
	}
	disc, err := discovery.NewDiscoveryClientForConfig(discCfg)
	if err != nil {
		return fmt.Errorf("create discovery client: %w", err)
	}

	// Read the revision first: if the schema changes in between, it is refetched.
	schemaRev, err := schema.Revision(ctx, disc, rc.GVK())
	if err != nil {
		return fmt.Errorf("fetch openapi index: %w", err)
	}
	iceSchema, err := schema.FetchGVKSchema(ctx, disc, rc.GVK())
	if err != nil {
		return fmt.Errorf("fetch openapi schema: %w", err)
	}

	tbl, err := r.store.EnsureResourceTable(ctx, ident, iceSchema, rc.ShouldPartitionByDay(), rc.EffectiveMode())
	if err != nil {
		return fmt.Errorf("ensure iceberg table: %w", err)
	}
	if !rc.IsUpsert() {
		if err := r.store.EnsureCurrentStateView(ctx, ident, tbl.Schema()); err != nil {
			log.Warn("failed to ensure current-state iceberg view", "table", ident, "err", err)
		}
	}

	gvkLabel := rc.GVK().String()
	protoDesc := encoder.DescriptorForGVK(rc.GVK())
	preferJSON := rc.PreferJSON
	if !preferJSON && protoDesc == nil {
		preferJSON = true
	} else if !preferJSON {
		if missing := encoder.FindMissingProtoFields(iceSchema, protoDesc); len(missing) > 0 {
			log.Warn("cluster openapi schema has fields missing from compiled protobuf descriptor; falling back to JSON",
				"missing_fields", missing)
			preferJSON = true
		}
	}

	enc, err := encoder.NewBatchEncoder(tbl.Schema(), protoDesc)
	if err != nil {
		return err
	}

	enc.SetGVK(rc.GVK())

	client, err := k8s.NewStreamClient(entry.RestConfig, preferJSON)
	if err != nil {
		return err
	}
	client.SetTimeouts(r.cfg.ListPageTimeout, r.cfg.WatchTimeout)
	client.SetListPageSize(r.cfg.ListPageSize)
	var watchOpened atomic.Bool // whether the server accepted the current watch
	client.SetOnWatchOpen(func() {
		watchOpened.Store(true)
	})

	cp, err := icebergstore.ReadCheckpoint(tbl, entry.Name)
	if err != nil {
		return err
	}

	// synced is set while cp comes from a List that was just completed.
	synced := false
	resync := func(reason string) error {
		metrics.ResyncTotal.WithLabelValues(gvkLabel, reason).Inc()
		next, err := r.resyncFullList(ctx, client, enc, ident, entry.Name, rc, cp, log)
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
			if rv := batch.ParseRV(serverRV); cp.OpaqueMicros == 0 && rv > 0 && rv < batch.ParseRV(watchRV) {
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
			if lastRV == "" {
				lastRV = watchRV
			}
			// Without events or newer bookmarks, still renew UpdatedAt well within
			// staleTTL so that a quiet stream is not mistaken for a dead one.
			heartbeat := r.cfg.StaleTTL > 0 && watchOpened.Load() && time.Since(lastCommit) >= r.cfg.StaleTTL/3
			bufMu.Unlock()

			if len(events) == 0 {
				if !forceBookmark || (lastRV == curCP.RV && !heartbeat) {
					return nil
				}
				nextCP := r.nextCheckpoint(curCP, lastRV)
				if _, err := r.store.AppendWithCheckpoint(ctx, ident, entry.Name, nil, curCP, nextCP); err != nil {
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

			start := time.Now()
			nextRV := lastRV
			if nextRV == "" {
				nextRV = curCP.RV
			}
			nextCP := r.nextCheckpoint(curCP, nextRV)

			var commitErr error
			if rc.IsUpsert() {
				commitErr = r.upsertEvents(ctx, enc, ident, entry.Name, events, curCP, &nextCP)
			} else {
				rec, err := enc.Encode(entry.Name, nextCP.UpdatedAt, events)
				if err != nil {
					return err
				}
				defer rec.Release()
				nextCP.OpaqueMicros = enc.OpaqueClock()
				_, commitErr = r.store.AppendWithCheckpoint(ctx, ident, entry.Name, []arrow.RecordBatch{rec}, curCP, nextCP)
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
				bufMu.Unlock()
				return nil
			},
		)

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
	_, err := r.store.UpsertWithCheckpoint(ctx, ident, cluster, dataRecs, deleteUIDs, prevCP, *nextCP)
	return err
}

func (r *Runner) resyncFullList(
	ctx context.Context,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
) (*icebergstore.Checkpoint, error) {
	select {
	case r.resyncSlots <- struct{}{}:
		defer func() { <-r.resyncSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	cp, err := r.tryResync(ctx, client, enc, ident, cluster, rc, prevCP, log)
	if errors.Is(err, k8s.ErrWatchListIncomplete) && ctx.Err() == nil {
		// Restart with fresh buffers. WatchList may already have delivered items.
		cp, err = r.tryResync(ctx, client, enc, ident, cluster, rc, prevCP, log)
	}
	if errors.Is(err, k8s.ErrListExpired) {
		// Paging took longer than etcd keeps old revisions, and would again.
		log.Warn("list expired before its last page; retrying without pagination")
		client.DisablePaging()
		cp, err = r.tryResync(ctx, client, enc, ident, cluster, rc, prevCP, log)
	}
	return cp, err
}

func (r *Runner) tryResync(
	ctx context.Context,
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
) (*icebergstore.Checkpoint, error) {
	if rc.IsUpsert() {
		var prevOpaque int64
		if prevCP != nil {
			prevOpaque = prevCP.OpaqueMicros
		}
		enc.SetOpaqueClock(prevOpaque)
		return r.resyncUpsertOverwrite(ctx, client, enc, ident, cluster, rc, prevCP, log)
	}

	// Append-only mode: scan the known objects (__uid, __rv, __op) of this cluster so we emit
	// only diffs (ADDED/MODIFIED) plus synthetic DELETED tombstones for offline deletes.
	known, err := r.store.ScanClusterState(ctx, ident, cluster)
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
	cp, err := r.resyncDiff(ctx, client, enc, ident, cluster, rc, known, prevCP, nextCP, log)
	if errors.Is(err, errRVRegressed) {
		// Lift all new rows above every existing one so that they supersede them.
		nextCP.RVOffset = known.MaxRV
		log.Warn("cluster resourceVersions went backwards; raising __rv offset", "rv_offset", nextCP.RVOffset)
		cp, err = r.resyncDiff(ctx, client, enc, ident, cluster, rc, known, prevCP, nextCP, log)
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
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	known *icebergstore.ClusterState,
	prevCP *icebergstore.Checkpoint,
	nextCP icebergstore.Checkpoint,
	log *slog.Logger,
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
	stage, err := r.store.NewStage(ctx, ident)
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
	client *k8s.StreamClient,
	enc *encoder.BatchEncoder,
	ident []string,
	cluster string,
	rc config.ResourceConfig,
	prevCP *icebergstore.Checkpoint,
	log *slog.Logger,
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
	stage, err := r.store.NewStage(ctx, ident)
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
		if err := r.upsertEvents(ctx, enc, ident, cluster, late.Drain(), &overwriteCP, &nextCP); err != nil {
			return nil, fmt.Errorf("commit changes during upsert resync rv=%s: %w", listRV, err)
		}
	}

	log.Info("completed upsert partition overwrite resync", "rv", listRV, "objects", count)
	return &nextCP, nil
}
