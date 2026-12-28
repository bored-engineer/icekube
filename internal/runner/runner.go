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
	"net/http"
	"reflect"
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
	reconciled      atomic.Bool
	assigned        atomic.Int64
	openWatches     atomic.Int64
	cfg             *config.Config
	store           *icebergstore.Store
	logger          *slog.Logger
	reloadCh        <-chan struct{}
	resyncSlots     chan struct{}
	leaseDiscoverer *shard.LeasePeerDiscoverer

	// reprobeInterval is how often cluster discovery is refreshed.
	reprobeInterval time.Duration
	// staleGrace is how long requests must keep failing, on top of the checkpoint
	// being older than staleTTL, before objects are tombstoned. Without it a single
	// failed request after a long icekube outage would delete a healthy cluster.
	staleGrace time.Duration
	mu         sync.Mutex // guards clusters; held for the whole of a reconcile
	clusters   map[string]*activeCluster
	// membership tracks all configured names. The value remembers whether
	// this shard served the cluster, even after handing it off.
	membership map[string]bool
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

// Ready distinguishes a reconciled shard without work from one whose
// assigned clusters have no accepted watches.
func (r *Runner) Ready() bool {
	return r.reconciled.Load() && (r.assigned.Load() == 0 || r.openWatches.Load() > 0)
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
				if len(peers) == 0 {
					r.reconciled.Store(false)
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
		r.reconcileSnapshot(workCtx, all, names, peers)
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
		if err := icebergstore.ValidateResourceTable(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay(), rc.ResourceID(), rc.EffectiveClusterBuckets()); err != nil {
			r.logger.Error("skipping stale cleanup", "err", err)
			continue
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

func (r *Runner) reconcileSnapshot(parentCtx context.Context, all map[string]config.ClusterEntry, names map[string]bool, peers []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	self := r.selfPeer()

	desired := make(map[string]config.ClusterEntry)
	for name, entry := range all {
		if shard.Owner(name, peers) == self {
			desired[name] = entry
		}
	}

	// A removal can arrive after the previous owner stopped and before
	// the next owner starts. Compare full snapshots, including unresolved
	// contexts, independently of the worker set.
	for name, served := range r.membership {
		if !names[name] && (served || shard.Owner(name, peers) == self) {
			r.removed[name] = true
		}
	}
	next := make(map[string]bool, len(names))
	for name := range names {
		_, wasRunning := r.clusters[name]
		_, assigned := desired[name]
		next[name] = r.membership[name] || wasRunning || assigned
	}
	r.membership = next

	// Stop removed or modified clusters, canceling all before waiting for any.
	var stopping []string
	for name, act := range r.clusters {
		entry, stillDesired := desired[name]
		if !stillDesired || entry.Fingerprint != act.fingerprint || (act.ctx != nil && act.ctx.Err() != nil) {
			stillInKubeconfig := names[name]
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
	// synthesize DELETED tombstones (_icekube_synthetic=true) for all remaining live objects.
	for name := range r.removed {
		if names[name] {
			delete(r.removed, name)
			continue
		}
		// The worker that observed removal owns this retry even after a
		// rebalance. The new owner may never have seen the cluster. The
		// checkpoint fences overlapping cleanup and returning writers.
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
	r.assigned.Store(int64(len(r.clusters)))
	r.reconciled.Store(parentCtx.Err() == nil)
	metrics.ActiveClusters.Set(float64(len(r.clusters)))
}

func (r *Runner) stopAll() {
	r.reconciled.Store(false)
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

// tombstoneRemovedCluster emits synthetic DELETED tombstones (_icekube_synthetic=true)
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
		if err := icebergstore.ValidateResourceTable(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay(), rc.ResourceID(), rc.EffectiveClusterBuckets()); err != nil {
			r.logger.Error("skipping stale cleanup", "err", err)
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
	if err := icebergstore.ValidateResourceTable(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay(), rc.ResourceID(), rc.EffectiveClusterBuckets()); err != nil {
		return fmt.Errorf("refusing cluster cleanup: %w", err)
	}
	store := r.store.Bind(tbl)
	if rc.IsUpsert() {
		if err := store.DeleteClusterAt(ctx, tbl, cluster); icebergstore.IsNotFound(err) {
			return nil
		} else if err != nil {
			return fmt.Errorf("delete cluster partition: %w", err)
		}
		metrics.SyntheticDeletesTotal.WithLabelValues(reason).Inc()
		log.Info("deleted cluster partition from upsert table", "table", ident)
		return nil
	}
	live, err := store.ScanLiveUIDs(ctx, ident, cluster)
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
			if _, err := store.AppendWithCheckpoint(ctx, ident, cluster, nil, prevCP, nextCP); err != nil {
				return fmt.Errorf("reset checkpoint in %v: %w", ident, err)
			}
		}
		return nil
	}

	// Each tombstone reuses the _icekube_rv of the row it supersedes (winning by its later
	// _icekube_ts). These objects may still exist: if the cluster comes back, the resync
	// re-adds them at that same or a higher _icekube_rv, which must supersede the tombstone.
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
	_, commitErr := store.AppendWithCheckpoint(ctx, ident, cluster, []arrow.RecordBatch{rec}, prevCP, nextCP)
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
// the cluster identity and _icekube_rv offset from prev (which may be nil). Its UpdatedAt
// is the _icekube_ts for rows committed with it.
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

// Cluster reachability has its own grace period. A stream retry can fail
// before it reaches the watch endpoint, for example while loading OpenAPI.
func (r *Runner) probeCluster(ctx context.Context, entry config.ClusterEntry, hc *http.Client) (*k8s.ClusterProbe, error) {
	probe, err := k8s.ProbeClusterWithClient(ctx, entry.RestConfig, hc, entry.Name, entry.ClusterName, entry.RawCluster, r.cfg.ProbeTimeout)
	key := config.ResourceConfig{}
	if err == nil {
		r.clearError(entry.Name, key)
		r.markHealthy(entry.Name, key)
	} else if ctx.Err() == nil {
		r.recordErrorIfNeeded(ctx, entry.Name, key, "probe", err)
		if r.sourceStale(entry.Name, key, err) {
			r.enforceStaleTTL(ctx, entry.Name, r.cfg.Resources)
		}
	}
	return probe, err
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

	// Share one HTTP client and discovery client per cluster across probes, OpenAPI
	// discovery, and all resource streams so they multiplex over one HTTP/2 connection,
	// share cached tokens, and coalesce concurrent OpenAPI index fetches.
	var (
		hc   *http.Client
		disc discovery.DiscoveryInterface
	)
	if entry.RestConfig != nil {
		var err error
		hc, err = rest.HTTPClientFor(entry.RestConfig)
		if err != nil {
			log.Error("failed to build cluster HTTP client", "err", err)
			return
		}
		disc, err = discovery.NewDiscoveryClientForConfigAndClient(entry.RestConfig, hc)
		if err != nil {
			log.Error("failed to build cluster discovery client", "err", err)
			return
		}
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
		probe, err = r.probeCluster(ctx, entry, hc)
		if err == nil {
			break
		}
		reason, httpStatus := classifyError(err)
		if reason == "timeout" || httpStatus == 401 || httpStatus == 403 {
			backoff = max(backoff, min(2*time.Minute, maxBackoff))
		}
		log.Error("cluster probe failed; retrying", "err", err, "reason", reason, "http_status", httpStatus, "backoff", backoff)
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
	started := make(map[int]streamWorker, len(r.cfg.Resources))
	// Retry recording the probe on reprobeInterval if writing to icekube_clusters failed.
	updated := !r.startSupportedStreamsWithClients(ctx, entry, hc, disc, probe, true, started, &wg, log)

	// CRDs may be installed, or failed API groups recover, after the first probe.
	for {
		retry := time.After(jitteredBackoff(r.reprobeInterval))
		select {
		case <-ctx.Done():
			return
		case entry = <-updates:
			updated = true
		case <-retry:
		}
		next, err := r.probeCluster(ctx, entry, hc)
		if err != nil {
			log.Warn("cluster re-probe failed; retrying", "err", err)
			continue
		}
		changed := !reflect.DeepEqual(probe.Version, next.Version) || !reflect.DeepEqual(probe.APIGroups, next.APIGroups)
		probe = next
		updated = !r.startSupportedStreamsWithClients(ctx, entry, hc, disc, probe, updated || changed, started, &wg, log)
	}
}

type streamWorker struct {
	kind   string
	cancel context.CancelFunc
	done   chan struct{}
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
	started map[int]streamWorker,
	wg *sync.WaitGroup,
	log *slog.Logger,
) bool {
	return r.startSupportedStreamsWithClients(ctx, entry, nil, nil, probe, record, started, wg, log)
}

func (r *Runner) startSupportedStreamsWithClients(
	ctx context.Context,
	entry config.ClusterEntry,
	hc *http.Client,
	disc discovery.DiscoveryInterface,
	probe *k8s.ClusterProbe,
	record bool,
	started map[int]streamWorker,
	wg *sync.WaitGroup,
	log *slog.Logger,
) bool {
	if len(probe.FailedGroupVersions) > 0 {
		log.Warn("discovery failed for some API groups", "groups", probe.FailedGroupVersions)
	}
	var (
		activeResources []int
		supportedNames  []string
		skippedNames    []string
		unserved        []config.ResourceConfig
	)
	for i, resCfg := range r.cfg.Resources {
		gvr := resCfg.GVR()
		gvrStr := fmt.Sprintf("%s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
		discRes, ok := probe.SupportsListWatch(gvr)
		worker, running := started[i]
		if running && ok && discRes.Kind != "" && worker.kind != discRes.Kind {
			worker.cancel()
			<-worker.done
			delete(started, i)
			running = false
		}
		if ok && resCfg.Kind != "" && discRes.Kind != "" && resCfg.Kind != discRes.Kind {
			err := fmt.Errorf("configured kind %q differs from discovered kind %q for %s", resCfg.Kind, discRes.Kind, gvrStr)
			log.Error("skipping mismatched resource", "err", err)
			r.recordErrorIfNeeded(ctx, entry.Name, resCfg, "discovery", err)
			skippedNames = append(skippedNames, gvrStr)
			continue
		}
		if !ok {
			skippedNames = append(skippedNames, gvrStr)
			// A failed group or a change in advertised verbs is not evidence
			// that the resource was removed. Preserve any running watch.
			_, failed := probe.FailedGroupVersions[gvr.GroupVersion()]
			_, present := probe.Resources[gvr]
			if failed || present {
				if !running {
					r.markHealthy(entry.Name, resCfg)
				}
				continue
			}
			if running {
				worker.cancel()
				<-worker.done
				delete(started, i)
				// Start the absence window only after the stream has stopped.
				r.markHealthy(entry.Name, resCfg)
			}
			if r.failingPersistently(entry.Name, resCfg) {
				unserved = append(unserved, resCfg)
			}
			continue
		}
		if !running {
			r.markHealthy(entry.Name, resCfg)
		}
		supportedNames = append(supportedNames, gvrStr)
		if running {
			continue
		}
		activeResources = append(activeResources, i)
	}
	r.enforceStaleTTL(ctx, entry.Name, unserved)
	if len(activeResources) == 0 && !record {
		return true
	}

	for _, i := range activeResources {
		rc := r.cfg.Resources[i]
		if rc.Kind == "" {
			rc.Kind = probe.Resources[rc.GVR()].Kind
		}
		streamCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		started[i] = streamWorker{rc.Kind, cancel, done}
		wg.Go(func() {
			defer close(done)
			defer cancel()
			r.runStreamLoopWithClients(streamCtx, entry, hc, disc, rc)
		})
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

func (r *Runner) errorKey(cluster string, rc config.ResourceConfig) string {
	return fmt.Sprintf("%s|%s/%s/%s|%s", cluster, rc.Group, rc.Version, rc.Resource, rc.TableName)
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

// sourceStale requires consecutive availability failures. Any unrelated
// failure breaks the grace period, even when the checkpoint is already old.
func (r *Runner) sourceStale(cluster string, rc config.ResourceConfig, err error) bool {
	if !k8s.IsUnavailable(err) {
		r.markHealthy(cluster, rc)
		return false
	}
	return r.failingPersistently(cluster, rc)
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
