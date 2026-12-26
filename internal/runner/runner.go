package runner

import (
	"context"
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
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/discovery"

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
	fingerprint string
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
	leaseDiscoverer *shard.LeasePeerDiscoverer

	// reprobeInterval is how often clusters with skipped resources are re-probed.
	reprobeInterval time.Duration

	mu       sync.Mutex // guards clusters; held for the whole of a reconcile
	clusters map[string]*activeCluster

	// stateMu guards the desired-state inputs. It is only ever held briefly so
	// Lease renewal never waits for a reconcile.
	stateMu     sync.Mutex
	lastAll     map[string]config.ClusterEntry
	activePeers []string
	reconcileCh chan struct{} // capacity 1: a pending request covers later changes

	errMu         sync.Mutex
	lastErrors    map[string]reportedError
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
	return &Runner{
		cfg:             cfg,
		store:           store,
		logger:          logger,
		reprobeInterval: 10 * time.Minute,
		clusters:        make(map[string]*activeCluster),
		activePeers:     shard.StatefulSetPeers(cfg.Shard.Count),
		reconcileCh:     make(chan struct{}, 1),
		lastErrors:      make(map[string]reportedError),
		errorCooldown:   15 * time.Minute,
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
		r.activePeers = []string{d.Self}
	}
}

// Run watches the kubeconfig on disk and keeps cluster workers reconciled until
// ctx is canceled, then gracefully shuts down all active streams and peer Leases.
func (r *Runner) Run(ctx context.Context) error {
	var leaseDone chan struct{}
	if r.leaseDiscoverer != nil {
		leaseDone = make(chan struct{})
		go func() {
			defer close(leaseDone)
			_ = r.leaseDiscoverer.Run(ctx, func(peers []string) {
				r.stateMu.Lock()
				r.activePeers = peers
				r.stateMu.Unlock()
				r.requestReconcile()
			})
		}()
	}

	reconcileCtx, stopReconcile := context.WithCancel(ctx)
	defer stopReconcile()
	reconcileDone := make(chan struct{})
	go func() {
		defer close(reconcileDone)
		r.reconcileLoop(reconcileCtx)
	}()

	watcher := &config.KubeconfigWatcher{
		Path:     r.cfg.Kubeconfig,
		Match:    r.cfg.MatchCluster,
		ReloadCh: r.reloadCh,
		Logger:   r.logger,
	}

	err := watcher.Run(ctx, func(allClusters map[string]config.ClusterEntry) {
		r.stateMu.Lock()
		r.lastAll = allClusters
		r.stateMu.Unlock()
		r.requestReconcile()
	})

	stopReconcile()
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

// orphanSweepInterval is how often checkpoints are scanned for clusters that are
// no longer configured anywhere.
const orphanSweepInterval = time.Hour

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
	ticker := time.NewTicker(orphanSweepInterval)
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
		all, peers := r.lastAll, r.activePeers
		r.stateMu.Unlock()
		if all == nil {
			continue
		}
		r.reconcileClusters(ctx, all, peers)
		if sweep || !swept {
			swept = true
			r.sweepOrphanedClusters(ctx, all, peers)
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
func (r *Runner) sweepOrphanedClusters(ctx context.Context, all map[string]config.ClusterEntry, peers []string) {
	if r.cfg.StaleTTL <= 0 {
		return
	}
	self := r.selfPeer()
	for _, rc := range r.cfg.Resources {
		if ctx.Err() != nil {
			return
		}
		tbl, err := r.store.Catalog().LoadTable(ctx, rc.EffectiveTableIdent(r.cfg.Catalog.Namespace))
		if err != nil {
			continue // Not created yet, or the catalog is unavailable; retried next sweep.
		}
		for key := range tbl.Properties() {
			cluster, ok := strings.CutPrefix(key, icebergstore.CheckpointPrefix)
			if !ok {
				continue
			}
			if _, configured := all[cluster]; configured || shard.Owner(cluster, peers) != self {
				continue
			}
			if cp, err := icebergstore.ReadCheckpoint(tbl, cluster); err == nil && r.isStale(cp) {
				r.tombstoneResource(ctx, cluster, rc, "cluster_removed")
			}
		}
	}
}

// isStale reports whether cp is older than staleTTL and has not already been
// reset by tombstoning.
func (r *Runner) isStale(cp *icebergstore.Checkpoint) bool {
	return r.cfg.StaleTTL > 0 && cp != nil && cp.RV != "" && !cp.UpdatedAt.IsZero() &&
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

	// Stop removed or modified clusters.
	var removedClusters []string
	for name, act := range r.clusters {
		entry, stillDesired := desired[name]
		if !stillDesired || entry.Fingerprint != act.fingerprint {
			_, stillInKubeconfig := all[name]
			r.logger.Info("stopping cluster workers",
				"cluster", name,
				"removed_from_kubeconfig", !stillInKubeconfig,
				"rebalanced", stillInKubeconfig && !stillDesired,
			)
			act.cancel()
			<-act.done
			delete(r.clusters, name)
			if !stillInKubeconfig {
				removedClusters = append(removedClusters, name)
			}
		}
	}

	// For clusters actually removed from kubeconfig (not merely rebalanced to another shard),
	// synthesize DELETED tombstones (__synthetic=true) for all remaining live objects.
	for _, name := range removedClusters {
		r.tombstoneRemovedCluster(parentCtx, name)
	}

	// Start newly added or restarted clusters.
	for name, entry := range desired {
		if _, running := r.clusters[name]; running {
			continue
		}
		cCtx, cancel := context.WithCancel(parentCtx)
		done := make(chan struct{})
		r.clusters[name] = &activeCluster{
			fingerprint: entry.Fingerprint,
			cancel:      cancel,
			done:        done,
		}
		r.logger.Info("starting cluster workers", "cluster", name, "resources", len(r.cfg.Resources))
		go r.runCluster(cCtx, entry, done)
	}
	metrics.ActiveClusters.Set(float64(len(r.clusters)))
}

func (r *Runner) stopAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, act := range r.clusters {
		r.logger.Info("shutting down cluster workers", "cluster", name)
		act.cancel()
		<-act.done
		delete(r.clusters, name)
	}
	metrics.ActiveClusters.Set(0)
}

// tombstoneRemovedCluster emits synthetic DELETED tombstones (__synthetic=true)
// (or drops the partition in upsert mode) for every live UID belonging to a
// cluster that was removed from kubeconfig.
func (r *Runner) tombstoneRemovedCluster(ctx context.Context, cluster string) {
	for _, rc := range r.cfg.Resources {
		r.tombstoneResource(ctx, cluster, rc, "cluster_removed")
	}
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
		tbl, err := r.store.Catalog().LoadTable(ctx, ident)
		if err != nil {
			continue
		}
		cp, err := icebergstore.ReadCheckpoint(tbl, cluster)
		if err != nil || !r.isStale(cp) {
			continue
		}
		r.tombstoneResource(ctx, cluster, rc, "stale_ttl")
	}
}

func (r *Runner) tombstoneResource(ctx context.Context, cluster string, rc config.ResourceConfig, reason string) {
	log := r.logger.With("cluster", cluster, "reason", reason)
	ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)
	if rc.IsUpsert() {
		if err := r.store.DeleteCluster(ctx, ident, cluster); err != nil {
			log.Error("failed to delete cluster partition", "table", ident, "err", err)
		} else {
			metrics.SyntheticDeletesTotal.WithLabelValues(reason).Inc()
			log.Info("deleted cluster partition from upsert table", "table", ident)
		}
		return
	}
	tbl, err := r.store.Catalog().LoadTable(ctx, ident)
	if err != nil {
		return
	}

	live, err := r.store.ScanLiveUIDs(ctx, ident, cluster)
	if err != nil {
		log.Error("failed to scan live UIDs for tombstoning", "table", ident, "err", err)
		return
	}
	if len(live) == 0 {
		return
	}

	prevCP, err := icebergstore.ReadCheckpoint(tbl, cluster)
	if err != nil {
		log.Error("failed to read checkpoint for tombstoning", "table", ident, "err", err)
		return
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
		log.Error("failed to create encoder for tombstones", "table", ident, "err", err)
		return
	}
	rec, err := enc.Encode(cluster, time.Now().UTC(), events)
	if err != nil {
		log.Error("failed to encode tombstones", "table", ident, "err", err)
		return
	}

	// An empty RV forces a full resync if the cluster comes back; resuming the watch
	// would never re-add objects that did not change in the meantime.
	nextCP := icebergstore.Checkpoint{Owner: r.cfg.Owner}
	_, commitErr := r.store.AppendWithCheckpoint(ctx, ident, cluster, []arrow.RecordBatch{rec}, prevCP, nextCP)
	rec.Release()
	if commitErr != nil {
		log.Error("failed to commit synthetic DELETED tombstones", "table", ident, "err", commitErr)
		return
	}
	metrics.SyntheticDeletesTotal.WithLabelValues(reason).Inc()
	log.Info("synthesized DELETED tombstones",
		"table", ident,
		"deleted", len(events),
	)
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

func (r *Runner) runCluster(ctx context.Context, entry config.ClusterEntry, done chan struct{}) {
	defer close(done)
	log := r.logger.With("cluster", entry.Name)

	// Probe cluster /version and aggregated API discovery (retrying until cluster is reachable).
	var probe *k8s.ClusterProbe
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		var err error
		probe, err = k8s.ProbeCluster(ctx, entry.RestConfig, entry.Name, entry.ClusterName, entry.RawCluster, r.cfg.ProbeTimeout)
		if err == nil {
			r.clearError(entry.Name, config.ResourceConfig{})
			break
		}
		reason, httpStatus := classifyError(err)
		if (reason == "timeout" || httpStatus == 401 || httpStatus == 403) && backoff < 2*time.Minute {
			backoff = 2 * time.Minute
		}
		log.Error("cluster probe failed; retrying", "err", err, "reason", reason, "http_status", httpStatus, "backoff", backoff)
		r.recordErrorIfNeeded(ctx, entry.Name, config.ResourceConfig{}, "probe", err)
		r.enforceStaleTTL(ctx, entry.Name, r.cfg.Resources)
		select {
		case <-ctx.Done():
			return
		case <-time.After(jitteredBackoff(backoff)):
		}
		if backoff < 5*time.Minute {
			backoff *= 2
			if backoff > 5*time.Minute {
				backoff = 5 * time.Minute
			}
		}
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	started := make(map[int]bool, len(r.cfg.Resources))
	r.startSupportedStreams(ctx, entry, probe, started, &wg, log)

	// CRDs may be installed, or failed API groups recover, after the first probe.
	for len(started) < len(r.cfg.Resources) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(jitteredBackoff(r.reprobeInterval)):
		}
		probe, err := k8s.ProbeCluster(ctx, entry.RestConfig, entry.Name, entry.ClusterName, entry.RawCluster, r.cfg.ProbeTimeout)
		if err != nil {
			log.Warn("cluster re-probe for skipped resources failed", "err", err)
			continue
		}
		r.startSupportedStreams(ctx, entry, probe, started, &wg, log)
	}
}

// startSupportedStreams starts a stream for every configured resource that probe
// reports as supported (with list+watch) and that is not in started yet (keyed by
// index into cfg.Resources), recording the probe if it started any or is the first.
func (r *Runner) startSupportedStreams(
	ctx context.Context,
	entry config.ClusterEntry,
	probe *k8s.ClusterProbe,
	started map[int]bool,
	wg *sync.WaitGroup,
	log *slog.Logger,
) {
	first := len(started) == 0
	if len(probe.FailedGroupVersions) > 0 {
		log.Warn("discovery failed for some API groups", "groups", probe.FailedGroupVersions)
	}
	var (
		activeResources []config.ResourceConfig
		supportedNames  []string
		skippedNames    []string
	)
	for i, resCfg := range r.cfg.Resources {
		gvr := resCfg.GVR()
		gvrStr := fmt.Sprintf("%s/%s/%s", gvr.Group, gvr.Version, gvr.Resource)
		discRes, ok := probe.SupportsListWatch(gvr)
		if !ok {
			if !started[i] {
				log.Info("skipping unsupported resource on cluster", "gvr", gvrStr)
				skippedNames = append(skippedNames, gvrStr)
				continue
			}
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
	if len(activeResources) == 0 && !first {
		return
	}

	if err := r.store.RecordClusterProbe(ctx, r.cfg.Catalog.Namespace, r.cfg.Owner, probe, supportedNames, skippedNames); err != nil {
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

	for _, resCfg := range activeResources {
		wg.Add(1)
		go func(rc config.ResourceConfig) {
			defer wg.Done()
			r.runStreamLoop(ctx, entry, rc)
		}(resCfg)
	}
}

func (r *Runner) runStreamLoop(ctx context.Context, entry config.ClusterEntry, rc config.ResourceConfig) {
	log := r.logger.With("cluster", entry.Name, "resource", rc.Resource, "group", rc.Group, "version", rc.Version)
	ident := rc.EffectiveTableIdent(r.cfg.Catalog.Namespace)

	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		err := r.runStreamOnce(ctx, entry, rc, ident, log)
		if ctx.Err() != nil {
			return
		}
		// Reset backoff if the stream ran healthily before encountering a transient error.
		if time.Since(started) >= 30*time.Second {
			backoff = time.Second
		}
		if errors.Is(err, icebergstore.ErrFenced) {
			log.Warn("fenced by another owner; backing off", "err", err)
			r.recordErrorIfNeeded(ctx, entry.Name, rc, "commit", err)
		} else if err != nil {
			reason, httpStatus := classifyError(err)
			if (reason == "timeout" || httpStatus == 401 || httpStatus == 403) && backoff < 5*time.Minute {
				backoff = 5 * time.Minute
			}
			log.Error("stream loop error; retrying", "err", err, "reason", reason, "http_status", httpStatus, "backoff", backoff)
			r.recordErrorIfNeeded(ctx, entry.Name, rc, "stream", err)
			r.enforceStaleTTL(ctx, entry.Name, []config.ResourceConfig{rc})
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(jitteredBackoff(backoff)):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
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

func (r *Runner) runStreamOnce(
	ctx context.Context,
	entry config.ClusterEntry,
	rc config.ResourceConfig,
	ident []string,
	log *slog.Logger,
) error {
	metrics.ActiveStreams.Inc()
	defer metrics.ActiveStreams.Dec()

	disc, err := discovery.NewDiscoveryClientForConfig(entry.RestConfig)
	if err != nil {
		return fmt.Errorf("create discovery client: %w", err)
	}

	iceSchema, err := schema.FetchGVKSchema(ctx, disc, rc.GVK())
	if err != nil {
		return fmt.Errorf("fetch openapi schema: %w", err)
	}

	tbl, err := r.store.EnsureTable(ctx, ident, iceSchema, rc.ShouldPartitionByDay())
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

	cp, err := icebergstore.ReadCheckpoint(tbl, entry.Name)
	if err != nil {
		return err
	}

	// Cold start: run full List.
	if cp == nil || cp.RV == "" {
		metrics.ResyncTotal.WithLabelValues(gvkLabel, "cold_start").Inc()
		cp, err = r.resyncFullList(ctx, client, enc, ident, entry.Name, rc, cp, log)
		if err != nil {
			return err
		}
	}
	r.clearError(entry.Name, rc)

	// Keep lastBookmarkFlush and watchRV across watch reconnects so a watchTimeout
	// (< BookmarkFlush) does not reset the bookmark timer or lose bookmark progress,
	// while keeping cp strictly equal to the last checkpoint committed in Iceberg
	// for accurate optimistic fencing.
	lastBookmarkFlush := time.Now()
	watchRV := cp.RV

	// Watch loop.
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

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
			bufMu.Unlock()

			if len(events) == 0 {
				if !forceBookmark || lastRV == "" || lastRV == curCP.RV {
					return nil
				}
				nextCP := icebergstore.Checkpoint{
					RV:    lastRV,
					Owner: r.cfg.Owner,
				}
				if _, err := r.store.AppendWithCheckpoint(ctx, ident, entry.Name, nil, curCP, nextCP); err != nil {
					return err
				}
				bufMu.Lock()
				cp = &nextCP
				watchRV = nextCP.RV
				lastBookmarkFlush = time.Now()
				bufMu.Unlock()
				return nil
			}

			start := time.Now()
			nextRV := lastRV
			if nextRV == "" {
				nextRV = curCP.RV
			}
			nextCP := icebergstore.Checkpoint{
				RV:    nextRV,
				Owner: r.cfg.Owner,
			}

			var commitErr error
			if rc.IsUpsert() {
				commitErr = r.upsertEvents(ctx, enc, ident, entry.Name, events, curCP, nextCP)
			} else {
				rec, err := enc.Encode(entry.Name, time.Now().UTC(), events)
				if err != nil {
					return err
				}
				defer rec.Release()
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
		flusherDone := make(chan struct{})
		go func() {
			defer close(flusherDone)
			flushTicker := time.NewTicker(rc.FlushInterval)
			bookmarkTicker := time.NewTicker(r.cfg.BookmarkFlush)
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
					due := time.Since(lastBookmarkFlush) >= r.cfg.BookmarkFlush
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

		watchErr := client.WatchFrom(
			watchCtx,
			rc.GVR(),
			watchRV,
			func(ev batch.Event) error {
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

		// Flush any remaining buffered events or carry forward bookmark RV before reconnect.
		bufMu.Lock()
		hasPending := buf.Len() > 0
		lastSeenRV := buf.LastRV()
		bookmarkDue := time.Since(lastBookmarkFlush) >= r.cfg.BookmarkFlush
		bufMu.Unlock()
		if !errors.Is(watchErr, k8s.ErrGone) {
			if hasPending {
				if fErr := flush(false); fErr != nil {
					return fErr
				}
			} else if lastSeenRV != "" && lastSeenRV != cp.RV {
				if bookmarkDue {
					if fErr := flush(true); fErr != nil {
						return fErr
					}
				} else {
					// Carry forward latest bookmark RV in memory for the next WatchFrom
					// without mutating committed cp (preserving optimistic fencing accuracy).
					watchRV = lastSeenRV
				}
			}
		}

		if errors.Is(watchErr, k8s.ErrGone) {
			log.Warn("watch returned 410 Gone; performing UID/RV diff resync", "old_rv", watchRV)
			metrics.ResyncTotal.WithLabelValues(gvkLabel, "410_gone").Inc()
			cp, err = r.resyncFullList(ctx, client, enc, ident, entry.Name, rc, cp, log)
			if err != nil {
				return err
			}
			watchRV = cp.RV
			continue
		}
		if watchErr != nil {
			return watchErr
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
	nextCP icebergstore.Checkpoint,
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
		rec, err := enc.Encode(cluster, time.Now().UTC(), dataEvents)
		if err != nil {
			return err
		}
		defer rec.Release()
		dataRecs = []arrow.RecordBatch{rec}
	}
	_, err := r.store.UpsertWithCheckpoint(ctx, ident, cluster, dataRecs, deleteUIDs, prevCP, nextCP)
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
	if rc.IsUpsert() {
		return r.resyncUpsertOverwrite(ctx, client, enc, ident, cluster, rc, prevCP, log)
	}

	// Append-only mode: scan currently-live UIDs (__uid, __rv, __op) for this cluster so we emit
	// only diffs (ADDED/MODIFIED) plus synthetic DELETED tombstones for offline deletes.
	liveInIceberg, err := r.store.ScanLiveUIDs(ctx, ident, cluster)
	if err != nil {
		return nil, fmt.Errorf("scan live UIDs before resync: %w", err)
	}

	var (
		records   []arrow.RecordBatch
		chunk     []batch.Event
		chunkSz   int64
		added     int
		modified  int
		unchanged int
		deleted   int
	)
	defer func() {
		for _, rec := range records {
			rec.Release()
		}
	}()

	syncedAt := time.Now().UTC()
	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rec, err := enc.Encode(cluster, syncedAt, chunk)
		if err != nil {
			return err
		}
		records = append(records, rec)
		chunk = chunk[:0]
		chunkSz = 0
		return nil
	}

	appendEvent := func(ev batch.Event) error {
		chunk = append(chunk, ev)
		chunkSz += int64(len(ev.Raw))
		if chunkSz >= rc.MaxBatchBytes {
			return flushChunk()
		}
		return nil
	}

	onItem := func(ev batch.Event) error {
		ev.Synthetic = true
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
		curRV := batch.ParseRV(ev.ResourceVersion)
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

	nextCP := icebergstore.Checkpoint{
		RV:    listRV,
		Owner: r.cfg.Owner,
	}
	if _, err := r.store.AppendWithCheckpoint(ctx, ident, cluster, records, prevCP, nextCP); err != nil {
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
		records []arrow.RecordBatch
		chunk   []batch.Event
		chunkSz int64
		count   int
		// late collects objects changed while the initial WatchList sync was still
		// streaming. Their initial rows may already be encoded, so they are applied
		// on top of the overwrite as a regular upsert.
		late = batch.NewBuffer(true, 0)
	)
	defer func() {
		for _, rec := range records {
			rec.Release()
		}
	}()

	syncedAt := time.Now().UTC()
	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rec, err := enc.Encode(cluster, syncedAt, chunk)
		if err != nil {
			return err
		}
		records = append(records, rec)
		chunk = chunk[:0]
		chunkSz = 0
		return nil
	}

	onItem := func(ev batch.Event) error {
		ev.Synthetic = true
		if ev.Op == batch.OpModified || ev.Op == batch.OpDeleted {
			late.Add(ev)
			return nil
		}
		ev.Op = batch.OpAdded
		count++
		chunk = append(chunk, ev)
		chunkSz += int64(len(ev.Raw))
		if chunkSz >= rc.MaxBatchBytes {
			return flushChunk()
		}
		return nil
	}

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

	nextCP := icebergstore.Checkpoint{
		RV:    listRV,
		Owner: r.cfg.Owner,
	}
	overwriteCP := nextCP
	if late.Len() > 0 {
		// An empty RV makes a crash before the second commit redo the whole resync.
		overwriteCP.RV = ""
	}
	if _, err := r.store.OverwriteClusterWithCheckpoint(ctx, ident, cluster, records, prevCP, overwriteCP); err != nil {
		return nil, fmt.Errorf("commit upsert partition overwrite rv=%s: %w", listRV, err)
	}
	if late.Len() > 0 {
		if err := r.upsertEvents(ctx, enc, ident, cluster, late.Drain(), &overwriteCP, nextCP); err != nil {
			return nil, fmt.Errorf("commit changes during upsert resync rv=%s: %w", listRV, err)
		}
	}

	log.Info("completed upsert partition overwrite resync", "rv", listRV, "objects", count)
	return &nextCP, nil
}
