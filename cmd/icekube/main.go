package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apache/iceberg-go/table"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/compactor"
	"github.com/bored-engineer/icekube/internal/config"
	"github.com/bored-engineer/icekube/internal/discover"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/metrics"
	"github.com/bored-engineer/icekube/internal/runner"
	"github.com/bored-engineer/icekube/internal/shard"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	limitMemory()

	if len(os.Args) > 1 && os.Args[1] == "compact" {
		runCompact(os.Args[2:], logger)
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "token" {
		runToken(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "discover" {
		runDiscover(os.Args[2:])
		return
	}
	runStream(os.Args[1:], logger)
}

// runDiscover writes a kubeconfig with the clusters of all configured sources.
func runDiscover(args []string) {
	// Stdout may be the destination of the kubeconfig.
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	fs := flag.NewFlagSet("discover", flag.ExitOnError)
	cfgPath := fs.String("config", "config.yaml", "path to icekube YAML config file")
	output := fs.String("output", "", "file to write instead of the ConfigMap, or - for stdout")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		logger.Error("unexpected arguments; a run always covers all sources of the config", "args", fs.Args())
		os.Exit(2)
	}
	// As for compaction, the pod name must not be taken for a StatefulSet ordinal.
	_ = os.Setenv("SHARD_ORDINAL", "0")
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("failed to load config", "path", *cfgPath, "err", err)
		os.Exit(1)
	}
	setupCloudAuth(cfg, logger)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var store discover.Store = discover.File(*output)
	if *output == "" {
		if store, err = discover.NewConfigMap(cfg.Discovery, logger); err != nil {
			logger.Error("cluster discovery failed", "err", err)
			os.Exit(1)
		}
	}
	if err := discover.Run(ctx, cfg, store, logger); err != nil {
		logger.Error("cluster discovery failed", "err", err)
		os.Exit(1)
	}
}

func setupCloudAuth(cfg *config.Config, logger *slog.Logger) {
	if err := cloudauth.Setup(context.Background(), cfg.CloudAuth, logger); err != nil {
		logger.Error("failed to set up cloud credentials", "err", err)
		os.Exit(1)
	}
}

// runToken acts as a kubeconfig exec plugin, whose stdout must only have the credential.
func runToken(args []string) {
	execInfo := os.Getenv("KUBERNETES_EXEC_INFO")
	metadata, err := cloudauth.MetadataFromExecInfo(execInfo)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	login, err := cloudauth.New(args, metadata)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n%s\n", err, cloudauth.Usage)
		os.Exit(2)
	}
	if err := cloudauth.WriteExecCredential(os.Stdout, login, execInfo); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func loadStore(ctx context.Context, cfg *config.Config) (*icebergstore.Store, error) {
	store, err := icebergstore.Load(ctx, cfg.Catalog.Name, cfg.Catalog.Properties)
	if err != nil {
		return nil, err
	}
	store.Configure(icebergstore.Options{
		MaxCommitAttempts: cfg.Catalog.MaxCommitAttempts,
		CommitTimeout:     cfg.Catalog.CommitTimeout,
		TableProperties:   cfg.TablePropertiesOf,
	})
	return store, nil
}

type compactTarget struct {
	ident                 table.Identifier
	store                 *icebergstore.Store
	upsert, append, daily bool
}

// Bind the entire plan before any property changes or retention. Missing
// tables wait for the next run rather than becoming unvalidated targets.
func compactTargets(ctx context.Context, store *icebergstore.Store, cfg *config.Config) ([]compactTarget, error) {
	var targets []compactTarget
	for _, rc := range cfg.Resources {
		ident := rc.EffectiveTableIdent(cfg.Catalog.Namespace)
		tbl, err := store.LoadTable(ctx, ident)
		if icebergstore.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := icebergstore.ValidateResourceTable(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay(), rc.ResourceID()); err != nil {
			return nil, err
		}
		targets = append(targets, compactTarget{ident: ident, store: store.Bind(tbl), upsert: rc.IsUpsert(), append: !rc.IsUpsert(), daily: rc.ShouldSnapshotDaily()})
	}
	for _, name := range []string{icebergstore.ClustersTableName, icebergstore.ErrorsTableName} {
		ident := table.Identifier{cfg.Catalog.Namespace, name}
		tbl, err := store.LoadTable(ctx, ident)
		if icebergstore.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		targets = append(targets, compactTarget{ident: ident, store: store.Bind(tbl)})
	}
	return targets, nil
}

func runCompact(args []string, logger *slog.Logger) {
	fs := flag.NewFlagSet("compact", flag.ExitOnError)
	cfgPath := fs.String("config", "config.yaml", "path to icekube YAML config file")
	retention := fs.Duration("retention", 0, "drop history older than this duration, keeping live objects (0 disables)")
	minFiles := fs.Int("min-files", 2, "minimum data files below 75% of the target size for a partition to be rewritten")
	expireOlder := fs.Duration("expire-snapshots", 0, "expire Iceberg snapshots older than this duration (0 disables expiration)")
	retainLast := fs.Int("retain-last", 1, "minimum number of recent snapshots to keep when expiring snapshots")
	expireMetadata := fs.Duration("expire-metadata", 0, "delete unreferenced table metadata files older than this duration (0 disables)")
	closeGrace := fs.Duration("close-grace", compactor.DefaultCloseGrace, "how long after midnight UTC a day is closed for its daily snapshot")
	maxAttempts := fs.Int("max-attempts", compactor.DefaultMaxAttempts, "how often to try a commit if others conflict with it")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		logger.Error("unexpected arguments", "args", fs.Args())
		os.Exit(2)
	}
	if *closeGrace < 0 || *closeGrace >= 24*time.Hour {
		logger.Error("invalid --close-grace: must be at least 0 and less than 24h", "value", *closeGrace)
		os.Exit(2)
	}

	// Compaction is not sharded. Without this, a random all-digit CronJob pod name
	// suffix would be taken for an (out of range) StatefulSet ordinal.
	_ = os.Setenv("SHARD_ORDINAL", "0")
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("failed to load config", "path", *cfgPath, "err", err)
		os.Exit(1)
	}
	setupCloudAuth(cfg, logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := loadStore(ctx, cfg)
	if err != nil {
		logger.Error("failed to load iceberg catalog", "catalog", cfg.Catalog.Name, "err", err)
		os.Exit(1)
	}

	targets, err := compactTargets(ctx, store, cfg)
	if err != nil {
		logger.Error("invalid compaction targets", "err", err)
		os.Exit(1)
	}
	opts := compactor.Options{
		CommitTimeout:            cfg.Catalog.CommitTimeout,
		Retention:                *retention,
		CloseGrace:               *closeGrace,
		MaxAttempts:              *maxAttempts,
		MinFilesToCompact:        *minFiles,
		ExpireSnapshotsOlderThan: *expireOlder,
		RetainLastSnapshots:      *retainLast,
		ExpireMetadataOlderThan:  *expireMetadata,
		Logger:                   logger,
	}

	var failed bool
	for _, tgt := range targets {
		store := tgt.store
		tblOpts := opts
		tblOpts.DailySnapshots = tgt.daily
		if tgt.upsert {
			tblOpts.Retention = 0 // These tables hold live state only.
		}
		if err := store.ApplyTableProperties(ctx, tgt.ident); err != nil {
			logger.Error("failed to update table properties", "table", tgt.ident, "err", err)
			failed = true
			continue
		}
		stats, err := compactor.CompactTable(ctx, store.Catalog(), tgt.ident, tblOpts)
		if tgt.append && ctx.Err() == nil {
			refreshView(ctx, store, tgt.ident, logger)
		}
		if err != nil {
			logger.Error("compaction failed", "table", tgt.ident, "err", err)
			failed = true
			continue
		}
		logger.Info("table compaction finished",
			"table", stats.Table,
			"clusters", stats.ClustersScanned,
			"files_replaced", stats.FilesReplaced,
			"files_written", stats.FilesWritten,
			"rows_before", stats.RowsBefore,
			"rows_after", stats.RowsAfter,
			"rows_pruned", stats.RowsPruned,
			"days_snapshotted", stats.DaysSnapshotted,
			"snapshot_rows", stats.SnapshotRows,
			"snapshots_expired", stats.SnapshotsExpired,
			"metadata_deleted", stats.MetadataDeleted,
		)
	}
	if failed {
		os.Exit(1)
	}
}

// refreshView lets the current-state view skip days made redundant by new daily
// snapshots. The view stays correct without this, only slower.
func refreshView(ctx context.Context, store *icebergstore.Store, ident table.Identifier, logger *slog.Logger) {
	tbl, err := store.LoadTable(ctx, ident)
	if icebergstore.IsNotFound(err) {
		return
	}
	if err == nil {
		err = store.EnsureCurrentStateView(ctx, tbl)
	}
	if err != nil {
		logger.Warn("failed to refresh current-state view", "table", ident, "err", err)
	}
}

func runStream(args []string, logger *slog.Logger) {
	fs := flag.NewFlagSet("icekube", flag.ExitOnError)
	cfgPath := fs.String("config", "config.yaml", "path to icekube YAML config file")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		// Notably "icekube -config x compact", which would start streaming.
		logger.Error("unexpected arguments; a subcommand must come before its flags", "args", fs.Args())
		os.Exit(2)
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("failed to load config", "path", *cfgPath, "err", err)
		os.Exit(1)
	}
	setupCloudAuth(cfg, logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := loadStore(ctx, cfg)
	if err != nil {
		logger.Error("failed to load iceberg catalog", "catalog", cfg.Catalog.Name, "err", err)
		os.Exit(1)
	}

	r := runner.New(cfg, store, logger)
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !r.Ready() {
			http.Error(w, "waiting for stream assignment or a healthy watch", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	srv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("serving metrics and healthz", "addr", cfg.MetricsAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server error", "err", err)
		}
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	// Wire SIGHUP to trigger immediate kubeconfig reload.
	reloadCh := make(chan struct{}, 1)
	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-sighupCh:
				select {
				case reloadCh <- struct{}{}:
				default:
				}
			}
		}
	}()
	r.SetReloadCh(reloadCh)

	if cfg.Shard.Mode == "lease" {
		inClusterCfg, err := rest.InClusterConfig()
		if err != nil {
			logger.Error("lease shard mode requires in-cluster Kubernetes config", "err", err)
			os.Exit(1)
		}
		inClusterCfg.ContentType = runtime.ContentTypeProtobuf
		kubeClient, err := kubernetes.NewForConfig(inClusterCfg)
		if err != nil {
			logger.Error("failed to create in-cluster client for lease sharding", "err", err)
			os.Exit(1)
		}
		r.SetLeaseDiscoverer(&shard.LeasePeerDiscoverer{
			Client:    kubeClient,
			Namespace: cfg.Shard.LeaseNamespace,
			Group:     cfg.Shard.LeaseGroup,
			Self:      cfg.Owner,
			Logger:    logger,

			LeaseDuration: cfg.Shard.LeaseDuration,
		})
	}

	logger.Info("starting icekube",
		"owner", cfg.Owner,
		"shard_mode", cfg.Shard.Mode,
		"shard_ordinal", cfg.Shard.Ordinal,
		"shard_count", cfg.Shard.Count,
		"kubeconfig", cfg.Kubeconfig,
		"resources", len(cfg.Resources),
	)

	if err := r.Run(ctx); err != nil {
		logger.Error("icekube exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("icekube shutdown complete")
}
