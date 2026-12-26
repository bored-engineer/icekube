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
	"strings"
	"syscall"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/compactor"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/metrics"
	"github.com/bored-engineer/icekube/internal/runner"
	"github.com/bored-engineer/icekube/internal/shard"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if len(os.Args) > 1 && os.Args[1] == "compact" {
		runCompact(os.Args[2:], logger)
		return
	}
	runStream(os.Args[1:], logger)
}

// Validate the entire plan before any retention or expiration can run.
func validateCompactTargets(ctx context.Context, cat catalog.Catalog, cfg *config.Config, suffix string) error {
	reserved := map[string]bool{icebergstore.ClustersTableName: true, icebergstore.ErrorsTableName: true}
	for _, rc := range cfg.Resources {
		id := rc.EffectiveTableIdent(cfg.Catalog.Namespace)
		reserved[strings.ToLower(id[1])] = true
		if !rc.IsUpsert() {
			reserved[strings.ToLower(icebergstore.CurrentStateViewIdent(id)[1])] = true
		}
	}
	for _, rc := range cfg.Resources {
		id := rc.EffectiveTableIdent(cfg.Catalog.Namespace)
		if suffix != "" && !rc.IsUpsert() {
			dest := compactor.ArchiveTableIdent(id, suffix)
			if reserved[strings.ToLower(dest[1])] {
				return fmt.Errorf("archive destination %v collides with an existing target", dest)
			}
			tbl, err := cat.LoadTable(ctx, dest)
			if err == nil {
				if err := compactor.CheckArchive(tbl, strings.Join(id, ".")); err != nil {
					return err
				}
			} else if !errors.Is(err, catalog.ErrNoSuchTable) {
				return err
			}
		}
		tbl, err := cat.LoadTable(ctx, id)
		if errors.Is(err, catalog.ErrNoSuchTable) {
			continue
		}
		if err != nil {
			return err
		}
		if err := icebergstore.ValidateTableMode(tbl, rc.EffectiveMode(), rc.ShouldPartitionByDay()); err != nil {
			return err
		}
	}
	return nil
}

func checkCompactFlags(extra []string, retention time.Duration, archiveSuffix string) error {
	if len(extra) > 0 {
		return fmt.Errorf("unexpected arguments %q", extra)
	}
	if archiveSuffix != "" && retention <= 0 {
		return errors.New("--archive-suffix requires --retention: only days older than it are archived")
	}
	return nil
}

func runCompact(args []string, logger *slog.Logger) {
	fs := flag.NewFlagSet("compact", flag.ExitOnError)
	cfgPath := fs.String("config", "config.yaml", "path to icekube YAML config file")
	retention := fs.Duration("retention", 0, "prune superseded/deleted rows older than this duration (0 disables row pruning)")
	archiveSuffix := fs.String("archive-suffix", "", "archive closed days older than --retention into <table><suffix> with start-of-day baselines (e.g. _archive)")
	minFiles := fs.Int("min-files", 2, "minimum data files per cluster required to trigger pure bin-pack compaction")
	expireOlder := fs.Duration("expire-snapshots", 0, "expire Iceberg snapshots older than this duration (0 disables expiration)")
	retainLast := fs.Int("retain-last", 1, "minimum number of recent snapshots to keep when expiring snapshots")
	expireMetadata := fs.Duration("expire-metadata", 0, "delete unreferenced table metadata files older than this duration (0 disables)")
	_ = fs.Parse(args)
	if err := checkCompactFlags(fs.Args(), *retention, *archiveSuffix); err != nil {
		logger.Error("invalid arguments", "err", err)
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := icebergstore.Load(ctx, cfg.Catalog.Name, cfg.Catalog.Properties)
	if err != nil {
		logger.Error("failed to load iceberg catalog", "catalog", cfg.Catalog.Name, "err", err)
		os.Exit(1)
	}

	if err := validateCompactTargets(ctx, store.Catalog(), cfg, *archiveSuffix); err != nil {
		logger.Error("invalid compaction targets", "err", err)
		os.Exit(1)
	}
	opts := compactor.Options{
		Retention:                *retention,
		ArchiveSuffix:            *archiveSuffix,
		MinFilesToCompact:        *minFiles,
		ExpireSnapshotsOlderThan: *expireOlder,
		RetainLastSnapshots:      *retainLast,
		ExpireMetadataOlderThan:  *expireMetadata,
		Logger:                   logger,
	}

	type compactTarget struct {
		ident      table.Identifier
		upsert     bool
		expireOnly bool
	}
	targets := make([]compactTarget, 0, len(cfg.Resources)+2)
	for _, rc := range cfg.Resources {
		targets = append(targets, compactTarget{
			ident:  rc.EffectiveTableIdent(cfg.Catalog.Namespace),
			upsert: rc.IsUpsert(),
		})
		if *archiveSuffix != "" && !rc.IsUpsert() {
			// Archived days are written once as a unit, so they need no compaction, but
			// every archived (cluster, day) adds a snapshot.
			targets = append(targets, compactTarget{
				ident:      compactor.ArchiveTableIdent(rc.EffectiveTableIdent(cfg.Catalog.Namespace), *archiveSuffix),
				expireOnly: true,
			})
		}
	}
	// Also compact & maintain append-only metadata tables (icekube_clusters, icekube_errors).
	targets = append(targets,
		compactTarget{ident: table.Identifier{cfg.Catalog.Namespace, icebergstore.ClustersTableName}},
		compactTarget{ident: table.Identifier{cfg.Catalog.Namespace, icebergstore.ErrorsTableName}},
	)

	var failed bool
	for _, tgt := range targets {
		tblOpts := opts
		tblOpts.ExpireOnly = tgt.expireOnly
		if tgt.upsert {
			// Upsert tables hold live state only; skip CDC daily archival and row retention pruning.
			tblOpts.ArchiveSuffix = ""
			tblOpts.Retention = 0
		}
		stats, err := compactor.CompactTable(ctx, store.Catalog(), tgt.ident, tblOpts)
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
			"days_archived", stats.DaysArchived,
			"rows_archived", stats.RowsArchived,
			"snapshots_expired", stats.SnapshotsExpired,
			"metadata_deleted", stats.MetadataDeleted,
		)
	}
	if failed {
		os.Exit(1)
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := icebergstore.Load(ctx, cfg.Catalog.Name, cfg.Catalog.Properties)
	if err != nil {
		logger.Error("failed to load iceberg catalog", "catalog", cfg.Catalog.Name, "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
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

	r := runner.New(cfg, store, logger)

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
