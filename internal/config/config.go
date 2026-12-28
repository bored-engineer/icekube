package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go/table"
	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/cloudauth"
	"github.com/bored-engineer/icekube/internal/filter"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

const (
	DefaultFlushInterval        = 30 * time.Second
	DefaultMaxConcurrentResyncs = 4
	DefaultMaxBatchBytes        = 32 * 1024 * 1024 // 32 MiB
	DefaultBookmarkFlush        = 10 * time.Minute
	DefaultProbeTimeout         = 10 * time.Second
	DefaultListPageTimeout      = 30 * time.Second
	DefaultWatchTimeout         = 5 * time.Minute
	DefaultRemovalGrace         = time.Hour
	DefaultDiscoveryTimeout     = 8 * time.Minute
	DefaultListPageSize         = 500
	DefaultReprobeInterval      = 10 * time.Minute
	DefaultStaleGrace           = 10 * time.Minute
	DefaultErrorInterval        = 15 * time.Minute
	DefaultOrphanSweepInterval  = time.Hour
	DefaultPollInterval         = 30 * time.Second
	DefaultMaxStreamBackoff     = 30 * time.Second
	DefaultMaxClusterBackoff    = 5 * time.Minute
	DefaultLeaseDuration        = 30 * time.Second
	minLeaseDuration            = 5 * time.Second
	DefaultNamespace            = "k8s"
	DefaultClusterName          = "in-cluster"
)

// Config is the top-level icekube configuration loaded from YAML.
type Config struct {
	// Kubeconfig defaults to KUBECONFIG. If that is not set either, only the cluster that
	// icekube runs in is streamed, as ClusterName.
	Kubeconfig  string `yaml:"kubeconfig"`
	ClusterName string `yaml:"clusterName"`
	// ClusterFilter selects clusters of the kubeconfig and those that are discovered.
	ClusterFilter *filter.Clusters `yaml:"clusterFilter"`
	Owner         string           `yaml:"owner"`
	Shard         ShardConfig      `yaml:"shard"`
	Catalog       CatalogConfig    `yaml:"catalog"`
	Resources     []ResourceConfig `yaml:"resources"`
	Discovery     DiscoveryConfig  `yaml:"discovery"`
	CloudAuth     cloudauth.Config `yaml:"cloudAuth"`

	// Global defaults applied when per-resource fields are omitted.
	// ClusterBuckets controls how _icekube_cluster is partitioned in Iceberg:
	//   nil (omitted): identity(_icekube_cluster) [default, best for small fleets]
	//   0:             no cluster partition (best for tiny tables across large fleets)
	//   N > 0:         bucket(N, _icekube_cluster) (best for thousands of clusters)
	ClusterBuckets       *int          `yaml:"clusterBuckets"`
	MaxConcurrentResyncs int           `yaml:"maxConcurrentResyncs"`
	FlushInterval        time.Duration `yaml:"flushInterval"`
	MaxBatchBytes        int64         `yaml:"maxBatchBytes"`
	BookmarkFlush        time.Duration `yaml:"bookmarkFlush"`
	ProbeTimeout         time.Duration `yaml:"probeTimeout"`
	ListPageTimeout      time.Duration `yaml:"listPageTimeout"`
	WatchTimeout         time.Duration `yaml:"watchTimeout"`
	// TableProperties are Iceberg table properties, e.g. for file and row group sizes, set
	// on every table. What is not set here is left to the table, or else Iceberg's default.
	TableProperties map[string]string `yaml:"tableProperties"`
	// ListPageSize is the number of objects per request of a full list.
	ListPageSize int64 `yaml:"listPageSize"`
	// KubeconfigPollInterval is how often the kubeconfig and the files it refers to are
	// checked for changes, in addition to file system events.
	KubeconfigPollInterval time.Duration `yaml:"kubeconfigPollInterval"`
	// ReprobeInterval is how often clusters that lack some of Resources are probed again.
	ReprobeInterval time.Duration `yaml:"reprobeInterval"`
	// ErrorInterval is how often an unchanged error is recorded in icekube_errors.
	ErrorInterval time.Duration `yaml:"errorInterval"`
	// MaxStreamBackoff limits the wait between attempts to stream a resource, and
	// MaxClusterBackoff that for clusters that time out or reject the credentials.
	MaxStreamBackoff  time.Duration `yaml:"maxStreamBackoff"`
	MaxClusterBackoff time.Duration `yaml:"maxClusterBackoff"`
	// StaleGrace is how long requests must have kept failing, in addition to StaleTTL.
	StaleGrace time.Duration `yaml:"staleGrace"`
	// OrphanSweepInterval is how often tables are checked for clusters that are not
	// configured anywhere.
	OrphanSweepInterval time.Duration `yaml:"orphanSweepInterval"`
	// StaleTTL is the maximum duration since a cluster/resource's last successful
	// sync before its live objects are synthetically deleted (0 disables).
	StaleTTL time.Duration `yaml:"staleTTL"`
	// RemovalGrace is how long a cluster must be missing from the kubeconfig before it
	// counts as removed and its live objects are synthetically deleted. Until then it is
	// streamed as before. Defaults to DefaultRemovalGrace; 0 removes it immediately.
	RemovalGrace *time.Duration `yaml:"removalGrace"`
	MetricsAddr  string         `yaml:"metricsAddr"`
}

// ShardConfig controls how clusters are distributed across worker pods.
type ShardConfig struct {
	// Mode is "statefulset" (default, deterministic ordinal) or "lease" (Deployment HA via K8s Leases).
	Mode string `yaml:"mode"`
	// Ordinal is the 0-based StatefulSet pod index (0..Count-1) when Mode == "statefulset".
	Ordinal int `yaml:"ordinal"`
	// Count is the total number of worker pods (<=1 disables sharding) when Mode == "statefulset".
	Count int `yaml:"count"`
	// LeaseNamespace is the namespace where heartbeat Leases are stored when Mode == "lease".
	LeaseNamespace string `yaml:"leaseNamespace"`
	// LeaseGroup separates independent deployments whose Leases share a namespace.
	// It must be a valid label value.
	LeaseGroup string `yaml:"leaseGroup"`
	// LeaseDuration is how long after its last renewal a pod counts as gone.
	LeaseDuration time.Duration `yaml:"leaseDuration"`
}

// CatalogConfig configures the Apache Iceberg catalog backend.
type CatalogConfig struct {
	Name       string            `yaml:"name"`
	Namespace  string            `yaml:"namespace"`
	Properties map[string]string `yaml:"properties"`
	// MaxCommitAttempts is how often a commit is tried if others conflict with it.
	MaxCommitAttempts int `yaml:"maxCommitAttempts"`
	// CommitTimeout is how long a commit may take, including retries.
	CommitTimeout time.Duration `yaml:"commitTimeout"`
}

// ResourceConfig defines a Kubernetes GVR to stream into an Iceberg table.
type ResourceConfig struct {
	Group          string `yaml:"group"`
	Version        string `yaml:"version"`
	Resource       string `yaml:"resource"`
	Kind           string `yaml:"kind"`
	TableName      string `yaml:"tableName"`
	Mode           string `yaml:"mode"` // "append" (default) or "upsert"
	PartitionByDay *bool  `yaml:"partitionByDay"`
	// ClusterBuckets overrides Config.ClusterBuckets for this table.
	// nil = identity(_icekube_cluster), 0 = unpartitioned on _icekube_cluster, N > 0 = bucket(N, _icekube_cluster).
	ClusterBuckets *int `yaml:"clusterBuckets"`
	// DailySnapshot makes "icekube compact" write a SNAPSHOT row for every live
	// object at the start of each UTC day. Defaults to PartitionByDay.
	DailySnapshot *bool         `yaml:"dailySnapshot"`
	Coalesce      *bool         `yaml:"coalesce"`
	FlushInterval time.Duration `yaml:"flushInterval"`
	MaxBatchBytes int64         `yaml:"maxBatchBytes"`
	PreferJSON    bool          `yaml:"preferJSON"`
	// TableProperties take precedence over those of Config.
	TableProperties map[string]string `yaml:"tableProperties"`
}

// IsUpsert reports whether this resource uses Iceberg V2 Merge-on-Read upserts
// (maintaining current state directly via Equality Deletes + Partition Overwrite)
// instead of an append-only CDC event log.
func (r ResourceConfig) IsUpsert() bool {
	return r.Mode == "upsert"
}

func (r ResourceConfig) EffectiveMode() string {
	if r.IsUpsert() {
		return "upsert"
	}
	return "append"
}

// GVR returns the GroupVersionResource for this entry.
func (r ResourceConfig) GVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{
		Group:    r.Group,
		Version:  r.Version,
		Resource: r.Resource,
	}
}

// GVK returns the GroupVersionKind for this entry (Kind may be empty if not set).
func (r ResourceConfig) GVK() schema.GroupVersionKind {
	return schema.GroupVersionKind{
		Group:   r.Group,
		Version: r.Version,
		Kind:    r.Kind,
	}
}

// EffectiveClusterBuckets returns the cluster partitioning setting for this resource:
// icebergstore.ClusterPartitionIdentity (-1) for identity(_icekube_cluster),
// icebergstore.ClusterPartitionNone (0) for no cluster partition, or N > 0 for bucket(N, _icekube_cluster).
func (r ResourceConfig) EffectiveClusterBuckets() int {
	if r.ClusterBuckets == nil {
		return icebergstore.ClusterPartitionIdentity
	}
	return *r.ClusterBuckets
}

// ShouldPartitionByDay returns whether the table should partition by day(_icekube_ts) in addition to cluster.
// Always false for upsert tables because Iceberg Equality Deletes are partition-scoped.
func (r ResourceConfig) ShouldPartitionByDay() bool {
	if r.IsUpsert() {
		return false
	}
	if r.PartitionByDay == nil {
		return true
	}
	return *r.PartitionByDay
}

// ShouldSnapshotDaily returns whether the compactor maintains daily snapshots.
func (r ResourceConfig) ShouldSnapshotDaily() bool {
	if r.DailySnapshot == nil {
		return r.ShouldPartitionByDay()
	}
	return *r.DailySnapshot
}

// ShouldCoalesce returns whether rapid updates for the same UID should coalesce within a micro-batch.
// Always true for upsert tables (mandatory for Iceberg Equality Delete sequence semantics).
// Defaults to false for append tables so every observed state change is preserved in the CDC log.
func (r ResourceConfig) ShouldCoalesce() bool {
	if r.IsUpsert() {
		return true
	}
	if r.Coalesce == nil {
		return false
	}
	return *r.Coalesce
}

// ResourceID identifies the API collection independently of table name and kind.
func (r ResourceConfig) ResourceID() string {
	return r.GVR().GroupVersion().String() + "/" + r.Resource
}

// EffectiveTableIdent returns the Iceberg table identifier: <namespace>.<group>_<resource>
// (or the explicit TableName override if configured).
func (r ResourceConfig) EffectiveTableIdent(namespace string) table.Identifier {
	if namespace == "" {
		namespace = DefaultNamespace
	}
	name := r.TableName
	if name == "" {
		group := r.Group
		if group == "" {
			group = "core"
		}
		group = sanitizeIdent(group)
		res := sanitizeIdent(r.Resource)
		name = group + "_" + res
	}
	return table.Identifier{namespace, name}
}

func sanitizeIdent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// Load reads and validates a YAML config file, filling in defaults.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg Config
	// A misspelled option must not silently fall back to its default.
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if len(cfg.Resources) == 0 {
		return nil, fmt.Errorf("config %s: no resources configured", path)
	}
	if err := cfg.ApplyDefaults(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ApplyDefaults populates default values and validates regexes and resource entries.
func (c *Config) ApplyDefaults() error {
	if c.Kubeconfig == "" {
		c.Kubeconfig = os.Getenv("KUBECONFIG")
	}
	if rest, ok := strings.CutPrefix(c.Kubeconfig, "~/"); ok {
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("expand kubeconfig path %q: %w", c.Kubeconfig, err)
		}
		c.Kubeconfig = filepath.Join(home, rest)
	}
	if c.ClusterName == "" {
		c.ClusterName = DefaultClusterName
	}
	if c.Owner == "" {
		if pod := os.Getenv("POD_NAME"); pod != "" {
			c.Owner = pod
		} else if host, err := os.Hostname(); err == nil {
			c.Owner = host
		} else {
			c.Owner = "icekube-0"
		}
	}
	if c.Shard.Mode == "" {
		c.Shard.Mode = "statefulset"
	}
	switch c.Shard.Mode {
	case "statefulset":
		if c.Shard.Count <= 0 {
			c.Shard.Count = 1
		}
		if envCount := os.Getenv("SHARD_COUNT"); envCount != "" {
			// Ignoring this would leave every pod streaming all clusters.
			n, err := strconv.Atoi(envCount)
			if err != nil || n <= 0 {
				return fmt.Errorf("invalid SHARD_COUNT %q: must be a positive integer", envCount)
			}
			c.Shard.Count = n
		}
		if envOrd := os.Getenv("SHARD_ORDINAL"); envOrd != "" {
			n, err := strconv.Atoi(envOrd)
			if err != nil {
				return fmt.Errorf("invalid SHARD_ORDINAL %q: %w", envOrd, err)
			}
			c.Shard.Ordinal = n
		} else if c.Shard.Ordinal == 0 && c.Shard.Count > 1 {
			// Auto-detect StatefulSet ordinal from POD_NAME/hostname suffix (e.g., "icekube-2" -> 2).
			if ord, ok := parseTrailingOrdinal(c.Owner); ok {
				c.Shard.Ordinal = ord
			}
		}
		if c.Shard.Ordinal < 0 || c.Shard.Ordinal >= c.Shard.Count {
			return fmt.Errorf("invalid shard ordinal %d for shard count %d", c.Shard.Ordinal, c.Shard.Count)
		}
	case "lease":
		if c.Shard.LeaseDuration <= 0 {
			c.Shard.LeaseDuration = DefaultLeaseDuration
		}
		if c.Shard.LeaseDuration < minLeaseDuration {
			return fmt.Errorf("invalid shard.leaseDuration %v: must be at least %v", c.Shard.LeaseDuration, minLeaseDuration)
		}
		if c.Shard.LeaseNamespace == "" {
			c.Shard.LeaseNamespace = "default"
		}
		if c.Shard.LeaseGroup != "" {
			if errs := validation.IsValidLabelValue(c.Shard.LeaseGroup); len(errs) > 0 {
				return fmt.Errorf("invalid shard.leaseGroup %q: %s", c.Shard.LeaseGroup, strings.Join(errs, "; "))
			}
		}
	default:
		return fmt.Errorf("invalid shard.mode %q (must be statefulset or lease)", c.Shard.Mode)
	}
	if c.Catalog.Name == "" {
		c.Catalog.Name = "icekube"
	}
	if c.Catalog.Namespace == "" {
		c.Catalog.Namespace = DefaultNamespace
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultFlushInterval
	}
	if c.MaxConcurrentResyncs <= 0 {
		c.MaxConcurrentResyncs = DefaultMaxConcurrentResyncs
	}
	if c.MaxBatchBytes <= 0 {
		c.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if c.BookmarkFlush <= 0 {
		c.BookmarkFlush = DefaultBookmarkFlush
	}
	if c.ProbeTimeout <= 0 {
		c.ProbeTimeout = DefaultProbeTimeout
	}
	if c.ListPageTimeout <= 0 {
		c.ListPageTimeout = DefaultListPageTimeout
	}
	if c.WatchTimeout <= 0 {
		c.WatchTimeout = DefaultWatchTimeout
	}
	if c.ListPageSize <= 0 {
		c.ListPageSize = DefaultListPageSize
	}
	if c.Catalog.MaxCommitAttempts <= 0 {
		c.Catalog.MaxCommitAttempts = icebergstore.DefaultMaxCommitAttempts
	}
	for _, d := range []struct {
		value *time.Duration
		def   time.Duration
	}{
		{&c.KubeconfigPollInterval, DefaultPollInterval},
		{&c.Catalog.CommitTimeout, icebergstore.DefaultCommitTimeout},
		{&c.ReprobeInterval, DefaultReprobeInterval},
		{&c.ErrorInterval, DefaultErrorInterval},
		{&c.MaxStreamBackoff, DefaultMaxStreamBackoff},
		{&c.MaxClusterBackoff, DefaultMaxClusterBackoff},
		{&c.StaleGrace, DefaultStaleGrace},
		{&c.OrphanSweepInterval, DefaultOrphanSweepInterval},
	} {
		if *d.value <= 0 {
			*d.value = d.def
		}
	}
	if err := checkTableProperties(c.TableProperties); err != nil {
		return err
	}
	if c.ClusterBuckets != nil && *c.ClusterBuckets < 0 {
		return fmt.Errorf("invalid clusterBuckets %d: must be >= 0", *c.ClusterBuckets)
	}
	if err := checkCompressionLevel(c.TableProperties); err != nil {
		return err
	}
	if err := c.Discovery.applyDefaults(); err != nil {
		return err
	}
	if c.RemovalGrace == nil {
		grace := DefaultRemovalGrace
		c.RemovalGrace = &grace
	}
	if *c.RemovalGrace < 0 {
		return fmt.Errorf("invalid removalGrace %v: must not be negative", *c.RemovalGrace)
	}
	if c.MetricsAddr == "" {
		c.MetricsAddr = ":9090"
	}
	reserved := map[string]string{
		icebergstore.ClustersTableName: "icekube's own metadata",
		icebergstore.ErrorsTableName:   "icekube's own metadata",
	}
	for _, r := range c.Resources {
		if !r.IsUpsert() {
			ident := r.EffectiveTableIdent(c.Catalog.Namespace)
			reserved[strings.ToLower(icebergstore.CurrentStateViewIdent(ident)[1])] = fmt.Sprintf("the current-state view of %q", ident[1])
		}
	}
	tables := make(map[string]int, len(c.Resources))
	for i := range c.Resources {
		r := &c.Resources[i]
		if r.Version == "" || r.Resource == "" {
			return fmt.Errorf("resource[%d]: version and resource are required", i)
		}
		// Checkpoints and resyncs are per (table, cluster), so two resources sharing a
		// table would delete each other's objects. Some catalogs ignore case.
		tableName := r.EffectiveTableIdent(c.Catalog.Namespace)[1]
		if prev, dup := tables[strings.ToLower(tableName)]; dup {
			return fmt.Errorf("resource[%d] and resource[%d] both use table %q; set a distinct tableName", prev, i, tableName)
		}
		if use, ok := reserved[strings.ToLower(tableName)]; ok {
			return fmt.Errorf("resource[%d]: table name %q is needed for %s; set a different tableName", i, tableName, use)
		}
		tables[strings.ToLower(tableName)] = i
		if r.Mode == "" {
			r.Mode = "append"
		}
		if r.Mode != "append" && r.Mode != "upsert" {
			return fmt.Errorf("resource[%d]: invalid mode %q (must be append or upsert)", i, r.Mode)
		}
		if r.ShouldSnapshotDaily() && !r.ShouldPartitionByDay() {
			return fmt.Errorf("resource[%d]: dailySnapshot requires mode append and partitionByDay", i)
		}
		if err := checkTableProperties(r.TableProperties); err != nil {
			return fmt.Errorf("resource[%d]: %w", i, err)
		}
		if err := checkCompressionLevel(c.TablePropertiesOf(r.EffectiveTableIdent(c.Catalog.Namespace))); err != nil {
			return fmt.Errorf("resource[%d]: %w", i, err)
		}
		if r.ClusterBuckets == nil {
			r.ClusterBuckets = c.ClusterBuckets
		}
		if r.ClusterBuckets != nil && *r.ClusterBuckets < 0 {
			return fmt.Errorf("resource[%d]: invalid clusterBuckets %d: must be >= 0", i, *r.ClusterBuckets)
		}
		if r.FlushInterval <= 0 {
			r.FlushInterval = c.FlushInterval
		}
		if r.MaxBatchBytes <= 0 {
			r.MaxBatchBytes = c.MaxBatchBytes
		}
	}
	return nil
}

// MatchCluster reports whether a context of a kubeconfig, whose cluster entry is given, is
// selected. An error says nothing about the cluster.
func (c *Config) MatchCluster(contextName, clusterName string, cluster *clientcmdapi.Cluster) (bool, error) {
	if c.ClusterFilter == nil {
		return true, nil
	}
	if cluster == nil {
		cluster = &clientcmdapi.Cluster{}
	}
	meta, err := cloudauth.MetadataOf(cluster)
	if err != nil {
		return false, err
	}
	if meta.Name == "" {
		meta.Name = clusterName
	}
	return c.ClusterFilter.Match(filter.Cluster{Context: contextName, Server: cluster.Server, Metadata: meta})
}

func parseTrailingOrdinal(name string) (int, bool) {
	idx := strings.LastIndexByte(name, '-')
	if idx < 0 || idx+1 >= len(name) {
		return 0, false
	}
	n, err := strconv.Atoi(name[idx+1:])
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}
