package config

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
)

func TestTableProperties(t *testing.T) {
	cfg, err := Load(tempFile(t, `
tableProperties:
  write.target-file-size-bytes: 2.68435456e+08 # how Helm writes large numbers
  write.parquet.compression-level: 9
resources:
  - {version: v1, resource: pods, tableProperties: {write.target-file-size-bytes: 1000, write.parquet.compression-codec: gzip}}
  - {version: v1, resource: nodes}
`))
	if err != nil {
		t.Fatal(err)
	}
	all := map[string]string{"write.target-file-size-bytes": "268435456", "write.parquet.compression-level": "9"}
	pods := map[string]string{"write.target-file-size-bytes": "1000", "write.parquet.compression-level": "9", "write.parquet.compression-codec": "gzip"}
	for name, want := range map[string]map[string]string{"core_pods": pods, "core_nodes": all, "icekube_errors": all} {
		if got := cfg.TablePropertiesOf(table.Identifier{"k8s", name}); !maps.Equal(got, want) {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
	}

	for props, want := range map[string]string{
		"write.target-file-size-bytes: 512MB":        "positive integer",
		"write.parquet.row-group-size-bytes: 0":      "positive integer",
		"write.parquet.compression-codec: zstandard": "one of",
		"write.parquet.compression-level: high":      "integer",
		"write.parquet.compression-level: 23":        "between -5 and 22 for zstd",
		"icekube.mode: upsert":                       "cannot be set",
		"format-version: 3":                          "cannot be set",
		"'bad,key': value":                           "invalid property name",
		"'': value":                                  "invalid property name",
	} {
		for _, content := range []string{
			"tableProperties: {" + props + "}\nresources: [{version: v1, resource: pods}]\n",
			"resources: [{version: v1, resource: pods, tableProperties: {" + props + "}}]\n",
		} {
			if _, err := Load(tempFile(t, content)); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: err=%v, want %q", props, err, want)
			}
		}
	}
}

// The level may be set for all tables, and the codec for one of them.
func TestCompressionLevelOfInheritedCodec(t *testing.T) {
	for level, want := range map[string]string{"9": "", "-1": "", "15": "resource[0]: tableProperties: invalid write.parquet.compression-level 15: must be between 0 and 11 for brotli"} {
		_, err := Load(tempFile(t, "tableProperties: {write.parquet.compression-level: "+level+"}\n"+
			"resources: [{version: v1, resource: pods, tableProperties: {write.parquet.compression-codec: brotli}}]\n"))
		if (want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("level %s: err=%v, want %q", level, err, want)
		}
	}
}

func TestTuningDefaults(t *testing.T) {
	const resources = "resources: [{version: v1, resource: pods}]\n"
	cfg, err := Load(tempFile(t, "shard: {mode: lease}\n"+resources))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ got, want any }{
		"listPageSize":                    {cfg.ListPageSize, int64(500)},
		"kubeconfigPollInterval":          {cfg.KubeconfigPollInterval, 30 * time.Second},
		"reprobeInterval":                 {cfg.ReprobeInterval, 10 * time.Minute},
		"errorInterval":                   {cfg.ErrorInterval, 15 * time.Minute},
		"maxStreamBackoff":                {cfg.MaxStreamBackoff, 30 * time.Second},
		"maxClusterBackoff":               {cfg.MaxClusterBackoff, 5 * time.Minute},
		"staleGrace":                      {cfg.StaleGrace, 10 * time.Minute},
		"orphanSweepInterval":             {cfg.OrphanSweepInterval, time.Hour},
		"leaseDuration":                   {cfg.Shard.LeaseDuration, 30 * time.Second},
		"maxCommitAttempts":               {cfg.Catalog.MaxCommitAttempts, 5},
		"commitTimeout":                   {cfg.Catalog.CommitTimeout, 5 * time.Minute},
		"discovery.searchTimeout":         {cfg.Discovery.SearchTimeout, 2 * time.Minute},
		"discovery.maxConcurrentAccounts": {cfg.Discovery.MaxConcurrentAccounts, 32},
		"discovery.maxConcurrentRequests": {cfg.Discovery.MaxConcurrentRequests, 8},
	} {
		if tc.got != tc.want {
			t.Errorf("%s defaults to %v, want %v", name, tc.got, tc.want)
		}
	}
	if _, err := Load(tempFile(t, "shard: {mode: lease, leaseDuration: 1s}\n"+resources)); err == nil || !strings.Contains(err.Error(), "leaseDuration") {
		t.Errorf("short lease: %v", err)
	}
}

func TestClusterBucketsConfig(t *testing.T) {
	cfg, err := Load(tempFile(t, `
clusterBuckets: 32
resources:
  - {version: v1, resource: pods}
  - {version: v1, resource: namespaces, clusterBuckets: 0}
  - {version: v1, resource: nodes, clusterBuckets: 8}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Resources[0].EffectiveClusterBuckets(); got != 32 {
		t.Errorf("pods clusterBuckets = %d, want 32", got)
	}
	if got := cfg.Resources[1].EffectiveClusterBuckets(); got != 0 {
		t.Errorf("namespaces clusterBuckets = %d, want 0", got)
	}
	if got := cfg.Resources[2].EffectiveClusterBuckets(); got != 8 {
		t.Errorf("nodes clusterBuckets = %d, want 8", got)
	}

	defCfg, err := Load(tempFile(t, "resources: [{version: v1, resource: pods}]\n"))
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if got := defCfg.Resources[0].EffectiveClusterBuckets(); got != -1 {
		t.Errorf("default clusterBuckets = %d, want -1 (identity)", got)
	}

	if _, err := Load(tempFile(t, "clusterBuckets: -1\nresources: [{version: v1, resource: pods}]\n")); err == nil {
		t.Error("expected error for negative global clusterBuckets")
	}
	if _, err := Load(tempFile(t, "resources: [{version: v1, resource: pods, clusterBuckets: -2}]\n")); err == nil {
		t.Error("expected error for negative resource clusterBuckets")
	}
}

func TestCoalesceDefaults(t *testing.T) {
	cfg, err := Load(tempFile(t, `
resources:
  - {version: v1, resource: pods}
  - {version: v1, resource: configmaps, coalesce: true}
  - {group: apps, version: v1, resource: deployments, mode: upsert}
  - {group: apps, version: v1, resource: daemonsets, mode: upsert, coalesce: false}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Resources[0].ShouldCoalesce() {
		t.Error("append default should not coalesce")
	}
	if !cfg.Resources[1].ShouldCoalesce() {
		t.Error("append with coalesce: true should coalesce")
	}
	if !cfg.Resources[2].ShouldCoalesce() {
		t.Error("upsert default should coalesce")
	}
	if !cfg.Resources[3].ShouldCoalesce() {
		t.Error("upsert must always coalesce even when coalesce: false")
	}
}
