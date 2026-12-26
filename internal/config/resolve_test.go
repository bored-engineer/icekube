package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testCAPEM = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n"

func TestDuplicateTablesRejected(t *testing.T) {
	for name, resources := range map[string][]ResourceConfig{
		"same tableName": {{Version: "v1", Resource: "pods", TableName: "x"}, {Version: "v1", Resource: "nodes", TableName: "X"}},
		"two versions":   {{Group: "autoscaling", Version: "v1", Resource: "hpas"}, {Group: "autoscaling", Version: "v2", Resource: "hpas"}},
		"metadata table": {{Version: "v1", Resource: "pods", TableName: "icekube_errors"}},
		"view name":      {{Version: "v1", Resource: "pods", TableName: "p"}, {Version: "v1", Resource: "nodes", TableName: "p_current"}},
	} {
		cfg := Config{Resources: resources}
		if err := cfg.ApplyDefaults(); err == nil || !strings.Contains(err.Error(), "tableName") {
			t.Errorf("%s: err=%v, want a duplicate table error", name, err)
		}
	}
	cfg := Config{Resources: []ResourceConfig{
		{Group: "autoscaling", Version: "v1", Resource: "hpas", TableName: "hpas_v1"}, {Group: "autoscaling", Version: "v2", Resource: "hpas"},
	}}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Errorf("distinct tables rejected: %v", err)
	}
}

func TestRelativeCertificateAuthority(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "kubeconfig")
	writeFile(t, filepath.Join(dir, "ca.crt"), testCAPEM)
	writeFile(t, path, strings.Replace(kubeconfigV1, "server: https://c1.example.com", "server: https://c1.example.com\n    certificate-authority: ca.crt", 1))
	clusters, invalid, err := LoadClustersFromKubeconfig(path, nil)
	if err != nil || len(invalid) != 0 || len(clusters) != 1 {
		t.Fatalf("clusters=%d invalid=%v err=%v", len(clusters), invalid, err)
	}
}

func TestInvalidContextRecoversWithoutKubeconfigChange(t *testing.T) {
	dir := t.TempDir()
	path, ca := filepath.Join(dir, "kubeconfig"), filepath.Join(dir, "ca.crt")
	writeFile(t, path, strings.Replace(kubeconfigV2, "server: https://c2.example.com", "server: https://c2.example.com\n    certificate-authority: "+ca, 1))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := make(chan int, 100)
	go func() {
		_ = (&KubeconfigWatcher{Path: path, PollInterval: 20 * time.Millisecond}).Run(ctx, func(m map[string]ClusterEntry) { updates <- len(m) })
	}()
	next := func() int {
		select {
		case n := <-updates:
			return n
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for an update")
			return 0
		}
	}
	if n := next(); n != 1 {
		t.Fatalf("%d clusters initially, want 1", n)
	}
	time.Sleep(200 * time.Millisecond)
	if len(updates) != 0 {
		t.Fatal("unchanged clusters were reported again")
	}
	if err := os.WriteFile(ca, []byte(testCAPEM), 0o600); err != nil {
		t.Fatal(err)
	}
	if n := next(); n != 2 {
		t.Fatalf("%d clusters after the CA file appeared, want 2", n)
	}
}
