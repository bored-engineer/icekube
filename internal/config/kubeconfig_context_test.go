package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestInvalidContextDoesNotAffectOthers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	broken := strings.Replace(kubeconfigV2, "server: https://c2.example.com", "server: https://c2.example.com\n    certificate-authority: /nonexistent/ca.crt", 1)
	if broken == kubeconfigV2 {
		t.Fatal("fixture did not change")
	}

	writeFile(t, path, broken)
	clusters, invalid, err := LoadClustersFromKubeconfig(path, nil)
	if err != nil {
		t.Fatalf("LoadClustersFromKubeconfig: %v", err)
	}
	if len(clusters) != 1 || clusters["c1"].Name != "c1" || invalid["c2"] == nil {
		t.Fatalf("clusters=%v invalid=%v", clusters, invalid)
	}

	// A context that breaks on reload must not look like a removed cluster.
	writeFile(t, path, kubeconfigV2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := make(chan map[string]ClusterEntry, 4)
	reload := make(chan struct{}, 1)
	w := &KubeconfigWatcher{Path: path, Debounce: 10 * time.Millisecond, PollInterval: time.Minute, ReloadCh: reload}
	go func() { _ = w.Run(ctx, func(m map[string]ClusterEntry) { updates <- m }) }()
	before := <-updates

	writeFile(t, path, strings.Replace(broken, "tok-2", "tok-3", 1))
	reload <- struct{}{}
	select {
	case after := <-updates:
		if len(after) != 2 || after["c2"].Fingerprint != before["c2"].Fingerprint {
			t.Fatalf("c2 was not kept: %+v", after)
		}
		if after["c1"].Fingerprint == before["c1"].Fingerprint {
			t.Fatal("c1 did not pick up its rotated token")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for reload")
	}
}

func TestProxyURLChangesFingerprint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	fingerprint := func(content string) string {
		t.Helper()
		writeFile(t, path, content)
		clusters, _, err := LoadClustersFromKubeconfig(path, nil)
		if err != nil {
			t.Fatalf("LoadClustersFromKubeconfig: %v", err)
		}
		return clusters["c1"].Fingerprint
	}
	const server = "server: https://c1.example.com"
	proxied := strings.Replace(kubeconfigV1, server, server+"\n    proxy-url: http://proxy.example.com", 1)
	if fingerprint(kubeconfigV1) == fingerprint(proxied) {
		t.Fatal("proxy-url change does not restart the cluster")
	}
}

func TestApplyDefaultsExpandsHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfg := &Config{
		Kubeconfig: "~/.kube/config",
		Catalog:    CatalogConfig{Name: "c", Namespace: "k8s"},
		Resources:  []ResourceConfig{{Version: "v1", Resource: "pods"}},
	}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}
	if want := filepath.Join(home, ".kube", "config"); cfg.Kubeconfig != want {
		t.Fatalf("Kubeconfig = %q, want %q", cfg.Kubeconfig, want)
	}
}
