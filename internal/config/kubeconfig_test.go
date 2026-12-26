package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const kubeconfigV1 = `apiVersion: v1
kind: Config
clusters:
- name: c1
  cluster:
    server: https://c1.example.com
users:
- name: u1
  user:
    token: tok-1
contexts:
- name: c1
  context:
    cluster: c1
    user: u1
`

const kubeconfigV2 = `apiVersion: v1
kind: Config
clusters:
- name: c1
  cluster:
    server: https://c1.example.com
- name: c2
  cluster:
    server: https://c2.example.com
users:
- name: u1
  user:
    token: tok-2
contexts:
- name: c1
  context:
    cluster: c1
    user: u1
- name: c2
  context:
    cluster: c2
    user: u1
`

func TestKubeconfigWatcherAtomicReloadAndInvalidRetention(t *testing.T) {
	dir := t.TempDir()
	kcPath := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kcPath, []byte(kubeconfigV1), 0o600); err != nil {
		t.Fatalf("write v1: %v", err)
	}

	updates := make(chan map[string]ClusterEntry, 4)
	reloadCh := make(chan struct{}, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &KubeconfigWatcher{
		Path:         kcPath,
		Debounce:     50 * time.Millisecond,
		PollInterval: 5 * time.Second,
		ReloadCh:     reloadCh,
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx, func(m map[string]ClusterEntry) {
			updates <- m
		})
	}()

	// 1. Initial load: 1 cluster (c1).
	initial := <-updates
	if len(initial) != 1 || initial["c1"].Name != "c1" {
		t.Fatalf("unexpected initial clusters: %+v", initial)
	}
	fpV1 := initial["c1"].Fingerprint

	// 2. Write malformed kubeconfig -> must be ignored without firing onChange.
	if err := os.WriteFile(kcPath, []byte("not: [valid: yaml"), 0o600); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	reloadCh <- struct{}{}
	select {
	case got := <-updates:
		t.Fatalf("expected corrupt kubeconfig to be rejected, got update: %+v", got)
	case <-time.After(150 * time.Millisecond):
	}

	// 3. Atomic rename swap to v2 (adds c2 and rotates c1 token).
	tmp := filepath.Join(dir, "kubeconfig.new")
	if err := os.WriteFile(tmp, []byte(kubeconfigV2), 0o600); err != nil {
		t.Fatalf("write v2 tmp: %v", err)
	}
	if err := os.Rename(tmp, kcPath); err != nil {
		t.Fatalf("atomic rename: %v", err)
	}

	select {
	case updated := <-updates:
		if len(updated) != 2 || updated["c2"].Name != "c2" {
			t.Fatalf("expected 2 clusters after reload, got %+v", updated)
		}
		if updated["c1"].Fingerprint == fpV1 {
			t.Fatalf("expected c1 fingerprint to change after token rotation")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for kubeconfig reload")
	}

	cancel()
	<-errCh
}

func TestWatcherReloadsExternalCAAndSIGHUP(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config")
	ca := filepath.Join(dir, "ca.pem")
	writeFile(t, ca, "old")
	writeFile(t, path, strings.Replace(kubeconfigV1, "server:", "certificate-authority: ca.pem\n    server:", 1))
	reload := make(chan struct{}, 1)
	w := KubeconfigWatcher{Path: path, ReloadCh: reload, PollInterval: 25 * time.Millisecond}
	changes := make(chan string, 4)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	go func() { _ = w.Run(ctx, func(m map[string]ClusterEntry) { changes <- m["c1"].Fingerprint }) }()
	next := func() string {
		select {
		case fp := <-changes:
			return fp
		case <-ctx.Done():
			t.Fatal("missing reload")
			return ""
		}
	}
	initial := next()
	writeFile(t, ca, "new")
	rotated := next()
	if rotated == initial {
		t.Fatal("CA rotation did not change fingerprint")
	}
	reload <- struct{}{}
	if next() == rotated {
		t.Fatal("SIGHUP did not force a fresh client")
	}
}

// client-go picks up rotated tokens by itself, so they must not restart the streams.
func TestTokenFileRotationKeepsFingerprint(t *testing.T) {
	dir := t.TempDir()
	path, token := filepath.Join(dir, "config"), filepath.Join(dir, "token")
	writeFile(t, path, strings.Replace(kubeconfigV1, "token: tok-1", "tokenFile: token", 1))
	fingerprint := func(content string) string {
		writeFile(t, token, content)
		clusters, invalid, err := LoadClustersFromKubeconfig(path, nil)
		if err != nil || len(invalid) > 0 {
			t.Fatal(invalid, err)
		}
		if clusters["c1"].RestConfig.BearerTokenFile != token {
			t.Fatalf("token file is %q", clusters["c1"].RestConfig.BearerTokenFile)
		}
		return clusters["c1"].Fingerprint
	}
	if fingerprint("old") != fingerprint("new") {
		t.Fatal("fingerprint changed")
	}
}
