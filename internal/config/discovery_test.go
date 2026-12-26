package config

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

// A cluster missing from the kubeconfig for a moment must not count as removed, which
// would delete all of its objects.
func TestRemovalGrace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	writeFile(t, path, kubeconfigV2)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	updates := make(chan map[string]ClusterEntry, 16)
	const grace = time.Second
	w := &KubeconfigWatcher{Path: path, Debounce: time.Millisecond, PollInterval: 20 * time.Millisecond, RemovalGrace: grace}
	go func() { _ = w.Run(ctx, func(m map[string]ClusterEntry) { updates <- m }) }()
	next := func() map[string]ClusterEntry {
		t.Helper()
		select {
		case m := <-updates:
			return m
		case <-ctx.Done():
			t.Fatal("timed out waiting for an update")
			return nil
		}
	}
	first := next()
	without := strings.Replace(kubeconfigV1, "tok-1", "tok-2", 1) // c2 is gone, c1 unchanged

	// Back within the grace period: nothing may restart, and the period starts over.
	writeFile(t, path, without)
	if m := next(); !sameClusters(m, first) {
		t.Fatalf("missing cluster was not kept as it was: %v", m)
	}
	time.Sleep(grace / 2)
	writeFile(t, path, kubeconfigV2)
	if m := next(); !sameClusters(m, first) {
		t.Fatalf("returned cluster differs: %v", m)
	}

	gone := time.Now()
	writeFile(t, path, without)
	for {
		m := next()
		if _, kept := m["c2"]; kept {
			continue
		}
		if waited := time.Since(gone); waited < grace {
			t.Fatalf("removed after %v", waited)
		}
		if len(m) != 1 || m["c1"].Fingerprint != first["c1"].Fingerprint {
			t.Fatalf("other cluster affected: %v", m)
		}
		return
	}
}

func TestRemovalGraceDefault(t *testing.T) {
	const resources = "resources: [{version: v1, resource: pods}]\n"
	for content, want := range map[string]time.Duration{"": time.Hour, "removalGrace: 0s\n": 0, "removalGrace: 5m\n": 5 * time.Minute} {
		if cfg, err := Load(tempFile(t, content+resources)); err != nil || *cfg.RemovalGrace != want {
			t.Errorf("%q: err=%v, want %v", content, err, want)
		}
	}
	if _, err := Load(tempFile(t, "removalGrace: -1s\n"+resources)); err == nil {
		t.Error("negative removalGrace accepted")
	}
}

// "icekube token" must work without the binary being there to run.
func TestOwnExecPluginRunsInProcess(t *testing.T) {
	t.Setenv("PATH", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
	var auth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { auth = r.Header.Get("Authorization") }))
	defer srv.Close()
	load := func(cluster string) (map[string]ClusterEntry, map[string]error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "kubeconfig")
		content := strings.Replace(kubeconfigV1, "token: tok-1", `exec:
      apiVersion: client.authentication.k8s.io/v1
      command: icekube
      args: [token, eks, --region, us-east-1`+cluster+`]
      interactiveMode: Never`, 1)
		writeFile(t, path, strings.Replace(content, "https://c1.example.com", srv.URL+"\n    insecure-skip-tls-verify: true", 1))
		clusters, invalid, err := LoadClustersFromKubeconfig(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		return clusters, invalid
	}
	a, _ := load(", --cluster, a")
	client, err := rest.HTTPClientFor(a["c1"].RestConfig)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !strings.HasPrefix(auth, "Bearer k8s-aws-v1.") {
		t.Fatalf("Authorization = %q", auth)
	}
	if b, _ := load(", --cluster, b"); a["c1"].Fingerprint == b["c1"].Fingerprint {
		t.Fatal("changed arguments do not restart the cluster")
	}
	if _, invalid := load(""); invalid["c1"] == nil {
		t.Fatal("missing --cluster was not reported")
	}
}

func TestDiscoveryValidation(t *testing.T) {
	for discovery, want := range map[string]string{
		"eks: [{regions: [a]}, {regions: [b]}]":                                                                                             "",
		"eks: [{regions: [a], accountRole: r, accounts: [012345678901]}]":                                                                   "",
		"eks: [{regions: [a]}, {}]":                                                                                                         "",
		"eks: [{regionFilter: 'region.name != \"a\"'}]":                                                                                     "",
		"eks: [{regions: [a]}, {regions: [a], regionFilter: 'true'}]":                                                                       "eks[1]: regions",
		"eks: [{regions: [a], externalID: x}]":                                                                                              "roleARN",
		"eks: [{regions: [a], accounts: ['012345678901']}]":                                                                                 "accountRole",
		"eks: [{regions: [a], accountRole: r, accounts: [1.23456789012e+11]}]":                                                              "12 digits",
		"eks: [{regions: [a], accountRole: 'arn:aws:iam::1:role/r'}]":                                                                       "not an ARN",
		"gke: [{}, {accountFilter: 'true'}]":                                                                                                "",
		"gke: [{projects: [a], accountFilter: 'true'}]":                                                                                     "mutually exclusive",
		"eks: [{clusters: ['arn:aws:eks:us-east-1:012345678901:cluster/a']}]":                                                               "",
		"eks: [{accountRole: r, roleARN: 'arn:aws:iam::012345678902:role/r', clusters: ['arn:aws:eks:a:012345678901:cluster/a']}]":          "",
		"eks: [{roleARN: 'arn:aws:iam::012345678902:role/r', clusters: ['arn:aws:eks:us-east-1:012345678901:cluster/a']}]":                  "not in the account of roleARN",
		"eks: [{clusters: [main]}]":                                                                                                         "must be an ARN",
		"eks: [{regions: [a], clusters: ['arn:aws:eks:a:012345678901:cluster/a']}]":                                                         "cannot be combined",
		"gke: [{clusters: [projects/a/locations/us/clusters/b]}, {projects: [a]}]":                                                          "",
		"gke: [{clusters: [a/us/b]}]":                                                                                                       "invalid cluster",
		"gke: [{clusters: [projects/a/locations/us/clusters/b], projects: [a]}]":                                                            "cannot be combined",
		"aks: [{clusters: [/subscriptions/a/resourcegroups/b_(c)/providers/microsoft.containerservice/managedClusters/d]}]":                 "",
		"aks: [{clusters: [/subscriptions/a/resourceGroups/b]}]":                                                                            "invalid cluster",
		"aks: [{subscriptions: [a], clusters: [/subscriptions/a/resourceGroups/b/providers/Microsoft.ContainerService/managedClusters/d]}]": "cannot be combined",
		"gke: [{scopes: [projects/a]}]":                                                                                                     "invalid scope",
		"gke: [{projects: [a], endpoint: private}]":                                                                                         "invalid endpoint",
		"aks: [{}, {tenantID: b}]":                                                                                                          "",
		"aks: [{clientID: b}]":                                                                                                              "tenantID",
		"eks: {regions: [a]}":                                                                                                               "cannot unmarshal",
	} {
		_, err := Load(tempFile(t, "resources: [{version: v1, resource: pods}]\ndiscovery: {"+discovery+"}\n"))
		if (want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err=%v, want %q", discovery, err, want)
		}
	}
}

// Contexts with a shared user must each log in to their own cluster, and only what
// matters for that may restart a cluster.
func TestClusterMetadata(t *testing.T) {
	t.Setenv("PATH", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
	var auth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { auth = r.Header.Get("Authorization") }))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	load := func(region, tag string) map[string]ClusterEntry {
		t.Helper()
		content := "apiVersion: v1\nkind: Config\nusers: [{name: u, user: {exec: {apiVersion: client.authentication.k8s.io/v1, command: icekube, args: [token, eks], provideClusterInfo: true, interactiveMode: Never}}}]\n"
		clusters, contexts := "clusters:\n", "contexts:\n"
		for _, name := range []string{"a", "b"} {
			clusters += "- {name: " + name + ", cluster: {server: '" + srv.URL + "', insecure-skip-tls-verify: true, extensions: [{name: client.authentication.k8s.io/exec, extension: {provider: eks, name: " + name + ", location: " + region + ", tags: {t: " + tag + "}}}]}}\n"
			contexts += "- {name: " + name + ", context: {cluster: " + name + ", user: u}}\n"
		}
		writeFile(t, path, content+clusters+contexts)
		entries, invalid, err := LoadClustersFromKubeconfig(path, nil)
		if err != nil || len(invalid) != 0 || len(entries) != 2 {
			t.Fatalf("entries=%v invalid=%v err=%v", entries, invalid, err)
		}
		return entries
	}
	first := load("us-east-1", "x")
	if first["a"].Fingerprint == first["b"].Fingerprint {
		t.Error("both contexts have the login of the same cluster")
	}
	tokens := map[string]bool{}
	for _, entry := range first {
		client, err := rest.HTTPClientFor(entry.RestConfig)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		tokens[auth] = true
	}
	if len(tokens) != 2 {
		t.Errorf("%d different tokens for 2 clusters", len(tokens))
	}
	tagged, moved := load("us-east-1", "y")["a"], load("us-east-2", "x")["a"]
	if tagged.Fingerprint != first["a"].Fingerprint || tagged.Metadata == first["a"].Metadata {
		t.Error("a new tag must change the metadata but not the fingerprint")
	}
	if moved.Fingerprint == first["a"].Fingerprint {
		t.Error("another region does not restart the cluster")
	}
}

func TestNoKubeconfigMeansInCluster(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("KUBECONFIG", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	const resources = "resources: [{version: v1, resource: pods}]\n"
	cfg, err := Load(tempFile(t, resources))
	if err != nil || cfg.Kubeconfig != "" || cfg.ClusterName != DefaultClusterName {
		t.Fatalf("cfg=%+v err=%v", cfg, err)
	}
	if _, err := InCluster(cfg.ClusterName); err == nil || !strings.Contains(err.Error(), "no kubeconfig") {
		t.Fatalf("outside of a cluster: %v", err)
	}
	t.Setenv("KUBECONFIG", "/some/config")
	if cfg, err := Load(tempFile(t, resources)); err != nil || cfg.Kubeconfig != "/some/config" {
		t.Fatalf("KUBECONFIG ignored: %+v %v", cfg, err)
	}
}
