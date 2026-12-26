package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/client-go/rest"
)

func tempFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadRejectsMistakes(t *testing.T) {
	const resources = "resources: [{version: v1, resource: pods}]\n"
	for name, tc := range map[string]struct{ content, want string }{
		"misspelled option":          {"staleTtl: 24h\n" + resources, "staleTtl"},
		"misspelled resource option": {"resources: [{version: v1, resource: pods, partitionByDays: false}]\n", "partitionByDays"},
		"snapshots without days":     {"resources: [{version: v1, resource: pods, partitionByDay: false, dailySnapshot: true}]\n", "dailySnapshot"},
		"snapshots in upsert mode":   {"resources: [{version: v1, resource: pods, mode: upsert, dailySnapshot: true}]\n", "dailySnapshot"},
		"empty file":                 {"", "no resources"},
		"no resources":               {"owner: a\n", "no resources"},
		"invalid lease group":        {"shard: {mode: lease, leaseGroup: 'bad/group'}\n" + resources, "leaseGroup"},
	} {
		if _, err := Load(tempFile(t, tc.content)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err=%v, want %q", name, err, tc.want)
		}
	}
	for content, daily := range map[string]bool{
		"staleTTL: 0s\n" + resources:                                          true,
		"resources: [{version: v1, resource: pods, dailySnapshot: false}]\n":  false,
		"resources: [{version: v1, resource: pods, partitionByDay: false}]\n": false,
		"resources: [{version: v1, resource: pods, mode: upsert}]\n":          false,
	} {
		if cfg, err := Load(tempFile(t, content)); err != nil || cfg.Resources[0].ShouldSnapshotDaily() != daily {
			t.Errorf("%q: err=%v, want dailySnapshot=%v", content, err, daily)
		}
	}
	if _, err := Load("../../config.example.yaml"); err != nil {
		t.Errorf("config.example.yaml: %v", err)
	}
	t.Setenv("SHARD_COUNT", "three")
	if _, err := Load(tempFile(t, resources)); err == nil || !strings.Contains(err.Error(), "SHARD_COUNT") {
		t.Errorf("invalid SHARD_COUNT: err=%v", err)
	}
}

// Kubeconfigs may use the oidc auth-provider, which client-go only supports if
// its plugin is linked in.
func TestOIDCAuthProviderIsAvailable(t *testing.T) {
	clusters, invalid, err := LoadClustersFromKubeconfig(tempFile(t, `
apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "https://127.0.0.1:1"}}]
users: [{name: u, user: {auth-provider: {name: oidc, config: {idp-issuer-url: "https://127.0.0.1:1", client-id: a, id-token: t}}}}]
contexts: [{name: c, context: {cluster: c, user: u}}]
`), nil)
	if err != nil || len(invalid) > 0 {
		t.Fatalf("load: %v %v", err, invalid)
	}
	if _, err := rest.HTTPClientFor(clusters["c"].RestConfig); err != nil {
		t.Fatalf("HTTPClientFor: %v", err)
	}
}
