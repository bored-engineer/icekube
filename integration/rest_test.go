//go:build integration

package integration

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bored-engineer/icekube/internal/compactor"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
	"github.com/bored-engineer/icekube/internal/runner"
)

// TestKindREST runs against a disposable kind cluster and an Iceberg REST
// fixture sharing a file warehouse with this process. See run.sh.
func TestKindREST(t *testing.T) {
	path, uri := os.Getenv("ICEKUBE_KIND_CONFIG"), os.Getenv("ICEKUBE_REST_URI")
	if path == "" || uri == "" {
		t.Fatal("use integration/run.sh")
	}
	raw, err := clientcmd.LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw.Contexts) != 1 || !strings.HasPrefix(raw.CurrentContext, "kind-icekube-") {
		t.Fatal("expected a dedicated icekube kind cluster")
	}
	rest, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kubernetes.NewForConfig(rest)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	maps := client.CoreV1().ConfigMaps("default")
	obj, err := maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{GenerateName: "icekube-smoke-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	store, err := icebergstore.Load(ctx, "smoke", map[string]string{"type": "rest", "uri": uri})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Kubeconfig: path, FlushInterval: 250 * time.Millisecond, Resources: []config.ResourceConfig{
		{Version: "v1", Resource: "configmaps", Mode: "append"},
		{Version: "v1", Resource: "configmaps", TableName: "current_maps", Mode: "upsert", PreferJSON: true},
	}}
	if err := cfg.ApplyDefaults(); err != nil {
		t.Fatal(err)
	}
	r := runner.New(cfg, store, nil)
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	wait := func(want bool) {
		t.Helper()
		for _, rc := range cfg.Resources {
			id := rc.EffectiveTableIdent(cfg.Catalog.Namespace)
			for {
				if ctx.Err() != nil {
					t.Fatalf("waiting for %v live=%v: %v", id, want, ctx.Err())
				}
				if r.Ready() {
					live, err := containsUID(ctx, store, id, rc.IsUpsert(), raw.CurrentContext, string(obj.UID))
					if err == nil && live == want {
						break
					}
					if err != nil && !icebergstore.IsNotFound(err) {
						t.Fatal(err)
					}
				}
				time.Sleep(250 * time.Millisecond)
			}
		}
	}
	wait(true)
	if err := maps.Delete(ctx, obj.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	wait(false)
	for _, rc := range cfg.Resources {
		id := rc.EffectiveTableIdent(cfg.Catalog.Namespace)
		if _, err := compactor.CompactTable(ctx, store.Catalog(), id, compactor.Options{MinFilesToCompact: 1}); err != nil {
			t.Fatal(err)
		}
	}
	wait(false)
}

func containsUID(ctx context.Context, store *icebergstore.Store, id table.Identifier, upsert bool, cluster, uid string) (bool, error) {
	if !upsert {
		uids, err := store.ScanLiveUIDs(ctx, id, cluster)
		_, live := uids[uid]
		return live, err
	}
	tbl, err := store.LoadTable(ctx, id)
	if err != nil {
		return false, err
	}
	if tbl.CurrentSnapshot() == nil {
		return false, nil
	}
	rows, err := tbl.Scan(table.WithSelectedFields("_icekube_uid"), table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("_icekube_uid"), uid))).ToArrowTable(ctx)
	if err != nil {
		return false, err
	}
	defer rows.Release()
	return rows.NumRows() > 0, nil
}
