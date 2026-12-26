package runner

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go/table"
	"k8s.io/apimachinery/pkg/runtime"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

// Changed tags are recorded without interrupting the streams.
func TestMetadataUpdateIsRecorded(t *testing.T) {
	cat := newTestCatalog(t)
	r := newTestRunner(t, icebergstore.NewStore(cat), "append")
	f := &fakeCluster{rv: "100", initial: []string{jsonWatchEvent("ADDED", "pod", "50", "n")}, watch: holdWatch}
	entry := f.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	set := func(tag string) {
		entry.Metadata = tag
		entry.RawCluster = &clientcmdapi.Cluster{Extensions: map[string]runtime.Object{
			"x": &runtime.Unknown{Raw: []byte(`{"tag":"` + tag + `"}`), ContentType: runtime.ContentTypeJSON}}}
		r.reconcileClusters(ctx, map[string]config.ClusterEntry{entry.Name: entry}, []string{r.selfPeer()})
	}
	// rows returns the recorded extension of each row, waiting for n of them.
	rows := func(n int) string {
		t.Helper()
		for ctx.Err() == nil {
			if tbl, err := cat.LoadTable(ctx, table.Identifier{"k8s", icebergstore.ClustersTableName}); err == nil {
				at, err := tbl.Scan().ToArrowTable(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if at.NumRows() >= int64(n) {
					var out strings.Builder
					rdr := array.NewTableReader(at, 0)
					for rdr.Next() {
						raw, err := rdr.RecordBatch().MarshalJSON()
						if err != nil {
							t.Fatal(err)
						}
						out.Write(raw)
					}
					if at.NumRows() > int64(n) {
						t.Fatalf("%d rows, want %d", at.NumRows(), n)
					}
					return out.String()
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %d rows", n)
		return ""
	}
	recorded := func(out, tag string) bool { return strings.Contains(out, fmt.Sprintf(`{\"tag\":\"%s\"}`, tag)) }
	set("one")
	if out := rows(1); !recorded(out, "one") {
		t.Fatalf("extension not recorded: %s", out)
	}
	for f.watches.Load() == 0 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	set("one") // unchanged
	set("two")
	if out := rows(2); !recorded(out, "one") || !recorded(out, "two") {
		t.Fatalf("new extension not recorded: %s", out)
	}
	if n := f.watches.Load(); n != 1 {
		t.Fatalf("%d watches, want the first one to go on", n)
	}
	r.stopAll()
}
