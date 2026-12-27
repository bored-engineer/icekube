package runner

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/config"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

// futurePod is a pod with a field that the compiled types do not have.
type futurePod struct{ *corev1.Pod }

func (p futurePod) Marshal() ([]byte, error) {
	raw, err := p.Pod.Marshal()
	raw = protowire.AppendTag(raw, 2000, protowire.BytesType)
	return protowire.AppendString(raw, "kept"), err
}

// Clusters whose schema has unknown fields are read as protobuf until an object has one. Then
// the stream continues with JSON, and neither loses that field nor any object.
func TestUnknownFieldSwitchesToJSON(t *testing.T) {
	pod := func(uid, rv string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: uid, UID: types.UID(uid), ResourceVersion: rv}}
	}
	end := pod("", "100")
	end.Annotations = map[string]string{"k8s.io/initial-events-end": "true"}
	const jsonFuturePod = `{"type":"ADDED","object":{"metadata":{"name":"b","uid":"b","resourceVersion":"RV"},"future":"kept"}}` + "\n"

	for _, mode := range []string{"append", "upsert"} {
		for _, during := range []string{"list", "watch"} {
			t.Run(mode+"/"+during, func(t *testing.T) {
				cat := newTestCatalog(t)
				r := newTestRunner(t, icebergstore.NewStore(cat), mode)
				var protoRequests, jsonRequests atomic.Int32
				serve := func(w http.ResponseWriter, req *http.Request) {
					list := req.URL.Query().Get("sendInitialEvents") == "true"
					if !strings.Contains(req.Header.Get("Accept"), "protobuf") {
						jsonRequests.Add(1)
						if list {
							_, _ = w.Write([]byte(jsonWatchEvent("ADDED", "a", "90", "n") + strings.Replace(jsonFuturePod, "RV", "95", 1) + initialEventsEnd))
							return
						}
						if during == "watch" {
							if rv := req.URL.Query().Get("resourceVersion"); rv != "100" {
								t.Errorf("JSON watch started at %s, want 100", rv)
							}
							_, _ = w.Write([]byte(strings.Replace(jsonFuturePod, "RV", "105", 1)))
						}
						holdWatch(w, req)
						return
					}
					protoRequests.Add(1)
					w.Header().Set("Content-Type", batch.ContentTypeProtobuf+";stream=watch")
					if list {
						_, _ = w.Write(makeProtoWatchFrame(t, batch.OpAdded, pod("a", "90")))
						if during == "list" {
							_, _ = w.Write(makeProtoWatchFrame(t, batch.OpAdded, futurePod{pod("b", "95")}))
						}
						_, _ = w.Write(makeProtoWatchFrame(t, "BOOKMARK", end))
						return
					}
					_, _ = w.Write(makeProtoWatchFrame(t, batch.OpAdded, futurePod{pod("b", "105")}))
					holdWatch(w, req)
				}
				inner := newJSONAPIServer(t, podsAvailable, serve)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path == "/openapi/v3/api/v1" {
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(strings.Replace(testOpenAPIV3CoreV1, `"spec": {`, `"future": {"type": "string"}, "spec": {`, 1)))
						return
					}
					inner.Config.Handler.ServeHTTP(w, req)
				}))
				t.Cleanup(func() {
					srv.CloseClientConnections()
					srv.Close()
				})
				entry := config.ClusterEntry{Name: "c", Fingerprint: srv.URL, RestConfig: &rest.Config{Host: srv.URL}}

				rowB := "b@95 ADDED"
				if during == "watch" {
					rowB = "b@105 ADDED"
				}
				want := []string{rowB, "a@90 ADDED"}
				slices.Sort(want)
				streamUntil(t, r, entry, func() bool {
					return jsonRequests.Load() > 0 && checkpoint(t, cat, "c") != nil && slices.Equal(tableRows(t, cat), want)
				})

				tbl, err := cat.LoadTable(t.Context(), podsIdent)
				if err != nil {
					t.Fatal(err)
				}
				rows, err := tbl.Scan().ToArrowTable(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Release()
				if got := rows.Column(rows.Schema().FieldIndices("future")[0]).Data(); got.Len()-got.NullN() != 1 {
					t.Errorf("future column: %v", got.Chunks())
				}
				if n := protoRequests.Load(); (during == "list" && n != 1) || (during == "watch" && n != 2) {
					t.Errorf("%d protobuf requests", n)
				}
			})
		}
	}
}
