package k8s

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
)

var podsGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

func newTestClient(t *testing.T, h http.HandlerFunc) *StreamClient {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c, err := NewStreamClient(&rest.Config{Host: srv.URL}, true)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Items are uploaded while the response is still being read. Slow uploads must not
// count as the API server timing out, or a large cluster could never be listed.
func TestListTimeoutExcludesProcessing(t *testing.T) {
	const items = 8
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"metadata":{"resourceVersion":"5"},"items":[`)
		for i := range items {
			if i > 0 {
				_, _ = fmt.Fprint(w, ",")
			}
			// Larger than any buffering, so the client reads between items.
			_, _ = fmt.Fprintf(w, `{"metadata":{"uid":"u%d","resourceVersion":"1"},"data":%q}`, i, strings.Repeat("x", 1<<20))
		}
		_, _ = fmt.Fprint(w, `]}`)
	})
	c.listPageTimeout = 400 * time.Millisecond
	seen := 0
	rv, err := c.ListAll(t.Context(), podsGVR, func(batch.Event) error {
		seen++
		time.Sleep(100 * time.Millisecond)
		return nil
	})
	if err != nil || rv != "5" || seen != items {
		t.Fatalf("rv=%q seen=%d err=%v", rv, seen, err)
	}
}

func TestListTimesOutWhenServerStalls(t *testing.T) {
	for name, partial := range map[string]string{"no response": "", "midway": `{"metadata":{"resourceVersion":"5"},"items":[`} {
		t.Run(name, func(t *testing.T) {
			c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if partial != "" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprint(w, partial)
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			})
			c.listPageTimeout = 50 * time.Millisecond
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, err := c.ListAll(ctx, podsGVR, func(batch.Event) error { return nil })
			if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err=%v, want a list timeout", err)
			}
		})
	}
}

// Proxies and API servers may drop a watch at any point, including mid-event.
func TestWatchCutMidEventEndsNormally(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"type":"ADDED","object":{"metadata":{"uid":"a","resourceVersion":"2"}}}`+"\n"+`{"type":"ADDED","obj`)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	var got []seenEvent
	if err := c.WatchFrom(t.Context(), podsGVR, "1", collect(&got), nil); err != nil || len(got) != 1 {
		t.Fatalf("got=%v err=%v", got, err)
	}
	if err := readProtoWatchStream(strings.NewReader("\x00\x00\x00\x09par"), collect(&got), nil); err != nil {
		t.Fatalf("protobuf: %v", err)
	}
}

func TestListPageSize(t *testing.T) {
	var limits []string
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		limits = append(limits, r.URL.Query().Get("limit"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"metadata":{"resourceVersion":"5"},"items":[]}`)
	})
	for _, size := range []int64{0, 50} {
		c.SetListPageSize(size)
		if _, err := c.ListAll(t.Context(), podsGVR, func(batch.Event) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Join(limits, ","); got != "500,50" {
		t.Errorf("limits %s, want the default and 50", got)
	}
}
