package k8s

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/bored-engineer/icekube/internal/batch"
)

func TestWatchFromAbandonsStalledServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		<-r.Context().Done() // ignores timeoutSeconds
	}))
	defer srv.Close()
	c, err := NewStreamClient(&rest.Config{Host: srv.URL}, true)
	if err != nil {
		t.Fatal(err)
	}
	c.SetTimeouts(time.Second, time.Second)
	c.watchGrace = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	err = c.WatchFrom(ctx, schema.GroupVersionResource{Version: "v1", Resource: "pods"}, "1",
		func(batch.Event) error { return nil }, nil)
	if err != nil || time.Since(start) > 5*time.Second {
		t.Fatalf("WatchFrom returned %v after %s, want nil after about 1s", err, time.Since(start))
	}
}
