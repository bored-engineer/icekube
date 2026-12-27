package icebergstore

import (
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
)

// newCountingServer returns a server that is not started yet and the number of its connections.
func newCountingServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var connections atomic.Int32
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	t.Cleanup(srv.Close)
	return srv, &connections
}

// checkConcurrentReuse calls request 20 times at once, 4 times in a row.
func checkConcurrentReuse(t *testing.T, connections *atomic.Int32, request func() error) {
	t.Helper()
	const parallel = 20
	for range 4 {
		var wg sync.WaitGroup
		for range parallel {
			wg.Go(func() {
				if err := request(); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
	// A few more can be opened while others are about to become idle.
	if n := connections.Load(); n > parallel+parallel/2 {
		t.Errorf("%d connections for %d requests at a time", n, parallel)
	}
}

func catalogHandler(delay time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/config" {
			_, _ = io.WriteString(w, `{"defaults":{},"overrides":{}}`)
			return
		}
		time.Sleep(delay)
		_, _ = io.WriteString(w, `{"namespaces":[]}`)
	}
}

func TestCatalogConnectionsAreReused(t *testing.T) {
	srv, connections := newCountingServer(t, catalogHandler(20*time.Millisecond))
	srv.Start()
	for _, props := range []iceberg.Properties{{"type": "rest", "uri": srv.URL}, {"uri": srv.URL}} {
		connections.Store(0)
		cat, err := catalog.Load(t.Context(), "test", props)
		if err != nil {
			t.Fatal(err)
		}
		checkConcurrentReuse(t, connections, func() error {
			_, err := cat.ListNamespaces(t.Context(), nil)
			return err
		})
	}
}

func TestCatalogKeepsTLSProperties(t *testing.T) {
	srv, _ := newCountingServer(t, catalogHandler(0))
	srv.StartTLS()
	if _, err := catalog.Load(t.Context(), "test", iceberg.Properties{"uri": srv.URL}); err == nil {
		t.Error("accepted an unknown certificate")
	}
	if _, err := catalog.Load(t.Context(), "test", iceberg.Properties{"uri": srv.URL, "rest.tls.skip-verify": "true"}); err != nil {
		t.Error(err)
	}
}

func TestAzureConnectionsAreReused(t *testing.T) {
	srv, connections := newCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	})
	srv.Start()
	const location = "abfss://container@account.dfs.core.windows.net/key"
	key := base64.StdEncoding.EncodeToString([]byte("key"))
	props := map[string]string{
		iceio.ADLSConnectionStringPrefix + "account": "AccountName=account;AccountKey=" + key + ";BlobEndpoint=" + srv.URL + "/account",
	}
	checkConcurrentReuse(t, connections, func() error {
		fs, err := iceio.LoadFS(t.Context(), props, location)
		if err != nil {
			return err
		}
		return fs.(iceio.WriteFileIO).WriteFile(t.Context(), location, []byte("data"))
	})
}
