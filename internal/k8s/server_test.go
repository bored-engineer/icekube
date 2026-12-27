package k8s

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// kubeconfigs may give the server as host:port, or with a path prefix.
func TestServerAddressForms(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"7"}}`))
	}))
	defer srv.Close()
	for host, want := range map[string]string{
		strings.TrimPrefix(srv.URL, "http://"): "/api/v1/pods",
		srv.URL + "/k8s/clusters/x/":           "/k8s/clusters/x/api/v1/pods",
	} {
		c, err := NewStreamClient(&rest.Config{Host: host}, true)
		if err != nil {
			t.Fatal(err)
		}
		rv, err := c.CurrentRV(context.Background(), schema.GroupVersionResource{Version: "v1", Resource: "pods"})
		if err != nil || rv != "7" || path != want {
			t.Errorf("%s: rv=%q path=%q err=%v, want path %q", host, rv, path, err, want)
		}
	}
}

func TestProbeOmitsProxyCredentials(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/version" {
			_, _ = w.Write([]byte(`{"gitVersion":"v1.33.0"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList")
		_, _ = w.Write([]byte(`{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}`))
	}))
	defer srv.Close()
	raw := &clientcmdapi.Cluster{ProxyURL: "http://user:secret@proxy:3128"}
	probe, err := ProbeCluster(context.Background(), &rest.Config{Host: srv.URL}, "c", "c", raw, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := probe.NamedCluster.Cluster.ProxyURL; got != "http://proxy:3128" {
		t.Fatalf("recorded proxy URL %q", got)
	}
	if !strings.Contains(raw.ProxyURL, "secret") {
		t.Fatal("the cluster's own configuration was modified")
	}
}

func TestProbeRequiresAggregatedDiscovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/version":
			_, _ = w.Write([]byte(`{"gitVersion":"v1.33.0"}`))
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","groups":[]}`))
		default:
			t.Errorf("unexpected discovery request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	_, err := ProbeCluster(t.Context(), &rest.Config{Host: srv.URL}, "c", "c", nil, time.Second)
	if err == nil || !strings.Contains(err.Error(), "Aggregated Discovery v2") {
		t.Fatalf("expected aggregated discovery requirement, got %v", err)
	}
}
