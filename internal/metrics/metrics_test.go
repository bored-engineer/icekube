package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	k8smetrics "k8s.io/client-go/tools/metrics"
)

func TestRegistryAndCardinalityGuards(t *testing.T) {
	// Exercise client-go adapters and StreamClient helpers so all metric families appear in Gather().
	ctx := context.Background()
	u, _ := url.Parse("https://cluster-001.example.com:6443/api/v1/pods?watch=true")
	k8smetrics.RequestResult.Increment(ctx, "200", "GET", u.Host)
	k8smetrics.RequestLatency.Observe(ctx, "GET", *u, 42*time.Millisecond)
	k8smetrics.RequestLatency.Observe(ctx, "WATCH", *u, 5*time.Minute) // must be ignored
	k8smetrics.RateLimiterLatency.Observe(ctx, "GET", *u, 10*time.Millisecond)
	k8smetrics.RequestRetry.IncrementRetry(ctx, "429", "GET", u.Host)
	k8smetrics.ExecPluginCalls.Increment(0, "no_error")

	RecordK8sRequest("LIST", http.MethodGet, 200, 120*time.Millisecond)
	RecordK8sRequest("WATCH", http.MethodGet, 410, 0)
	RecordK8sRetry(http.MethodGet, 503)

	WatchEventsTotal.WithLabelValues("/v1, Kind=Pod", "ADDED").Inc()
	ResyncTotal.WithLabelValues("/v1, Kind=Pod", "cold_start").Inc()
	BatchFlushDuration.WithLabelValues("/v1, Kind=Pod").Observe(0.25)
	BatchFlushRowsTotal.WithLabelValues("/v1, Kind=Pod").Add(10)
	CommitErrorsTotal.WithLabelValues("/v1, Kind=Pod", "fenced").Inc()
	StreamErrorsTotal.WithLabelValues("probe", "timeout").Inc()
	SyntheticDeletesTotal.WithLabelValues("cluster_removed").Inc()
	KubeconfigReloadsTotal.WithLabelValues("ok").Inc()
	ActiveClusters.Set(3)
	ActiveStreams.Set(6)

	mfs, err := Registry.Gather()
	if err != nil {
		t.Fatalf("Registry.Gather() failed: %v", err)
	}

	seen := make(map[string]bool, len(mfs))
	forbiddenLabels := map[string]bool{
		"cluster": true,
		"host":    true,
		"url":     true,
	}

	for _, mf := range mfs {
		seen[mf.GetName()] = true
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if forbiddenLabels[lp.GetName()] {
					t.Errorf("metric %q has high-cardinality forbidden label %q", mf.GetName(), lp.GetName())
				}
				if mf.GetName() == "rest_client_request_duration_seconds" && lp.GetName() == "verb" && lp.GetValue() == "WATCH" {
					t.Errorf("rest_client_request_duration_seconds should not record long-lived WATCH streams")
				}
			}
		}
	}

	wantPresent := []string{
		"go_goroutines",
		"go_memstats_alloc_bytes",
		"go_build_info",
		"rest_client_requests_total",
		"rest_client_request_duration_seconds",
		"rest_client_rate_limiter_duration_seconds",
		"rest_client_request_retries_total",
		"rest_client_exec_plugin_call_total",
		"icekube_watch_events_total",
		"icekube_resync_total",
		"icekube_batch_flush_duration_seconds",
		"icekube_batch_flush_rows_total",
		"icekube_iceberg_commit_errors_total",
		"icekube_stream_errors_total",
		"icekube_synthetic_deletes_total",
		"icekube_kubeconfig_reloads_total",
		"icekube_active_clusters",
		"icekube_active_streams",
	}
	for _, name := range wantPresent {
		if !seen[name] {
			t.Errorf("expected metric %q to be registered in Registry", name)
		}
	}

	if seen["icekube_wire_format_fallback_total"] {
		t.Errorf("removed metric icekube_wire_format_fallback_total should not be present")
	}

	// Verify HTTP handler renders Prometheus exposition format cleanly.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "icekube_active_streams 6") {
		t.Errorf("GET /metrics output missing expected gauge value")
	}
}
