package metrics

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	k8smetrics "k8s.io/client-go/tools/metrics"
)

// Registry is the dedicated Prometheus registry for icekube.
// Using an explicit registry instead of prometheus.DefaultRegisterer prevents
// accidental exposure of third-party init() metrics and keeps total series
// cardinality strictly bounded.
var Registry = prometheus.NewRegistry()

var factory = promauto.With(Registry)

// Custom icekube metrics.
//
// Cardinality rule: NEVER include a "cluster" label on Prometheus metrics.
// icekube is designed to watch dozens to hundreds of clusters per pod; adding
// cluster×gvk labels (especially on histograms) multiplies active series by
// orders of magnitude and leaks stale series when clusters rebalance. Per-cluster
// diagnostics live in the icekube_clusters and icekube_errors Iceberg tables
// and structured logs.
var (
	WatchEventsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_watch_events_total",
		Help: "Total Kubernetes watch/list events received by GVK and event type.",
	}, []string{"gvk", "type"})

	ResyncTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_resync_total",
		Help: "Total full-list resyncs triggered by cold start or 410 Gone.",
	}, []string{"gvk", "reason"})

	BatchFlushDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "icekube_batch_flush_duration_seconds",
		Help:    "Duration of micro-batch Arrow encoding and Iceberg commit.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15},
	}, []string{"gvk"})

	BatchFlushRowsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_batch_flush_rows_total",
		Help: "Total rows committed to Iceberg tables by GVK.",
	}, []string{"gvk"})

	CommitErrorsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_iceberg_commit_errors_total",
		Help: "Total Iceberg commit errors by GVK and reason.",
	}, []string{"gvk", "reason"})

	StreamErrorsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_stream_errors_total",
		Help: "Total cluster probe, discovery, and stream errors by phase and classified reason.",
	}, []string{"phase", "reason"})

	SyntheticDeletesTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_synthetic_deletes_total",
		Help: "Total cluster-resource synthetic delete operations triggered by cluster removal or stale TTL.",
	}, []string{"reason"})

	KubeconfigReloadsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_kubeconfig_reloads_total",
		Help: "Total kubeconfig reload attempts by result.",
	}, []string{"result"})

	ActiveClusters = factory.NewGauge(prometheus.GaugeOpts{
		Name: "icekube_active_clusters",
		Help: "Number of Kubernetes clusters currently owned and watched by this worker pod.",
	})

	ActiveStreams = factory.NewGauge(prometheus.GaugeOpts{
		Name: "icekube_active_streams",
		Help: "Number of active resource watch streams currently running on this worker pod.",
	})
)

// Standard Kubernetes client-go metrics, hardened for low cardinality.
//
// Compared to upstream client-go defaults, we intentionally omit high-cardinality
// "host" and "url" labels (which scale with cluster count and leak on rebalance)
// as well as low-value transport/cache internal plumbing metrics.
var (
	RestClientRequestsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "rest_client_requests_total",
		Help: "Total Kubernetes API HTTP requests partitioned by status code and HTTP method.",
	}, []string{"code", "method"})

	RestClientRequestDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rest_client_request_duration_seconds",
		Help:    "Kubernetes API request latency in seconds partitioned by verb (excluding long-lived WATCH streams).",
		Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 5, 15},
	}, []string{"verb"})

	RestClientRateLimiterDuration = factory.NewHistogram(prometheus.HistogramOpts{
		Name:    "rest_client_rate_limiter_duration_seconds",
		Help:    "Client-side rate limiter wait duration in seconds for Kubernetes API requests.",
		Buckets: []float64{0.005, 0.025, 0.1, 0.5, 2, 10},
	})

	RestClientRequestRetriesTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "rest_client_request_retries_total",
		Help: "Total Kubernetes API request retries partitioned by status code and HTTP method.",
	}, []string{"code", "method"})

	RestClientExecPluginCallsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "rest_client_exec_plugin_call_total",
		Help: "Total kubeconfig exec credential plugin calls partitioned by exit code and call status.",
	}, []string{"code", "call_status"})
)

func init() {
	// Standard Go runtime (curated MemStats + goroutines + GC, avoiding MetricsAll's
	// high-bucket scheduler histograms), OS process, and build info collectors.
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewBuildInfoCollector(),
	)

	// Wire Kubernetes client-go metrics hooks once at startup.
	k8smetrics.Register(k8smetrics.RegisterOpts{
		RequestResult:      resultAdapter{},
		RequestLatency:     latencyAdapter{},
		RateLimiterLatency: rateLimiterAdapter{},
		RequestRetry:       retryAdapter{},
		ExecPluginCalls:    execPluginAdapter{},
	})
}

// Handler returns the HTTP handler serving Registry metrics.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{})
}

// RecordK8sRequest records an HTTP request made by StreamClient (which uses
// rest.HTTPClientFor directly rather than rest.RESTClient) into the same
// low-cardinality rest_client_* metrics used by client-go discovery/lease calls.
// Pass statusCode <= 0 when the request failed before receiving an HTTP response.
func RecordK8sRequest(verb, method string, statusCode int, dur time.Duration) {
	code := "<error>"
	if statusCode > 0 {
		code = strconv.Itoa(statusCode)
	}
	RestClientRequestsTotal.WithLabelValues(code, strings.ToUpper(method)).Inc()
	v := strings.ToUpper(verb)
	if v != "" && v != "WATCH" && dur >= 0 {
		RestClientRequestDuration.WithLabelValues(v).Observe(dur.Seconds())
	}
}

// RecordK8sRetry records a retry performed by StreamClient on a transient HTTP
// or transport error.
func RecordK8sRetry(method string, statusCode int) {
	code := "<error>"
	if statusCode > 0 {
		code = strconv.Itoa(statusCode)
	}
	RestClientRequestRetriesTotal.WithLabelValues(code, strings.ToUpper(method)).Inc()
}

// --- k8s.io/client-go/tools/metrics adapters ---

type resultAdapter struct{}

func (resultAdapter) Increment(_ context.Context, code, method, _ string) {
	RestClientRequestsTotal.WithLabelValues(code, strings.ToUpper(method)).Inc()
}

type latencyAdapter struct{}

func (latencyAdapter) Observe(_ context.Context, verb string, _ url.URL, latency time.Duration) {
	v := strings.ToUpper(verb)
	if v == "WATCH" {
		return
	}
	RestClientRequestDuration.WithLabelValues(v).Observe(latency.Seconds())
}

type rateLimiterAdapter struct{}

func (rateLimiterAdapter) Observe(_ context.Context, _ string, _ url.URL, latency time.Duration) {
	RestClientRateLimiterDuration.Observe(latency.Seconds())
}

type retryAdapter struct{}

func (retryAdapter) IncrementRetry(_ context.Context, code, method, _ string) {
	RestClientRequestRetriesTotal.WithLabelValues(code, strings.ToUpper(method)).Inc()
}

type execPluginAdapter struct{}

func (execPluginAdapter) Increment(exitCode int, callStatus string) {
	RestClientExecPluginCallsTotal.WithLabelValues(strconv.Itoa(exitCode), callStatus).Inc()
}
