package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	WatchEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_watch_events_total",
		Help: "Total Kubernetes watch/list events received by cluster, GVK, and event type.",
	}, []string{"cluster", "gvk", "type"})

	ResyncTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_resync_total",
		Help: "Total full-list epoch resyncs triggered by cold start or 410 Gone.",
	}, []string{"cluster", "gvk", "reason"})

	BatchFlushDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "icekube_batch_flush_duration_seconds",
		Help:    "Duration of micro-batch Arrow encoding and Iceberg commit.",
		Buckets: prometheus.DefBuckets,
	}, []string{"cluster", "gvk"})

	BatchFlushRowsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_batch_flush_rows_total",
		Help: "Total rows committed to Iceberg tables.",
	}, []string{"cluster", "gvk"})

	CommitErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_iceberg_commit_errors_total",
		Help: "Total Iceberg commit errors by reason.",
	}, []string{"cluster", "gvk", "reason"})

	WireFormatFallbackTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_wire_format_fallback_total",
		Help: "Total streams falling back from Protobuf to JSON wire format.",
	}, []string{"cluster", "gvk", "reason"})

	KubeconfigReloadsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "icekube_kubeconfig_reloads_total",
		Help: "Total kubeconfig reload attempts by result.",
	}, []string{"result"})

	ActiveClusters = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "icekube_active_clusters",
		Help: "Number of Kubernetes clusters currently owned and watched by this worker pod.",
	})
)
