// Package observability defines Prometheus metrics for service telemetry.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics aggregates Prometheus counters and histograms for service observability.
type Metrics struct {
	EventsIngested     *prometheus.CounterVec
	EventsDeduplicated prometheus.Counter
	RunsTotal          *prometheus.CounterVec
	RunDurationSeconds *prometheus.HistogramVec
	OutboxPublished    prometheus.Counter
	OutboxFailed       prometheus.Counter
	OutboxDeadLetter   prometheus.Counter
	HTTPRequestsTotal  *prometheus.CounterVec
}

// NewMetrics registers all Prometheus metrics in the default registry (or custom registerer).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	f := promauto.With(reg)
	return &Metrics{
		EventsIngested: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edu_pipeline_events_ingested_total",
			Help: "Total number of accepted domain events by type.",
		}, []string{"event_type"}),
		EventsDeduplicated: f.NewCounter(prometheus.CounterOpts{
			Name: "edu_pipeline_events_deduplicated_total",
			Help: "Total number of duplicate events skipped via idempotency.",
		}),
		RunsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edu_pipeline_runs_total",
			Help: "Total number of pipeline runs by final status.",
		}, []string{"status"}),
		RunDurationSeconds: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "edu_pipeline_run_duration_seconds",
			Help:    "Duration of pipeline step execution in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"pipeline_name"}),
		OutboxPublished: f.NewCounter(prometheus.CounterOpts{
			Name: "edu_pipeline_outbox_published_total",
			Help: "Total number of outbox events published to Kafka.",
		}),
		OutboxFailed: f.NewCounter(prometheus.CounterOpts{
			Name: "edu_pipeline_outbox_failed_total",
			Help: "Total number of failed outbox publish attempts.",
		}),
		OutboxDeadLetter: f.NewCounter(prometheus.CounterOpts{
			Name: "edu_pipeline_outbox_dead_letter_total",
			Help: "Total number of outbox events moved to DLQ.",
		}),
		HTTPRequestsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edu_pipeline_http_requests_total",
			Help: "Total HTTP requests handled by method, path, and status code.",
		}, []string{"method", "path", "status"}),
	}
}
