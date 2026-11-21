// Package metrics defines shipyard's Prometheus metrics.
//
// Server and worker each expose their own /metrics; the worker owns the
// deployment outcome metrics because it is the process that observes them.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds every collector of one process.
type Metrics struct {
	Registry *prometheus.Registry

	DeploymentsTotal   *prometheus.CounterVec
	DeploymentDuration *prometheus.HistogramVec
	WorkerHeartbeats   *prometheus.CounterVec
	WorkerLastBeat     *prometheus.GaugeVec
	WorkerActive       prometheus.Gauge
	TargetRetries      *prometheus.CounterVec
	GateEvaluations    *prometheus.CounterVec
	HTTPRequests       *prometheus.CounterVec
	HTTPDuration       *prometheus.HistogramVec
}

// New registers all metrics on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		DeploymentsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "shipyard_deployments_total",
			Help: "Finished deployments by final status.",
		}, []string{"service", "env", "status"}),
		DeploymentDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "shipyard_deployment_duration_seconds",
			Help:    "Time from claim to final status.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600},
		}, []string{"service", "env", "status"}),
		WorkerHeartbeats: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "shipyard_worker_heartbeats_total",
			Help: "Lease extensions sent by the worker, by result.",
		}, []string{"worker", "result"}),
		WorkerLastBeat: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "shipyard_worker_last_heartbeat_timestamp_seconds",
			Help: "Unix time of the worker's last successful poll or heartbeat.",
		}, []string{"worker"}),
		WorkerActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "shipyard_worker_active_deployments",
			Help: "Deployments this worker is processing right now.",
		}),
		TargetRetries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "shipyard_target_retries_total",
			Help: "Retries of target steps after transient errors.",
		}, []string{"target", "step"}),
		GateEvaluations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "shipyard_gate_results_total",
			Help: "Health gate outcomes per service and environment.",
		}, []string{"service", "env", "result"}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "shipyard_http_requests_total",
			Help: "API requests by route pattern and status code.",
		}, []string{"route", "code"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "shipyard_http_request_duration_seconds",
			Help:    "API request latency by route pattern.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.DeploymentsTotal, m.DeploymentDuration, m.WorkerHeartbeats, m.WorkerLastBeat,
		m.WorkerActive, m.TargetRetries, m.GateEvaluations, m.HTTPRequests, m.HTTPDuration,
	)
	return m
}

// Handler serves the registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}

// QueueDepthFunc returns active deployments by status.
type QueueDepthFunc func(ctx context.Context) (map[string]int, error)

// queueCollector reads queue depth from the database at scrape time, so the
// value is correct no matter how many server replicas exist.
type queueCollector struct {
	desc  *prometheus.Desc
	depth QueueDepthFunc
	log   *slog.Logger
}

// RegisterQueueDepth adds shipyard_queue_depth{status}.
func (m *Metrics) RegisterQueueDepth(depth QueueDepthFunc, log *slog.Logger) {
	m.Registry.MustRegister(&queueCollector{
		desc:  prometheus.NewDesc("shipyard_queue_depth", "Active deployments by status (awaiting_approval split out of pending).", []string{"status"}, nil),
		depth: depth,
		log:   log,
	})
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	depth, err := c.depth(ctx)
	if err != nil {
		c.log.Warn("collect queue depth", "error", err)
		ch <- prometheus.NewInvalidMetric(c.desc, err)
		return
	}
	for _, s := range []string{"awaiting_approval", "pending", "running", "verifying", "rolling_back"} {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(depth[s]), s)
	}
}
