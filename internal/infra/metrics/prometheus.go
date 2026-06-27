// Package metrics provides the Prometheus implementation of app.Metrics plus
// the HTTP plumbing to expose and collect metrics. Each process constructs its
// own registry (rather than using the global default) so metric ownership is
// explicit and tests cannot leak state between each other.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Prometheus implements app.Metrics and owns its own registry. The label sets
// are kept low-cardinality (queue, type, status, route template) so the series
// count stays bounded regardless of traffic.
type Prometheus struct {
	reg *prometheus.Registry

	jobsSubmitted *prometheus.CounterVec
	jobsFinished  *prometheus.CounterVec
	jobDuration   *prometheus.HistogramVec
	jobsRetried   *prometheus.CounterVec
	jobsDead      *prometheus.CounterVec

	queueDepth    *prometheus.GaugeVec
	workersActive prometheus.Gauge

	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
}

// New builds a Prometheus recorder with all series registered, including the
// standard Go runtime and process collectors.
func New() *Prometheus {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	p := &Prometheus{
		reg: reg,
		jobsSubmitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobq_jobs_submitted_total",
			Help: "Total jobs accepted and enqueued.",
		}, []string{"queue", "type"}),
		jobsFinished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobq_jobs_finished_total",
			Help: "Total execution attempts that finished, by terminal status of the attempt.",
		}, []string{"queue", "type", "status"}),
		jobDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "jobq_job_duration_seconds",
			Help:    "Wall-clock duration of a single execution attempt.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 14), // 5ms .. ~40s
		}, []string{"queue", "type", "status"}),
		jobsRetried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobq_jobs_retried_total",
			Help: "Total times a failed job was rescheduled for another attempt.",
		}, []string{"queue", "type"}),
		jobsDead: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobq_jobs_dead_lettered_total",
			Help: "Total jobs that exhausted their retries and were dead-lettered.",
		}, []string{"queue", "type"}),
		queueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "jobq_queue_depth",
			Help: "Current number of items in a queue stage (ready/delayed/processing).",
		}, []string{"queue", "stage"}),
		workersActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "jobq_workers_active",
			Help: "Number of workers currently registered.",
		}),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobq_http_requests_total",
			Help: "Total HTTP requests by method, route and status code.",
		}, []string{"method", "route", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "jobq_http_request_duration_seconds",
			Help:    "HTTP request latency by method and route.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
	}
	reg.MustRegister(
		p.jobsSubmitted, p.jobsFinished, p.jobDuration, p.jobsRetried, p.jobsDead,
		p.queueDepth, p.workersActive, p.httpRequests, p.httpDuration,
	)
	return p
}

// --- app.Metrics implementation ---

func (p *Prometheus) JobSubmitted(queue, jobType string) {
	p.jobsSubmitted.WithLabelValues(queue, jobType).Inc()
}

func (p *Prometheus) JobFinished(queue, jobType, status string, seconds float64) {
	p.jobsFinished.WithLabelValues(queue, jobType, status).Inc()
	p.jobDuration.WithLabelValues(queue, jobType, status).Observe(seconds)
}

func (p *Prometheus) JobRetried(queue, jobType string) {
	p.jobsRetried.WithLabelValues(queue, jobType).Inc()
}

func (p *Prometheus) JobDeadLettered(queue, jobType string) {
	p.jobsDead.WithLabelValues(queue, jobType).Inc()
}

// --- gauges, set by the collector loop ---

// SetQueueDepth records the depth of one stage of a queue.
func (p *Prometheus) SetQueueDepth(queue, stage string, n float64) {
	p.queueDepth.WithLabelValues(queue, stage).Set(n)
}

// SetWorkersActive records the number of registered workers.
func (p *Prometheus) SetWorkersActive(n float64) {
	p.workersActive.Set(n)
}

// --- HTTP exposure ---

// Handler returns the /metrics HTTP handler bound to this registry.
func (p *Prometheus) Handler() http.Handler {
	return promhttp.HandlerFor(p.reg, promhttp.HandlerOpts{})
}

// GinMiddleware records request counts and latency. It labels by the matched
// route template (c.FullPath()) rather than the raw path, so per-ID requests do
// not explode the series cardinality.
func (p *Prometheus) GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}
		p.httpRequests.WithLabelValues(c.Request.Method, route, strconv.Itoa(c.Writer.Status())).Inc()
		p.httpDuration.WithLabelValues(c.Request.Method, route).Observe(time.Since(start).Seconds())
	}
}
