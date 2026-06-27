package http

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// Deps bundles everything the router needs. Passing a single struct keeps the
// constructor stable as handlers are added.
type Deps struct {
	Jobs    *JobHandler
	Workers *WorkerHandler
	Queues  *QueueHandler
	Health  *HealthHandler
	Logger  *zap.Logger

	// MetricsHandler, when set, is served at GET /metrics. Passed as a plain
	// http.Handler so the transport layer needs no dependency on the metrics
	// implementation.
	MetricsHandler http.Handler
	// Middlewares are applied to every route (e.g. tracing, metrics). Supplied
	// as gin.HandlerFuncs so cross-cutting infra concerns stay out of this
	// package.
	Middlewares []gin.HandlerFunc
}

// NewRouter builds the Gin engine with middleware and routes. Routes are
// versioned under /v1 so the contract can evolve without breaking clients.
func NewRouter(d Deps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(requestLogger(d.Logger), gin.Recovery())
	for _, mw := range d.Middlewares {
		r.Use(mw)
	}

	if d.MetricsHandler != nil {
		r.GET("/metrics", gin.WrapH(d.MetricsHandler))
	}

	// Probes live at the root (outside /v1) so infra config never changes with
	// the API version.
	r.GET("/healthz", d.Health.Live)
	r.GET("/readyz", d.Health.Ready)

	v1 := r.Group("/v1")
	{
		v1.POST("/jobs", d.Jobs.Submit)
		v1.GET("/jobs", d.Jobs.List)
		v1.GET("/jobs/:id", d.Jobs.Get)
		v1.DELETE("/jobs/:id", d.Jobs.Cancel)

		v1.POST("/workers/register", d.Workers.Register)
		v1.GET("/workers", d.Workers.List)

		v1.GET("/queues", d.Queues.List)
	}
	return r
}

// requestLogger emits one structured line per request with method, path, status
// and latency. It replaces Gin's default text logger so all output is JSON.
func requestLogger(log *zap.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		log.Info("http_request",
			zap.String("method", c.Request.Method),
			zap.String("path", c.Request.URL.Path),
			zap.Int("status", c.Writer.Status()),
			zap.Duration("latency", time.Since(start)),
			zap.String("client_ip", c.ClientIP()),
		)
	}
}
