// Command api is the REST API server. It owns no business logic; it wires the
// infrastructure adapters to the application services and exposes them over
// HTTP, then runs until it receives a termination signal, at which point it
// shuts down gracefully (draining in-flight requests).
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/sambella/distributed-job-queue/internal/app"
	"github.com/sambella/distributed-job-queue/internal/domain"
	"github.com/sambella/distributed-job-queue/internal/infra/config"
	metricsx "github.com/sambella/distributed-job-queue/internal/infra/metrics"
	"github.com/sambella/distributed-job-queue/internal/infra/postgres"
	redisq "github.com/sambella/distributed-job-queue/internal/infra/redis"
	"github.com/sambella/distributed-job-queue/internal/infra/tracing"
	httpx "github.com/sambella/distributed-job-queue/internal/transport/http"
	"github.com/sambella/distributed-job-queue/pkg/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(err)
	}
	log, err := logger.New("api", cfg.Env == "dev")
	if err != nil {
		panic(err)
	}
	defer func() { _ = log.Sync() }()

	// Root context cancelled on SIGINT/SIGTERM drives coordinated shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --- Observability ---
	traceShutdown, err := tracing.Init(ctx, "api", cfg.OTLPEndpoint)
	if err != nil {
		log.Fatal("init tracing", zap.Error(err))
	}
	prom := metricsx.New()

	// --- Infrastructure ---
	pool, err := postgres.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatal("connect postgres", zap.Error(err))
	}
	defer pool.Close()
	if err := postgres.Migrate(ctx, pool); err != nil {
		log.Fatal("run migrations", zap.Error(err))
	}
	rdb, err := redisq.Connect(ctx, cfg.RedisAddr, cfg.RedisDB)
	if err != nil {
		log.Fatal("connect redis", zap.Error(err))
	}
	defer func() { _ = rdb.Close() }()

	// --- Adapters ---
	jobRepo := postgres.NewJobRepo(pool)
	workerRepo := postgres.NewWorkerRepo(pool)
	execRepo := postgres.NewExecutionRepo(pool)
	queue := redisq.NewQueue(rdb)

	// --- Application services ---
	clock := domain.SystemClock{}
	jobSvc := app.NewJobService(jobRepo, execRepo, queue, domain.DefaultRetryPolicy(), clock, prom, log)
	workerSvc := app.NewWorkerService(workerRepo, clock, log)

	// Sample queue depth and worker count into gauges in the background.
	collector := metricsx.NewCollector(prom, queue, workerSvc, cfg.WorkerQueues)
	go collector.Run(ctx, 5*time.Second)

	// --- Transport ---
	router := httpx.NewRouter(httpx.Deps{
		Jobs:    httpx.NewJobHandler(jobSvc),
		Workers: httpx.NewWorkerHandler(workerSvc),
		Queues:  httpx.NewQueueHandler(queue, cfg.WorkerQueues),
		Health: httpx.NewHealthHandler(map[string]httpx.PingFunc{
			"postgres": func(c *gin.Context) error { return pool.Ping(c.Request.Context()) },
			"redis":    func(c *gin.Context) error { return rdb.Ping(c.Request.Context()).Err() },
		}),
		Logger:         log,
		MetricsHandler: prom.Handler(),
		Middlewares:    []gin.HandlerFunc{prom.GinMiddleware(), tracing.GinMiddleware("api")},
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Info("api listening", zap.String("addr", cfg.HTTPAddr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal("http server", zap.Error(err))
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signalled; draining http server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", zap.Error(err))
		os.Exit(1)
	}
	// Flush any buffered spans before exit.
	if err := traceShutdown(shutdownCtx); err != nil {
		log.Warn("trace flush failed", zap.Error(err))
	}
	log.Info("api stopped cleanly")
}
