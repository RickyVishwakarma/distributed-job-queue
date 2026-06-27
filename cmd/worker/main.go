// Command worker is the job execution service. It connects to the same Postgres
// and Redis as the API, registers itself, and runs a pool of consumers that
// lease and execute jobs. Workers connect to the datastore directly rather than
// through the API: they are trusted infrastructure, and a direct connection
// avoids putting the API on the hot path of every job execution.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/sambella/distributed-job-queue/internal/app"
	"github.com/sambella/distributed-job-queue/internal/domain"
	"github.com/sambella/distributed-job-queue/internal/infra/config"
	metricsx "github.com/sambella/distributed-job-queue/internal/infra/metrics"
	"github.com/sambella/distributed-job-queue/internal/infra/postgres"
	redisq "github.com/sambella/distributed-job-queue/internal/infra/redis"
	"github.com/sambella/distributed-job-queue/internal/infra/tracing"
	"github.com/sambella/distributed-job-queue/internal/worker"
	"github.com/sambella/distributed-job-queue/pkg/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic(err)
	}
	log, err := logger.New("worker", cfg.Env == "dev")
	if err != nil {
		panic(err)
	}
	defer func() { _ = log.Sync() }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	traceShutdown, err := tracing.Init(ctx, "worker", cfg.OTLPEndpoint)
	if err != nil {
		log.Fatal("init tracing", zap.Error(err))
	}
	prom := metricsx.New()

	pool, err := postgres.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatal("connect postgres", zap.Error(err))
	}
	defer pool.Close()
	// Idempotent and concurrency-safe; ensures schema exists even if the worker
	// boots before the API.
	if err := postgres.Migrate(ctx, pool); err != nil {
		log.Fatal("run migrations", zap.Error(err))
	}
	rdb, err := redisq.Connect(ctx, cfg.RedisAddr, cfg.RedisDB)
	if err != nil {
		log.Fatal("connect redis", zap.Error(err))
	}
	defer func() { _ = rdb.Close() }()

	jobRepo := postgres.NewJobRepo(pool)
	workerRepo := postgres.NewWorkerRepo(pool)
	execRepo := postgres.NewExecutionRepo(pool)
	queue := redisq.NewQueue(rdb)

	clock := domain.SystemClock{}
	jobSvc := app.NewJobService(jobRepo, execRepo, queue, domain.DefaultRetryPolicy(), clock, prom, log)
	workerSvc := app.NewWorkerService(workerRepo, clock, log)

	// Each worker exposes its own metrics endpoint; Prometheus scrapes every
	// replica via the compose service DNS.
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux(prom),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Info("worker metrics listening", zap.String("addr", cfg.MetricsAddr))
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", zap.Error(err))
		}
	}()

	hostname, _ := os.Hostname()
	workerID := fmt.Sprintf("%s-%s", hostname, uuid.New().String()[:8])

	engine := worker.NewEngine(jobSvc, workerSvc, queue, worker.Config{
		WorkerID:          workerID,
		Hostname:          hostname,
		Queues:            cfg.WorkerQueues,
		Concurrency:       cfg.WorkerConcurrency,
		HeartbeatInterval: cfg.HeartbeatInterval,
		LeaseTTL:          cfg.LeaseTTL,
		PollInterval:      cfg.PollInterval,
		HeartbeatTTL:      cfg.WorkerHeartbeatTTL,
	}, log)
	worker.RegisterBuiltinHandlers(engine)

	log.Info("worker starting",
		zap.String("worker_id", workerID),
		zap.Strings("queues", cfg.WorkerQueues),
		zap.Int("concurrency", cfg.WorkerConcurrency),
	)
	if err := engine.Run(ctx); err != nil {
		log.Fatal("worker run", zap.Error(err))
	}

	// engine.Run returned, so shutdown has begun. Stop the metrics server and
	// flush any buffered spans.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
	if err := traceShutdown(shutdownCtx); err != nil {
		log.Warn("trace flush failed", zap.Error(err))
	}
}

// metricsMux serves the Prometheus endpoint plus a trivial liveness check for
// the worker process.
func metricsMux(prom *metricsx.Prometheus) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", prom.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}
