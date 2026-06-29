// Package worker contains the worker runtime: the loop that leases jobs from
// the broker, executes registered handlers, reports results, and maintains the
// queue (promoting delayed jobs and reaping expired leases). It is a library so
// it can be embedded in the worker binary or driven from tests.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/sambella/distributed-job-queue/internal/app"
	"github.com/sambella/distributed-job-queue/internal/domain"
)

// Handler executes a job. It receives a context (carrying the per-job timeout)
// and the job, and returns an optional JSON result or an error. Handlers must
// be idempotent: the at-least-once broker may deliver the same job more than
// once after a crash.
type Handler func(ctx context.Context, job *domain.Job) (json.RawMessage, error)

// Config tunes the runtime. Values originate from infra/config.
type Config struct {
	WorkerID          string
	Hostname          string
	Queues            []string
	Concurrency       int
	HeartbeatInterval time.Duration
	LeaseTTL          time.Duration
	PollInterval      time.Duration
	HeartbeatTTL      time.Duration // staleness threshold for reaping dead workers
	DrainTimeout      time.Duration // max time to wait for in-flight jobs on shutdown
}

// Engine is the worker runtime.
type Engine struct {
	jobs    *app.JobService
	workers *app.WorkerService
	queue   domain.Queue
	cfg     Config
	log     *zap.Logger

	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewEngine wires an Engine from its dependencies.
func NewEngine(jobs *app.JobService, workers *app.WorkerService, queue domain.Queue, cfg Config, log *zap.Logger) *Engine {
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	return &Engine{
		jobs:     jobs,
		workers:  workers,
		queue:    queue,
		cfg:      cfg,
		log:      log,
		handlers: make(map[string]Handler),
	}
}

// Register binds a handler to a job type. It is not safe to call after Run.
func (e *Engine) Register(jobType string, h Handler) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers[jobType] = h
}

func (e *Engine) handlerFor(jobType string) (Handler, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	h, ok := e.handlers[jobType]
	return h, ok
}

// Run registers the worker, starts the heartbeat and maintenance loops and the
// consumer pool, then blocks until ctx is cancelled. On cancellation it stops
// leasing new work, waits up to DrainTimeout for in-flight jobs to finish, and
// deregisters the worker. Any jobs still running after the drain timeout keep
// their lease until it expires, at which point another worker reaps them.
func (e *Engine) Run(ctx context.Context) error {
	if err := e.workers.Register(ctx, e.selfWorker()); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}

	var bg sync.WaitGroup // background loops (heartbeat, maintenance)
	bg.Add(1)
	go func() { defer bg.Done(); e.heartbeatLoop(ctx) }()
	bg.Add(1)
	go func() { defer bg.Done(); e.maintenanceLoop(ctx) }()

	var consumers sync.WaitGroup
	for i := 0; i < e.cfg.Concurrency; i++ {
		consumers.Add(1)
		go func(slot int) { defer consumers.Done(); e.consume(ctx, slot) }(i)
	}

	<-ctx.Done()
	e.log.Info("shutdown signalled; draining", zap.Duration("drain_timeout", e.cfg.DrainTimeout))

	// Wait for consumers to finish their current job, bounded by DrainTimeout.
	drained := make(chan struct{})
	go func() { consumers.Wait(); close(drained) }()
	select {
	case <-drained:
		e.log.Info("all consumers drained cleanly")
	case <-time.After(e.cfg.DrainTimeout):
		e.log.Warn("drain timeout reached; abandoning in-flight leases for reaping")
	}
	bg.Wait()

	// Deregister using a fresh context — the run context is already cancelled.
	deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.workers.Deregister(deregCtx, e.cfg.WorkerID); err != nil {
		e.log.Warn("self-deregister best-effort failed", zap.Error(err))
	}
	e.log.Info("worker stopped", zap.String("worker_id", e.cfg.WorkerID))
	return nil
}

// consume is one consumer slot: it round-robins across the worker's queues,
// leasing and processing the first available item, and pausing PollInterval
// when every queue is empty.
func (e *Engine) consume(ctx context.Context, slot int) {
	for {
		if ctx.Err() != nil {
			return
		}
		worked := false
		for _, q := range e.cfg.Queues {
			if ctx.Err() != nil {
				return
			}
			item, err := e.queue.Dequeue(ctx, q, e.cfg.LeaseTTL)
			if errors.Is(err, domain.ErrQueueEmpty) {
				continue
			}
			if err != nil {
				e.log.Warn("dequeue failed", zap.String("queue", q), zap.Error(err))
				continue
			}
			e.process(ctx, item)
			worked = true
		}
		if !worked {
			select {
			case <-ctx.Done():
				return
			case <-time.After(e.cfg.PollInterval):
			}
		}
	}
}

// process runs the full lifecycle for one leased item.
func (e *Engine) process(ctx context.Context, item *domain.QueueItem) {
	// Lifecycle bookkeeping (state writes, ack) must complete even during
	// shutdown, so it uses a context detached from cancellation. This same
	// detached context is the parent of the trace span, so the span — and any
	// handler work beneath it — is unaffected by a shutdown signal.
	opCtx := context.WithoutCancel(ctx)

	spanCtx, span := otel.Tracer("worker").Start(opCtx, "job.process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("job.id", item.JobID.String()),
			attribute.String("queue", item.Queue),
		),
	)
	defer span.End()

	job, err := e.jobs.StartExecution(opCtx, item.JobID, e.cfg.WorkerID)
	if errors.Is(err, domain.ErrJobNotRunnable) {
		// Cancelled or already terminal: drop the lease and move on.
		span.SetAttributes(attribute.String("outcome", "skipped"))
		e.ack(opCtx, item)
		return
	}
	if err != nil {
		// Could not claim the job (e.g. transient DB error). Do not ack; the
		// lease will expire and the item will be reaped back to ready.
		span.RecordError(err)
		span.SetStatus(codes.Error, "start execution failed")
		e.log.Warn("start execution failed", zap.String("job_id", item.JobID.String()), zap.Error(err))
		return
	}
	span.SetAttributes(
		attribute.String("job.type", job.Type),
		attribute.Int("job.attempt", job.Attempts),
	)

	handler, ok := e.handlerFor(job.Type)
	if !ok {
		_ = e.jobs.FailExecution(opCtx, job.ID, e.cfg.WorkerID,
			fmt.Sprintf("no handler registered for type %q", job.Type), job.UpdatedAt)
		span.SetStatus(codes.Error, "no handler")
		e.ack(opCtx, item)
		return
	}

	// The handler runs under the span's (detached) context, optionally bounded
	// by the job timeout. Because the parent is detached from the shutdown
	// signal, an in-flight job is not cancelled mid-execution; the drain logic
	// waits for it to finish.
	runCtx := spanCtx
	var cancel context.CancelFunc
	if job.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(spanCtx, job.Timeout)
		defer cancel()
	}

	start := time.Now()
	result, herr := e.safeInvoke(runCtx, handler, job)
	if herr != nil {
		span.RecordError(herr)
		span.SetStatus(codes.Error, herr.Error())
		span.SetAttributes(attribute.String("outcome", "failed"))
		_ = e.jobs.FailExecution(opCtx, job.ID, e.cfg.WorkerID, herr.Error(), start)
	} else {
		span.SetAttributes(attribute.String("outcome", "completed"))
		_ = e.jobs.CompleteExecution(opCtx, job.ID, e.cfg.WorkerID, result, start)
	}
	e.ack(opCtx, item)
}

// safeInvoke runs a handler and converts a panic into an error so one bad
// handler cannot crash the worker process.
func (e *Engine) safeInvoke(ctx context.Context, h Handler, job *domain.Job) (result json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, job)
}

func (e *Engine) ack(ctx context.Context, item *domain.QueueItem) {
	if err := e.queue.Ack(ctx, item.Queue, item.Token); err != nil {
		e.log.Warn("ack failed", zap.String("job_id", item.JobID.String()), zap.Error(err))
	}
}

// selfWorker builds this engine's registry record from its config.
func (e *Engine) selfWorker() *domain.Worker {
	return &domain.Worker{
		ID:          e.cfg.WorkerID,
		Hostname:    e.cfg.Hostname,
		Queues:      e.cfg.Queues,
		Concurrency: e.cfg.Concurrency,
	}
}

// heartbeatLoop refreshes the worker's liveness on a fixed interval. If the
// registry row is gone — e.g. the worker was paused long enough to be reaped as
// stale, which can happen when the host suspends — it re-registers itself rather
// than failing forever. This makes the registry self-healing: a worker that is
// actually alive always finds its way back into it.
func (e *Engine) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(e.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			hbCtx := context.WithoutCancel(ctx)
			err := e.workers.Heartbeat(hbCtx, e.cfg.WorkerID)
			if errors.Is(err, domain.ErrWorkerNotFound) {
				if rerr := e.workers.Register(hbCtx, e.selfWorker()); rerr != nil {
					e.log.Warn("re-register after stale reap failed", zap.Error(rerr))
				} else {
					e.log.Info("re-registered after stale reap")
				}
			} else if err != nil {
				e.log.Warn("heartbeat failed", zap.Error(err))
			}
		}
	}
}

// maintenanceLoop promotes due delayed jobs and reaps expired leases for every
// queue this worker serves. The underlying Lua operations are atomic and
// idempotent, so it is safe for multiple workers to run this concurrently; a
// future slice can elect a single leader to run it instead.
func (e *Engine) maintenanceLoop(ctx context.Context) {
	// Run roughly twice per poll interval, but not too aggressively.
	interval := e.cfg.PollInterval
	if interval < time.Second {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for _, q := range e.cfg.Queues {
				if n, err := e.queue.PromoteDue(ctx, q, now); err != nil {
					e.log.Warn("promote failed", zap.String("queue", q), zap.Error(err))
				} else if n > 0 {
					e.log.Debug("promoted delayed jobs", zap.String("queue", q), zap.Int("count", n))
				}
				reaped, err := e.queue.ReapExpired(ctx, q, now)
				if err != nil {
					e.log.Warn("reap failed", zap.String("queue", q), zap.Error(err))
				}
				for _, jobID := range reaped {
					// The worker holding this lease is presumed dead. Route the
					// job through the failure path so it is retried with backoff
					// (or dead-lettered once its crashes exhaust its retries).
					e.log.Warn("recovering job from expired lease",
						zap.String("queue", q), zap.String("job_id", jobID.String()))
					if err := e.jobs.FailExecution(ctx, jobID, e.cfg.WorkerID,
						"lease expired (worker presumed dead)", now); err != nil {
						e.log.Warn("recover expired job failed",
							zap.String("job_id", jobID.String()), zap.Error(err))
					}
				}
			}
			// Worker failure detection: evict registrations whose heartbeat has
			// aged out. The expired-lease reaping above independently returns any
			// jobs those dead workers were holding back to the ready set.
			if e.cfg.HeartbeatTTL > 0 {
				if _, err := e.workers.ReapStale(ctx, e.cfg.HeartbeatTTL); err != nil {
					e.log.Warn("reap stale workers failed", zap.Error(err))
				}
			}
		}
	}
}
