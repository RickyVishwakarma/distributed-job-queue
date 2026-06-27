package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// WorkerRepo is the Postgres implementation of domain.WorkerRepository.
type WorkerRepo struct {
	pool *pgxpool.Pool
}

// NewWorkerRepo constructs a WorkerRepo over an existing pool.
func NewWorkerRepo(pool *pgxpool.Pool) *WorkerRepo { return &WorkerRepo{pool: pool} }

// Upsert inserts a worker or refreshes an existing registration. Registration
// is idempotent on the worker-chosen ID.
func (r *WorkerRepo) Upsert(ctx context.Context, w *domain.Worker) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO workers (id, hostname, queues, concurrency, status, last_heartbeat, registered_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (id) DO UPDATE SET
			hostname = EXCLUDED.hostname,
			queues = EXCLUDED.queues,
			concurrency = EXCLUDED.concurrency,
			status = EXCLUDED.status,
			last_heartbeat = EXCLUDED.last_heartbeat`,
		w.ID, w.Hostname, w.Queues, w.Concurrency, string(w.Status), w.LastHeartbeat, w.RegisteredAt,
	)
	if err != nil {
		return fmt.Errorf("upsert worker: %w", err)
	}
	return nil
}

// Heartbeat refreshes a worker's liveness timestamp and keeps it marked active.
func (r *WorkerRepo) Heartbeat(ctx context.Context, id string, at time.Time) error {
	ct, err := r.pool.Exec(ctx,
		`UPDATE workers SET last_heartbeat = $2, status = $3 WHERE id = $1`,
		id, at, string(domain.WorkerActive),
	)
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	if ct.RowsAffected() == 0 {
		return domain.ErrWorkerNotFound
	}
	return nil
}

// List returns all registered workers.
func (r *WorkerRepo) List(ctx context.Context) ([]*domain.Worker, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, hostname, queues, concurrency, status, last_heartbeat, registered_at FROM workers ORDER BY registered_at`)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()

	var out []*domain.Worker
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// Stale returns workers whose last heartbeat predates cutoff.
func (r *WorkerRepo) Stale(ctx context.Context, cutoff time.Time) ([]*domain.Worker, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, hostname, queues, concurrency, status, last_heartbeat, registered_at
		 FROM workers WHERE last_heartbeat < $1`, cutoff)
	if err != nil {
		return nil, fmt.Errorf("query stale workers: %w", err)
	}
	defer rows.Close()

	var out []*domain.Worker
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// Delete removes a worker registration.
func (r *WorkerRepo) Delete(ctx context.Context, id string) error {
	_, err := r.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete worker: %w", err)
	}
	return nil
}

func scanWorker(row rowScanner) (*domain.Worker, error) {
	var (
		w         domain.Worker
		statusStr string
	)
	if err := row.Scan(&w.ID, &w.Hostname, &w.Queues, &w.Concurrency, &statusStr, &w.LastHeartbeat, &w.RegisteredAt); err != nil {
		return nil, err
	}
	w.Status = domain.WorkerStatus(statusStr)
	return &w, nil
}
