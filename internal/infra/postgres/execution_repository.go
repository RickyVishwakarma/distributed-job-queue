package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// ExecutionRepo is the Postgres implementation of domain.ExecutionRepository.
// The table is append-only, so it exposes no Update.
type ExecutionRepo struct {
	pool *pgxpool.Pool
}

// NewExecutionRepo constructs an ExecutionRepo over an existing pool.
func NewExecutionRepo(pool *pgxpool.Pool) *ExecutionRepo { return &ExecutionRepo{pool: pool} }

// Record appends an execution attempt.
func (r *ExecutionRepo) Record(ctx context.Context, rec *domain.ExecutionRecord) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO executions (id, job_id, worker_id, attempt, started_at, finished_at, success, error)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		rec.ID.String(), rec.JobID.String(), rec.WorkerID, rec.Attempt,
		rec.StartedAt, rec.FinishedAt, rec.Success, rec.Error,
	)
	if err != nil {
		return fmt.Errorf("insert execution: %w", err)
	}
	return nil
}

// ListByJob returns a job's attempt history, oldest first.
func (r *ExecutionRepo) ListByJob(ctx context.Context, jobID uuid.UUID) ([]*domain.ExecutionRecord, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, job_id, worker_id, attempt, started_at, finished_at, success, error
		FROM executions WHERE job_id = $1 ORDER BY attempt`, jobID.String())
	if err != nil {
		return nil, fmt.Errorf("query executions: %w", err)
	}
	defer rows.Close()

	var out []*domain.ExecutionRecord
	for rows.Next() {
		var (
			rec        domain.ExecutionRecord
			idBytes    [16]byte
			jobIDBytes [16]byte
		)
		if err := rows.Scan(&idBytes, &jobIDBytes, &rec.WorkerID, &rec.Attempt,
			&rec.StartedAt, &rec.FinishedAt, &rec.Success, &rec.Error); err != nil {
			return nil, err
		}
		rec.ID = uuid.UUID(idBytes)
		rec.JobID = uuid.UUID(jobIDBytes)
		out = append(out, &rec)
	}
	return out, rows.Err()
}
