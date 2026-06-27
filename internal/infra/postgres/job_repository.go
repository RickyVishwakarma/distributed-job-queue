package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// JobRepo is the Postgres implementation of domain.JobRepository.
type JobRepo struct {
	pool *pgxpool.Pool
}

// NewJobRepo constructs a JobRepo over an existing pool.
func NewJobRepo(pool *pgxpool.Pool) *JobRepo { return &JobRepo{pool: pool} }

const jobColumns = `id, type, queue, payload, priority, state, attempts, max_retries,
	run_at, timeout_ms, last_error, result, created_at, updated_at`

// Create inserts a new job row.
func (r *JobRepo) Create(ctx context.Context, j *domain.Job) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO jobs (`+jobColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
		j.ID.String(), j.Type, j.Queue, []byte(j.Payload), j.Priority, string(j.State),
		j.Attempts, j.MaxRetries, j.RunAt, j.Timeout.Milliseconds(), j.LastError,
		nullableJSON(j.Result), j.CreatedAt, j.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}
	return nil
}

// GetByID loads a single job, returning domain.ErrJobNotFound when absent.
func (r *JobRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	row := r.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id.String())
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrJobNotFound
	}
	return j, err
}

// List returns jobs matching the filter, newest first.
func (r *JobRepo) List(ctx context.Context, f domain.JobFilter) ([]*domain.Job, error) {
	var (
		conds []string
		args  []any
	)
	if f.State != "" {
		args = append(args, string(f.State))
		conds = append(conds, fmt.Sprintf("state = $%d", len(args)))
	}
	if f.Queue != "" {
		args = append(args, f.Queue)
		conds = append(conds, fmt.Sprintf("queue = $%d", len(args)))
	}
	q := `SELECT ` + jobColumns + ` FROM jobs`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, f.Limit)
	q += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d", len(args))
	if f.Offset > 0 {
		args = append(args, f.Offset)
		q += fmt.Sprintf(" OFFSET $%d", len(args))
	}

	rows, err := r.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query jobs: %w", err)
	}
	defer rows.Close()

	var out []*domain.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Update persists all mutable fields of an existing job.
func (r *JobRepo) Update(ctx context.Context, j *domain.Job) error {
	ct, err := r.pool.Exec(ctx, `
		UPDATE jobs SET
			queue = $2, payload = $3, priority = $4, state = $5, attempts = $6,
			max_retries = $7, run_at = $8, timeout_ms = $9, last_error = $10,
			result = $11, updated_at = $12
		WHERE id = $1`,
		j.ID.String(), j.Queue, []byte(j.Payload), j.Priority, string(j.State),
		j.Attempts, j.MaxRetries, j.RunAt, j.Timeout.Milliseconds(), j.LastError,
		nullableJSON(j.Result), j.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	if ct.RowsAffected() == 0 {
		return domain.ErrJobNotFound
	}
	return nil
}

// rowScanner is satisfied by both pgx.Row and pgx.Rows, letting scanJob serve
// single-row and multi-row reads.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(row rowScanner) (*domain.Job, error) {
	var (
		j         domain.Job
		idBytes   [16]byte // pgx scans the native uuid column into a [16]byte
		stateStr  string
		payload   []byte
		result    []byte
		timeoutMs int64
	)
	if err := row.Scan(
		&idBytes, &j.Type, &j.Queue, &payload, &j.Priority, &stateStr, &j.Attempts,
		&j.MaxRetries, &j.RunAt, &timeoutMs, &j.LastError, &result, &j.CreatedAt, &j.UpdatedAt,
	); err != nil {
		return nil, err
	}
	j.ID = uuid.UUID(idBytes)
	j.State = domain.JobState(stateStr)
	j.Payload = payload
	j.Result = result
	j.Timeout = time.Duration(timeoutMs) * time.Millisecond
	return &j, nil
}

// nullableJSON returns nil for empty JSON so the column stores SQL NULL rather
// than an empty string (which jsonb would reject).
func nullableJSON(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}
