package domain

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// This file defines the ports (interfaces) the application layer depends on.
// Infrastructure adapters (Postgres, Redis) implement them. Keeping the
// interfaces in the domain package — and owned by the consumer, not the
// implementer — is what lets the application layer remain ignorant of any
// concrete storage or transport, satisfying the Dependency Inversion Principle.

// JobFilter constrains a List query. Zero-value fields are ignored.
type JobFilter struct {
	State JobState
	Queue string
	Limit int
	Offset int
}

// JobRepository is the persistence port for jobs. Postgres is the source of
// truth; the Redis queue holds only job IDs and is treated as a rebuildable
// index.
type JobRepository interface {
	Create(ctx context.Context, job *Job) error
	GetByID(ctx context.Context, id uuid.UUID) (*Job, error)
	List(ctx context.Context, f JobFilter) ([]*Job, error)
	// Update persists all mutable fields of an existing job.
	Update(ctx context.Context, job *Job) error
}

// ExecutionRecord captures a single execution attempt for audit and metrics.
type ExecutionRecord struct {
	ID         uuid.UUID
	JobID      uuid.UUID
	WorkerID   string
	Attempt    int
	StartedAt  time.Time
	FinishedAt time.Time
	Success    bool
	Error      string
}

// ExecutionRepository records execution attempts. It is separate from
// JobRepository so the append-only attempt history can scale and be queried
// independently of the mutable job row.
type ExecutionRepository interface {
	Record(ctx context.Context, rec *ExecutionRecord) error
	ListByJob(ctx context.Context, jobID uuid.UUID) ([]*ExecutionRecord, error)
}

// WorkerRepository persists worker registrations and heartbeats.
type WorkerRepository interface {
	Upsert(ctx context.Context, w *Worker) error
	Heartbeat(ctx context.Context, id string, at time.Time) error
	List(ctx context.Context) ([]*Worker, error)
	// Stale returns workers whose last heartbeat is older than cutoff.
	Stale(ctx context.Context, cutoff time.Time) ([]*Worker, error)
	Delete(ctx context.Context, id string) error
}

// QueueItem is the unit of work placed on the queue. It carries only what the
// broker needs for ordering plus the JobID used to load the full job from the
// repository. Token is the opaque broker-internal handle (the Redis sorted-set
// member) that must be passed back to Ack/Nack the leased item.
type QueueItem struct {
	JobID    uuid.UUID
	Queue    string
	Priority int
	RunAt    time.Time
	Token    string
}

// QueueStats is a point-in-time snapshot of a queue's depth across its stages.
type QueueStats struct {
	Queue      string
	Ready      int64 // available for immediate dequeue
	Delayed    int64 // waiting for RunAt
	Processing int64 // leased by a worker, awaiting ack
}

// Queue is the message-broker port. The Redis adapter implements a reliable
// queue: Dequeue moves an item into a processing set with a lease deadline, and
// items whose lease expires (e.g. the worker crashed) are returned to the ready
// set by ReapExpired. This gives at-least-once delivery without losing work.
type Queue interface {
	// Enqueue places an item on its queue. If RunAt is in the future the item
	// goes to the delayed set; otherwise it is immediately ready.
	Enqueue(ctx context.Context, item QueueItem) error
	// Dequeue leases the highest-priority ready item from queue, moving it to
	// the processing set with the given lease TTL. Returns ErrQueueEmpty when
	// nothing is ready.
	Dequeue(ctx context.Context, queue string, lease time.Duration) (*QueueItem, error)
	// Ack removes a successfully handled item's lease from the processing set.
	Ack(ctx context.Context, queue, token string) error
	// PromoteDue moves items whose RunAt has passed from delayed to ready,
	// returning the number promoted.
	PromoteDue(ctx context.Context, queue string, now time.Time) (int, error)
	// ReapExpired removes items whose lease has expired from the processing set
	// and returns their job IDs. The caller routes each through the failure path
	// (so a crashed worker's job is retried with backoff, or dead-lettered after
	// repeated crashes) rather than blindly re-queueing it. Each expired item is
	// returned to exactly one caller because the underlying operation is atomic.
	ReapExpired(ctx context.Context, queue string, now time.Time) ([]uuid.UUID, error)
	// Stats returns current queue depths.
	Stats(ctx context.Context, queue string) (QueueStats, error)
}

// Clock abstracts time so schedulers and the state machine can be tested
// deterministically. Production code uses SystemClock.
type Clock interface {
	Now() time.Time
}

// SystemClock is the real wall-clock implementation of Clock.
type SystemClock struct{}

// Now returns the current time.
func (SystemClock) Now() time.Time { return time.Now() }
