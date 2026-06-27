package domain

import "time"

// WorkerStatus reflects liveness as inferred from heartbeats.
type WorkerStatus string

const (
	WorkerActive WorkerStatus = "active"
	WorkerStale  WorkerStatus = "stale" // missed heartbeat window; eligible for reaping
)

// Worker is the registration record for a single worker process. Identity is
// the worker-chosen ID (typically hostname+pid+random) so a restarted worker
// re-registers under a fresh identity and the old record ages out.
type Worker struct {
	ID            string
	Hostname      string
	Queues        []string // queues this worker polls
	Concurrency   int      // max simultaneous jobs
	Status        WorkerStatus
	LastHeartbeat time.Time
	RegisteredAt  time.Time
}

// IsStale reports whether the worker has missed its heartbeat window as of now.
// A worker is considered stale when the gap since its last heartbeat exceeds
// ttl; the failure detector uses this to trigger lease reassignment.
func (w *Worker) IsStale(now time.Time, ttl time.Duration) bool {
	return now.Sub(w.LastHeartbeat) > ttl
}
