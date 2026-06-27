package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// JobState enumerates the lifecycle states of a job. The legal transitions are
// encoded in CanTransition; persistence layers store the string value verbatim.
type JobState string

const (
	StatePending    JobState = "pending"     // accepted, not yet placed on a queue
	StateQueued     JobState = "queued"       // on a Redis queue, awaiting a worker
	StateRunning    JobState = "running"      // leased by a worker and executing
	StateCompleted  JobState = "completed"    // finished successfully (terminal)
	StateFailed     JobState = "failed"       // attempt failed; may retry or dead-letter
	StateRetrying   JobState = "retrying"     // scheduled for another attempt (delayed)
	StateDeadLetter JobState = "dead_letter"  // retries exhausted (terminal)
	StateCancelled  JobState = "cancelled"    // cancelled by an operator (terminal)
)

// PriorityMax is the highest selectable priority. Priorities are clamped to
// [0, PriorityMax]; higher values are dequeued before lower ones. The bound is
// fixed so the Redis score encoding (see infra/redis) cannot collide with the
// timestamp component used for FIFO ordering within a priority band.
const PriorityMax = 9

// terminalStates are states from which no further transition is permitted.
var terminalStates = map[JobState]bool{
	StateCompleted:  true,
	StateDeadLetter: true,
	StateCancelled:  true,
}

// transitions defines the directed graph of the job state machine. A transition
// is legal iff the target appears in the source's adjacency set.
//
// Note that pending and retrying both permit a direct move to running: a job is
// only ever leased by a worker after it has been placed on the broker, so this
// also covers the crash-recovery window where the broker holds an item whose
// database row has not yet advanced past pending.
var transitions = map[JobState]map[JobState]bool{
	StatePending:  {StateQueued: true, StateRunning: true, StateCancelled: true},
	StateQueued:   {StateRunning: true, StateCancelled: true},
	StateRunning:  {StateCompleted: true, StateFailed: true, StateCancelled: true},
	StateFailed:   {StateRetrying: true, StateDeadLetter: true},
	StateRetrying: {StateQueued: true, StateRunning: true, StateCancelled: true},
}

// Job is the central domain aggregate. It is a plain value type with no
// dependency on storage or transport; behaviour lives in its methods so the
// invariants travel with the data.
type Job struct {
	ID         uuid.UUID
	Type       string          // handler key, e.g. "email.send"
	Queue      string          // logical queue name, e.g. "default"
	Payload    json.RawMessage // opaque, handler-defined input
	Priority   int             // clamped to [0, PriorityMax]
	State      JobState
	Attempts   int           // completed execution attempts
	MaxRetries int           // additional attempts allowed after the first failure
	RunAt      time.Time     // earliest execution time (delayed/scheduled jobs)
	Timeout    time.Duration // per-attempt execution budget; 0 means use worker default
	LastError  string        // error message from the most recent failed attempt
	Result     json.RawMessage
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// CanTransition reports whether moving to next is permitted from the current
// state. Terminal states permit no transitions.
func (j *Job) CanTransition(next JobState) bool {
	if terminalStates[j.State] {
		return false
	}
	return transitions[j.State][next]
}

// Transition applies a state change, returning ErrInvalidTransition if it is
// not permitted. UpdatedAt is advanced on success.
func (j *Job) Transition(next JobState, now time.Time) error {
	if !j.CanTransition(next) {
		return ErrInvalidTransition
	}
	j.State = next
	j.UpdatedAt = now
	return nil
}

// IsTerminal reports whether the job has reached a state from which it will not
// change without operator intervention.
func (j *Job) IsTerminal() bool { return terminalStates[j.State] }

// RetriesLeft reports how many further attempts the job may make. A job has
// retries left while the number of attempts is within MaxRetries.
func (j *Job) RetriesLeft() bool { return j.Attempts <= j.MaxRetries }

// ClampPriority normalises Priority into the valid band. Callers should invoke
// this before enqueueing so the queue's score encoding holds.
func (j *Job) ClampPriority() {
	if j.Priority < 0 {
		j.Priority = 0
	}
	if j.Priority > PriorityMax {
		j.Priority = PriorityMax
	}
}
