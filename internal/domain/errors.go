package domain

import "errors"

// Domain-level sentinel errors. Transport and infrastructure layers map these
// to protocol-specific responses (HTTP status codes, gRPC codes) so the domain
// stays free of any delivery-mechanism concerns.
var (
	// ErrJobNotFound is returned when a job lookup yields no row.
	ErrJobNotFound = errors.New("job not found")

	// ErrWorkerNotFound is returned when a worker lookup yields no row.
	ErrWorkerNotFound = errors.New("worker not found")

	// ErrInvalidTransition is returned when a state change violates the job
	// state machine (see Job.CanTransition).
	ErrInvalidTransition = errors.New("invalid job state transition")

	// ErrJobNotCancellable is returned when cancellation is requested for a job
	// in a terminal state.
	ErrJobNotCancellable = errors.New("job is not in a cancellable state")

	// ErrJobNotRunnable is returned by StartExecution when a leased job can no
	// longer run (e.g. it was cancelled or already reached a terminal state).
	// The worker treats this as "ack and skip" rather than a failure.
	ErrJobNotRunnable = errors.New("job is not in a runnable state")

	// ErrValidation wraps user-input validation failures.
	ErrValidation = errors.New("validation error")

	// ErrQueueEmpty signals that a dequeue attempt found no ready work. It is a
	// control-flow signal, not an error condition, and callers should treat it
	// as "nothing to do right now".
	ErrQueueEmpty = errors.New("queue is empty")
)
