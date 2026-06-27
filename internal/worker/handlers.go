package worker

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"time"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// RegisterBuiltinHandlers registers a small set of demonstration handlers. They
// exist so the system can be exercised end-to-end out of the box; a real
// deployment replaces them with domain-specific handlers.
func RegisterBuiltinHandlers(e *Engine) {
	e.Register("echo", echoHandler)
	e.Register("sleep", sleepHandler)
	e.Register("fail", failHandler)
	e.Register("flaky", flakyHandler)
}

// echoHandler returns its payload unchanged. Useful as a liveness job.
func echoHandler(_ context.Context, job *domain.Job) (json.RawMessage, error) {
	return job.Payload, nil
}

// sleepHandler sleeps for payload.ms milliseconds (default 1000), honouring
// context cancellation so it cooperates with job timeouts.
func sleepHandler(ctx context.Context, job *domain.Job) (json.RawMessage, error) {
	var p struct {
		MS int `json:"ms"`
	}
	_ = json.Unmarshal(job.Payload, &p)
	if p.MS <= 0 {
		p.MS = 1000
	}
	select {
	case <-time.After(time.Duration(p.MS) * time.Millisecond):
		return json.RawMessage(`{"slept_ms":` + itoa(p.MS) + `}`), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// failHandler always fails, exercising the retry/backoff/dead-letter path.
func failHandler(_ context.Context, _ *domain.Job) (json.RawMessage, error) {
	return nil, errors.New("intentional failure")
}

// flakyHandler fails ~50% of the time, demonstrating retries that eventually
// succeed.
func flakyHandler(_ context.Context, _ *domain.Job) (json.RawMessage, error) {
	if rand.Intn(2) == 0 {
		return nil, errors.New("transient flake")
	}
	return json.RawMessage(`{"ok":true}`), nil
}

// itoa is a tiny allocation-free integer formatter for small positive numbers
// used in the result payloads above.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
