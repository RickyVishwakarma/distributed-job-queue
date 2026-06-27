package http

import (
	"encoding/json"
	"time"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// DTOs decouple the wire format from the domain model. The domain types never
// carry JSON tags, so a change to the API contract cannot silently reshape the
// persisted model and vice versa.

type submitJobRequest struct {
	Type           string          `json:"type"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxRetries     int             `json:"maxRetries"`
	DelaySeconds   float64         `json:"delaySeconds"`
	TimeoutSeconds float64         `json:"timeoutSeconds"`
}

type jobResponse struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Queue      string          `json:"queue"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Priority   int             `json:"priority"`
	State      string          `json:"state"`
	Attempts   int             `json:"attempts"`
	MaxRetries int             `json:"maxRetries"`
	RunAt      time.Time       `json:"runAt"`
	TimeoutMs  int64           `json:"timeoutMs"`
	LastError  string          `json:"lastError,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	CreatedAt  time.Time       `json:"createdAt"`
	UpdatedAt  time.Time       `json:"updatedAt"`
}

func toJobResponse(j *domain.Job) jobResponse {
	return jobResponse{
		ID:         j.ID.String(),
		Type:       j.Type,
		Queue:      j.Queue,
		Payload:    j.Payload,
		Priority:   j.Priority,
		State:      string(j.State),
		Attempts:   j.Attempts,
		MaxRetries: j.MaxRetries,
		RunAt:      j.RunAt,
		TimeoutMs:  j.Timeout.Milliseconds(),
		LastError:  j.LastError,
		Result:     j.Result,
		CreatedAt:  j.CreatedAt,
		UpdatedAt:  j.UpdatedAt,
	}
}

type workerResponse struct {
	ID            string    `json:"id"`
	Hostname      string    `json:"hostname"`
	Queues        []string  `json:"queues"`
	Concurrency   int       `json:"concurrency"`
	Status        string    `json:"status"`
	LastHeartbeat time.Time `json:"lastHeartbeat"`
	RegisteredAt  time.Time `json:"registeredAt"`
}

func toWorkerResponse(w *domain.Worker) workerResponse {
	return workerResponse{
		ID:            w.ID,
		Hostname:      w.Hostname,
		Queues:        w.Queues,
		Concurrency:   w.Concurrency,
		Status:        string(w.Status),
		LastHeartbeat: w.LastHeartbeat,
		RegisteredAt:  w.RegisteredAt,
	}
}

type errorResponse struct {
	Error string `json:"error"`
}
