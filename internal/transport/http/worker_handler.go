package http

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/sambella/distributed-job-queue/internal/app"
	"github.com/sambella/distributed-job-queue/internal/domain"
)

// WorkerHandler exposes the worker registry over HTTP. Workers in this system
// connect to the datastore directly, but the registration endpoint is provided
// for clients (and language ports) that prefer to register via the API.
type WorkerHandler struct {
	workers *app.WorkerService
}

// NewWorkerHandler constructs a WorkerHandler.
func NewWorkerHandler(workers *app.WorkerService) *WorkerHandler {
	return &WorkerHandler{workers: workers}
}

type registerWorkerRequest struct {
	ID          string   `json:"id"`
	Hostname    string   `json:"hostname"`
	Queues      []string `json:"queues"`
	Concurrency int      `json:"concurrency"`
}

// Register handles POST /v1/workers/register.
func (h *WorkerHandler) Register(c *gin.Context) {
	var req registerWorkerRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid JSON body: " + err.Error()})
		return
	}
	if req.ID == "" {
		c.JSON(http.StatusBadRequest, errorResponse{Error: "worker id is required"})
		return
	}
	w := &domain.Worker{
		ID:          req.ID,
		Hostname:    req.Hostname,
		Queues:      req.Queues,
		Concurrency: req.Concurrency,
	}
	if err := h.workers.Register(c.Request.Context(), w); err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, toWorkerResponse(w))
}

// List handles GET /v1/workers.
func (h *WorkerHandler) List(c *gin.Context) {
	workers, err := h.workers.List(c.Request.Context())
	if err != nil {
		writeError(c, err)
		return
	}
	out := make([]workerResponse, 0, len(workers))
	for _, w := range workers {
		out = append(out, toWorkerResponse(w))
	}
	c.JSON(http.StatusOK, gin.H{"workers": out, "count": len(out)})
}
