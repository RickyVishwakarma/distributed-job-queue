package http

import (
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/sambella/distributed-job-queue/internal/app"
	"github.com/sambella/distributed-job-queue/internal/domain"
)

// JobHandler exposes job operations over HTTP. It depends on the application
// service, not on any repository, keeping transport concerns (status codes,
// JSON shape) out of the business logic.
type JobHandler struct {
	jobs *app.JobService
}

// NewJobHandler constructs a JobHandler.
func NewJobHandler(jobs *app.JobService) *JobHandler { return &JobHandler{jobs: jobs} }

// Submit handles POST /v1/jobs.
func (h *JobHandler) Submit(c *gin.Context) {
	var req submitJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid JSON body: " + err.Error()})
		return
	}
	cmd := app.SubmitCommand{
		Type:       req.Type,
		Queue:      req.Queue,
		Payload:    req.Payload,
		Priority:   req.Priority,
		MaxRetries: req.MaxRetries,
		Delay:      time.Duration(req.DelaySeconds * float64(time.Second)),
		Timeout:    time.Duration(req.TimeoutSeconds * float64(time.Second)),
	}
	job, err := h.jobs.Submit(c.Request.Context(), cmd)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, toJobResponse(job))
}

// Get handles GET /v1/jobs/:id.
func (h *JobHandler) Get(c *gin.Context) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid job id"})
		return
	}
	job, err := h.jobs.Get(c.Request.Context(), id)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, toJobResponse(job))
}

// List handles GET /v1/jobs?state=&queue=&limit=&offset=.
func (h *JobHandler) List(c *gin.Context) {
	f := domain.JobFilter{
		State:  domain.JobState(c.Query("state")),
		Queue:  c.Query("queue"),
		Limit:  atoiDefault(c.Query("limit"), 50),
		Offset: atoiDefault(c.Query("offset"), 0),
	}
	jobs, err := h.jobs.List(c.Request.Context(), f)
	if err != nil {
		writeError(c, err)
		return
	}
	out := make([]jobResponse, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, toJobResponse(j))
	}
	c.JSON(http.StatusOK, gin.H{"jobs": out, "count": len(out)})
}

// Cancel handles DELETE /v1/jobs/:id (cancellation, not hard delete).
func (h *JobHandler) Cancel(c *gin.Context) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid job id"})
		return
	}
	job, err := h.jobs.Cancel(c.Request.Context(), id)
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, toJobResponse(job))
}

// writeError maps domain sentinel errors to HTTP status codes. This is the one
// place that knows the mapping, so handlers stay terse.
func writeError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, domain.ErrJobNotFound), errors.Is(err, domain.ErrWorkerNotFound):
		c.JSON(http.StatusNotFound, errorResponse{Error: err.Error()})
	case errors.Is(err, domain.ErrValidation):
		c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
	case errors.Is(err, domain.ErrJobNotCancellable), errors.Is(err, domain.ErrInvalidTransition):
		c.JSON(http.StatusConflict, errorResponse{Error: err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, errorResponse{Error: "internal error"})
	}
}
