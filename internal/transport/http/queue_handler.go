package http

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// QueueHandler reports queue depth statistics. It reads directly from the broker
// port since depth is a live property of the queue, not of the database.
type QueueHandler struct {
	queue  domain.Queue
	queues []string // known queue names to report on
}

// NewQueueHandler constructs a QueueHandler for the given known queue names.
func NewQueueHandler(queue domain.Queue, queues []string) *QueueHandler {
	return &QueueHandler{queue: queue, queues: queues}
}

type queueStatsResponse struct {
	Queue      string `json:"queue"`
	Ready      int64  `json:"ready"`
	Delayed    int64  `json:"delayed"`
	Processing int64  `json:"processing"`
}

// List handles GET /v1/queues.
func (h *QueueHandler) List(c *gin.Context) {
	out := make([]queueStatsResponse, 0, len(h.queues))
	for _, name := range h.queues {
		s, err := h.queue.Stats(c.Request.Context(), name)
		if err != nil {
			writeError(c, err)
			return
		}
		out = append(out, queueStatsResponse{
			Queue:      s.Queue,
			Ready:      s.Ready,
			Delayed:    s.Delayed,
			Processing: s.Processing,
		})
	}
	c.JSON(http.StatusOK, gin.H{"queues": out})
}
