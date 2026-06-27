package metrics

import (
	"context"
	"time"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// Collector periodically samples queue depths and the worker count and writes
// them to the gauge metrics. Gauges describe current state (not events), so
// they are best sampled on a timer rather than mutated from the hot path. This
// runs in the API process only, so the global gauges are reported by a single
// source rather than duplicated across worker replicas.
type Collector struct {
	prom    *Prometheus
	queue   domain.Queue
	workers interface {
		List(ctx context.Context) ([]*domain.Worker, error)
	}
	queues []string
}

// NewCollector builds a Collector for the given queues.
func NewCollector(prom *Prometheus, queue domain.Queue, workers interface {
	List(ctx context.Context) ([]*domain.Worker, error)
}, queues []string) *Collector {
	return &Collector{prom: prom, queue: queue, workers: workers, queues: queues}
}

// Run samples on the given interval until ctx is cancelled. It samples once
// immediately so the gauges are populated without waiting a full interval.
func (c *Collector) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	c.sample(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.sample(ctx)
		}
	}
}

func (c *Collector) sample(ctx context.Context) {
	for _, q := range c.queues {
		s, err := c.queue.Stats(ctx, q)
		if err != nil {
			continue
		}
		c.prom.SetQueueDepth(q, "ready", float64(s.Ready))
		c.prom.SetQueueDepth(q, "delayed", float64(s.Delayed))
		c.prom.SetQueueDepth(q, "processing", float64(s.Processing))
	}
	if ws, err := c.workers.List(ctx); err == nil {
		c.prom.SetWorkersActive(float64(len(ws)))
	}
}
