// Package redis implements the domain.Queue port as a reliable, priority-aware
// broker on top of Redis sorted sets.
//
// Design
//
// Each logical queue is backed by three sorted sets:
//
//	q:{queue}:ready       items available for immediate dequeue
//	q:{queue}:delayed     items waiting for their RunAt (delayed/retry/scheduled)
//	q:{queue}:processing  items leased by a worker, scored by lease deadline
//
// A member is encoded as "<priority>:<jobID>" so the promoter and reaper can
// recompute a ready score without a separate metadata lookup.
//
// Ordering. The ready score is
//
//	(PriorityMax - priority) * 1e13 + enqueueMillis
//
// ZPOPMIN therefore pops the highest priority first and, within a priority band,
// the earliest-enqueued item (FIFO). The 1e13 multiplier exceeds any realistic
// millisecond timestamp, so the priority and time components never overlap, and
// the largest possible score stays well within the 2^53 exact-integer range of
// the doubles Redis uses for scores.
//
// Reliability. Dequeue atomically moves an item from ready to processing with a
// lease deadline (ZPOPMIN + ZADD in one Lua script, so no item can be lost
// between the two). A worker that finishes calls Ack to drop the lease; a worker
// that crashes never acks, and ReapExpired returns the item to ready once the
// deadline passes. This yields at-least-once delivery — handlers must be
// idempotent, which is the standard contract for a job queue.
package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/sambella/distributed-job-queue/internal/domain"
)

// Queue is the Redis-backed implementation of domain.Queue.
type Queue struct {
	rdb *goredis.Client
}

// NewQueue wraps an existing go-redis client.
func NewQueue(rdb *goredis.Client) *Queue { return &Queue{rdb: rdb} }

// Connect opens a Redis client and verifies connectivity.
func Connect(ctx context.Context, addr string, db int) (*goredis.Client, error) {
	rdb := goredis.NewClient(&goredis.Options{Addr: addr, DB: db})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return rdb, nil
}

// priorityMultiplier separates the priority and timestamp components of a score.
const priorityMultiplier = 1e13

func readyKey(q string) string      { return "q:" + q + ":ready" }
func delayedKey(q string) string    { return "q:" + q + ":delayed" }
func processingKey(q string) string { return "q:" + q + ":processing" }

// member encodes priority and job ID into the sorted-set member string.
func member(priority int, id uuid.UUID) string {
	return strconv.Itoa(priority) + ":" + id.String()
}

// parseMember decodes a member string back into its priority and job ID.
func parseMember(m string) (int, uuid.UUID, error) {
	sep := strings.IndexByte(m, ':')
	if sep < 0 {
		return 0, uuid.Nil, fmt.Errorf("malformed queue member %q", m)
	}
	prio, err := strconv.Atoi(m[:sep])
	if err != nil {
		return 0, uuid.Nil, fmt.Errorf("malformed priority in %q: %w", m, err)
	}
	id, err := uuid.Parse(m[sep+1:])
	if err != nil {
		return 0, uuid.Nil, fmt.Errorf("malformed job id in %q: %w", m, err)
	}
	return prio, id, nil
}

// readyScore computes the ready-set score for a priority at a given time.
func readyScore(priority int, atMillis int64) float64 {
	return float64(domain.PriorityMax-priority)*priorityMultiplier + float64(atMillis)
}

// --- Lua scripts (atomic multi-step operations) ---

// dequeueScript pops the top ready item and leases it into processing.
// KEYS: ready, processing. ARGV: leaseDeadlineMillis.
var dequeueScript = goredis.NewScript(`
local popped = redis.call('ZPOPMIN', KEYS[1], 1)
if #popped == 0 then return false end
local m = popped[1]
redis.call('ZADD', KEYS[2], ARGV[1], m)
return m
`)

// promoteScript moves all due delayed items into ready, recomputing their score.
// KEYS: delayed, ready. ARGV: nowMillis, priorityMax.
var promoteScript = goredis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, m in ipairs(due) do
  local sep = string.find(m, ':')
  local prio = tonumber(string.sub(m, 1, sep - 1))
  local score = (tonumber(ARGV[2]) - prio) * 10000000000000 + tonumber(ARGV[1])
  redis.call('ZADD', KEYS[2], score, m)
  redis.call('ZREM', KEYS[1], m)
end
return #due
`)

// reapScript atomically removes expired-lease items from the processing set and
// returns them. Because the whole script runs atomically (Redis is
// single-threaded), each expired member is handed to exactly one caller even
// when many workers reap concurrently. Recovery (retry/dead-letter) is the
// caller's responsibility, so this script does not re-queue.
// KEYS: processing. ARGV: nowMillis.
var reapScript = goredis.NewScript(`
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, m in ipairs(expired) do
  redis.call('ZREM', KEYS[1], m)
end
return expired
`)

// Enqueue places an item on its queue: delayed if RunAt is in the future,
// otherwise immediately ready.
func (q *Queue) Enqueue(ctx context.Context, item domain.QueueItem) error {
	m := member(item.Priority, item.JobID)
	now := time.Now()
	if item.RunAt.After(now) {
		score := float64(item.RunAt.UnixMilli())
		if err := q.rdb.ZAdd(ctx, delayedKey(item.Queue), goredis.Z{Score: score, Member: m}).Err(); err != nil {
			return fmt.Errorf("zadd delayed: %w", err)
		}
		return nil
	}
	score := readyScore(item.Priority, now.UnixMilli())
	if err := q.rdb.ZAdd(ctx, readyKey(item.Queue), goredis.Z{Score: score, Member: m}).Err(); err != nil {
		return fmt.Errorf("zadd ready: %w", err)
	}
	return nil
}

// Dequeue leases the top ready item, or returns domain.ErrQueueEmpty.
func (q *Queue) Dequeue(ctx context.Context, queue string, lease time.Duration) (*domain.QueueItem, error) {
	deadline := time.Now().Add(lease).UnixMilli()
	res, err := dequeueScript.Run(ctx, q.rdb,
		[]string{readyKey(queue), processingKey(queue)},
		deadline,
	).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, domain.ErrQueueEmpty
	}
	if err != nil {
		return nil, fmt.Errorf("dequeue: %w", err)
	}
	m, ok := res.(string)
	if !ok {
		return nil, domain.ErrQueueEmpty
	}
	prio, id, err := parseMember(m)
	if err != nil {
		return nil, err
	}
	return &domain.QueueItem{JobID: id, Queue: queue, Priority: prio, Token: m}, nil
}

// Ack drops a completed item's lease from the processing set.
func (q *Queue) Ack(ctx context.Context, queue, token string) error {
	if err := q.rdb.ZRem(ctx, processingKey(queue), token).Err(); err != nil {
		return fmt.Errorf("ack: %w", err)
	}
	return nil
}

// PromoteDue moves delayed items whose time has come into the ready set.
func (q *Queue) PromoteDue(ctx context.Context, queue string, now time.Time) (int, error) {
	n, err := promoteScript.Run(ctx, q.rdb,
		[]string{delayedKey(queue), readyKey(queue)},
		now.UnixMilli(), domain.PriorityMax,
	).Int()
	if err != nil {
		return 0, fmt.Errorf("promote: %w", err)
	}
	return n, nil
}

// ReapExpired removes expired-lease items from the processing set and returns
// their job IDs for failure-path recovery by the caller.
func (q *Queue) ReapExpired(ctx context.Context, queue string, now time.Time) ([]uuid.UUID, error) {
	members, err := reapScript.Run(ctx, q.rdb,
		[]string{processingKey(queue)},
		now.UnixMilli(),
	).StringSlice()
	if err != nil {
		return nil, fmt.Errorf("reap: %w", err)
	}
	ids := make([]uuid.UUID, 0, len(members))
	for _, m := range members {
		_, id, err := parseMember(m)
		if err != nil {
			// Skip malformed members rather than aborting the whole reap.
			continue
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// Stats reports the current depth of each stage of a queue.
func (q *Queue) Stats(ctx context.Context, queue string) (domain.QueueStats, error) {
	pipe := q.rdb.Pipeline()
	ready := pipe.ZCard(ctx, readyKey(queue))
	delayed := pipe.ZCard(ctx, delayedKey(queue))
	processing := pipe.ZCard(ctx, processingKey(queue))
	if _, err := pipe.Exec(ctx); err != nil {
		return domain.QueueStats{}, fmt.Errorf("stats: %w", err)
	}
	return domain.QueueStats{
		Queue:      queue,
		Ready:      ready.Val(),
		Delayed:    delayed.Val(),
		Processing: processing.Val(),
	}, nil
}
