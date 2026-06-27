# Architecture

This document explains the major design decisions. The guiding principle is that
**business rules must not depend on infrastructure**: the domain and application
layers know nothing about Postgres, Redis, or HTTP, and could be re-hosted on a
different stack by writing new adapters.

## 1. Layering (hexagonal / ports & adapters)

```
transport/http ─┐                         ┌─ infra/postgres
                ├──▶  app (use cases)  ◀──┤
   worker ──────┘            │            └─ infra/redis
                             ▼
                          domain
                  (entities + ports)
```

- **`internal/domain`** holds entities (`Job`, `Worker`), the state machine,
  the `RetryPolicy`, and the *ports* — interfaces such as `JobRepository`,
  `Queue`, `WorkerRepository`. Ports are defined here, with the consumer, so the
  application layer depends on abstractions it owns (Dependency Inversion).
- **`internal/app`** contains `JobService` and `WorkerService`. All lifecycle
  transitions and the retry decision live in `JobService`, used by *both* the API
  (submit/cancel) and the worker (start/complete/fail). One place, one source of
  truth for the rules.
- **`internal/infra`** implements the ports. Swapping Redis for another broker
  means writing one new type that satisfies `domain.Queue`.
- **`internal/transport/http`** and **`internal/worker`** are delivery
  mechanisms. They translate between the outside world and the application layer.

Constructor injection is used throughout — no service constructs its own
collaborators, which keeps everything unit-testable with fakes (see
`internal/app/job_service_test.go`).

## 2. Why Postgres *and* Redis

A common mistake is to use Redis as the system of record. Redis is fast but its
durability guarantees are weaker than a RDBMS, and rebuilding rich query/audit
capability on top of it is painful. So:

- **Postgres is the source of truth.** Every job, worker, and execution attempt
  is a durable row. The dashboard, audit, and analytics queries run here.
- **Redis is a rebuildable index** holding only job *IDs*, ordered for fast
  priority dequeue. If Redis were wiped, the queue could be reconstructed from
  Postgres (a planned recovery tool).

## 3. The reliable, priority-aware broker

Each logical queue is three Redis sorted sets:

| Set | Holds | Score |
|-----|-------|-------|
| `q:{q}:ready` | dequeuable items | `(PriorityMax - priority)·1e13 + enqueueMillis` |
| `q:{q}:delayed` | items awaiting `RunAt` | `runAtMillis` |
| `q:{q}:processing` | leased items | `leaseDeadlineMillis` |

Members are encoded `"<priority>:<jobID>"` so the promoter and reaper can
recompute a ready score without a metadata lookup.

**Ordering.** `ZPOPMIN` pops the lowest score. The `1e13` multiplier is larger
than any realistic millisecond timestamp, so the priority component dominates and
the timestamp only breaks ties — giving priority ordering with FIFO *within* a
priority band. The maximum score stays well inside the 2⁵³ exact-integer range of
the IEEE-754 doubles Redis uses for scores (proven by
`TestReadyScore_NoCrossBandCollision`).

**Reliability (at-least-once).** `Dequeue` is a Lua script that `ZPOPMIN`s from
`ready` and `ZADD`s to `processing` with a lease deadline — atomically, so an
item can never vanish between the two steps. A worker that finishes calls `Ack`
(remove from `processing`). A worker that **crashes never acks**; once the lease
deadline passes, `ReapExpired` moves the item back to `ready` for another worker.
Handlers must therefore be **idempotent** — the standard contract for any job
queue. Exactly-once is not offered because it is impossible without cooperation
from the job's side effects.

**Delayed/scheduled jobs.** Future-dated items go to `delayed`; a `PromoteDue`
Lua script periodically moves matured items into `ready`, recomputing their
priority score. Retries reuse this path with a backoff `RunAt`.

All three maintenance operations (`PromoteDue`, `ReapExpired`, stale-worker
reaping) are atomic and idempotent, so it is safe for every worker to run them
concurrently. A later slice will add Redis-based leader election to run them as a
singleton for efficiency.

## 4. Job state machine

```
pending ─▶ queued ─▶ running ─┬▶ completed        (terminal)
   │         │         │      ├▶ failed ─┬▶ retrying ─▶ running ...
   │         │         │      │          └▶ dead_letter (terminal)
   └────┬────┴────┬────┘
        ▼         ▼
            cancelled                              (terminal)
```

Transitions are enforced by a table in `domain.Job` (`CanTransition`). Terminal
states reject all transitions. `pending`/`retrying` may go directly to `running`
to cover the crash-recovery window where the broker holds an item whose database
row has not yet advanced.

**Retry accounting.** `Attempts` is incremented when a job *starts*. With
`MaxRetries = N`, a job runs at most `N + 1` times. After a failed attempt,
`RetriesLeft()` (`Attempts <= MaxRetries`) decides retry vs. dead-letter. Backoff
for attempt *k* is `BaseDelay · 2^(k-1)`, capped at `MaxDelay`, then full-jittered
to `[0, capped]` to avoid synchronized retry storms.

## 5. Failure detection — two independent signals

1. **Expired lease** (broker): a job leased longer than `LEASE_TTL` is reaped
   back to `ready`. This recovers *work*.
2. **Missed heartbeat** (registry): a worker that hasn't refreshed within
   `WORKER_HEARTBEAT_TTL` is deleted from the `workers` table. This recovers
   *registry accuracy* for the dashboard.

They are deliberately decoupled: a worker could be alive but stuck on one job
(lease expires, heartbeat fine) or dead entirely (both fire). Conflating them
into a single timeout would mishandle the first case.

## 6. Graceful shutdown

Both binaries install a `signal.NotifyContext` for SIGINT/SIGTERM.

- **API**: stops accepting connections and drains in-flight requests via
  `http.Server.Shutdown` with a timeout.
- **Worker**: consumers stop *leasing* new work but finish their current job.
  Lifecycle writes (`StartExecution`/`Complete`/`Fail`) and `Ack` use a context
  *detached* from the shutdown signal (`context.WithoutCancel`) so a job that was
  mid-flight still records its result. Jobs not finished within `DrainTimeout`
  keep their lease and are reaped elsewhere — no work is lost.

## 7. Migrations

`internal/infra/postgres` embeds `.sql` files and applies them in order inside a
session-level **advisory lock**, so the API and worker booting together cannot
race. Each migration runs in its own transaction and is recorded in
`schema_migrations`. No external migration tool is required; the schema is
reproducible from the binary.

## Planned data model (full ERD)

The current slice ships `jobs`, `workers`, and `executions`. Subsequent slices
add the tables below (kept out of the schema until the code that owns them lands,
so the migration never contains dead tables):

```
users ──< api_keys
jobs  ──< executions
jobs  ──< retries            (per-retry detail; today folded into executions)
jobs  ──< dead_letter_jobs   (today represented by jobs.state = 'dead_letter')
queues                       (per-queue config: rate limits, concurrency caps)
audit_logs                   (who did what, when)
metrics                      (rollups for the dashboard)
```

## Non-functional posture

- **Horizontal scaling**: workers are stateless; add replicas to increase
  throughput. The API is stateless and scales behind a load balancer.
- **High availability**: no in-process queue state; all coordination is in
  Postgres/Redis, both of which have well-understood HA stories.
- **Backpressure**: bounded by worker concurrency and `LEASE_TTL`; the queue
  itself is only memory-bound in Redis.
