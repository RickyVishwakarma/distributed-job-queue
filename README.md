# distributed-job-queue

A background job queue for Go services. You hand it work over HTTP, a pool of
workers picks the work up and runs it, and the queue deals with the parts that
are tedious to get right by hand: priorities, delays, retries with backoff,
dead-lettering, and recovering jobs when a worker dies mid-execution.

Postgres is the system of record — every job and every execution attempt is a
row you can query. Redis sits in front of it as the actual queue, ordered by
priority. Workers connect to both directly. The whole stack, including metrics
and tracing, comes up with a single `docker compose up`.

## Why this exists

Almost any real service eventually needs to do work outside the request it came
in on: send the welcome email, transcode the upload, reconcile the payment, call
some slow partner API. You don't want the user waiting on that, and you don't
want it silently lost if a process restarts. A job queue is the usual answer, and
this is a self-contained one that doesn't hide the interesting bits behind a SaaS.

It's also a fair bit of distributed-systems surface area in one place — at-least-once
delivery, leases, backoff, leader-less recovery — which is most of why I built it.

## How it works

```
  clients ──HTTP──▶  API  ──┐
                            ├──▶  Redis  (priority queue: ready / delayed / processing)
  workers ◀──lease──────────┘
     │                         ▲
     └────────── Postgres ─────┘   (jobs, workers, execution history — the source of truth)
```

A job is submitted to the API, written to Postgres, and its id is pushed onto a
Redis sorted set. Workers lease the highest-priority job, load it from Postgres,
run the matching handler, and report the result back.

The queue is built from three Redis sorted sets per logical queue:

- **ready** — jobs available to run, scored so higher priority comes out first and
  ties break FIFO,
- **delayed** — jobs waiting for a future time (scheduled jobs, and retries that
  are backing off),
- **processing** — jobs currently leased to a worker, scored by a lease deadline.

Leasing is a single Lua script that pops from `ready` and adds to `processing`
atomically, so a job can't fall between the two. When a worker finishes it
removes the job from `processing`. If a worker crashes it never does that, and
once the lease deadline passes another worker returns the job to circulation and
runs it through the normal failure path — so it retries with backoff, and
eventually dead-letters if it keeps dying. Delivery is therefore at-least-once,
and handlers are expected to be idempotent. (That's the standard trade-off;
exactly-once isn't possible without cooperation from whatever the job touches.)

Retries use exponential backoff with full jitter, capped, so a batch of
simultaneous failures doesn't synchronize into a retry stampede.

There's more detail, and the reasoning behind the structure, in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Running it

```bash
docker compose -f deploy/docker-compose.yml up --build
```

That starts Postgres, Redis, the API on `:8080`, two workers, a web dashboard,
and a small monitoring stack (Prometheus, Grafana, Jaeger).

Then open the dashboard at **http://localhost:8081** — submit jobs from a form
and watch them move through the queue in real time, see the worker pool, queue
depth and recent failures. It's the easiest way to get a feel for what the
system does without touching the API directly.

Submit a few jobs (examples use `curl`; on Windows PowerShell use
`Invoke-RestMethod`):

```bash
# runs immediately
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"echo","payload":{"hello":"world"},"priority":5}'

# runs in 30 seconds
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"sleep","payload":{"ms":2000},"delaySeconds":30}'

# fails every time -> retries, then dead-letters
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"fail","maxRetries":3}'

curl -s localhost:8080/v1/jobs/<id>
curl -s 'localhost:8080/v1/jobs?state=dead_letter'
curl -s localhost:8080/v1/queues
```

The bundled handlers (`echo`, `sleep`, `fail`, `flaky`) exist so the thing does
something out of the box. Real handlers go in
[internal/worker/handlers.go](internal/worker/handlers.go).

Scale workers with `docker compose ... up --scale worker=4`; Prometheus picks up
the new replicas on its own.

## UIs

| | | |
|--|--|--|
| Dashboard | http://localhost:8081 | submit jobs, live job/worker/queue view |
| Grafana | http://localhost:3001 | metrics: throughput, latency, depth, error rate |
| Prometheus | http://localhost:9090 | raw metrics and queries |
| Jaeger | http://localhost:16686 | per-request and per-job traces |

The dashboard (`web/`, React + Vite + Tailwind) is the app UI. Grafana is for
metrics over time and is provisioned automatically; Jaeger shows each request and
job execution as a span.

## API

```
POST   /v1/jobs            submit a job
GET    /v1/jobs            list jobs (?state= &queue= &limit= &offset=)
GET    /v1/jobs/{id}       fetch one job
DELETE /v1/jobs/{id}       cancel a job
POST   /v1/workers/register
GET    /v1/workers
GET    /v1/queues          queue depth stats
GET    /healthz            liveness
GET    /readyz             readiness (checks Postgres + Redis)
GET    /metrics            Prometheus exposition
```

## Configuration

Everything is read from the environment at startup; see
[.env.example](.env.example). The defaults work for local development. The ones
worth knowing:

| Variable | Default | |
|--|--|--|
| `POSTGRES_DSN` | `postgres://jobq:jobq@localhost:5432/jobq?sslmode=disable` | |
| `REDIS_ADDR` | `localhost:6379` | |
| `WORKER_QUEUES` | `default` | comma-separated |
| `WORKER_CONCURRENCY` | `5` | jobs in flight per worker |
| `LEASE_TTL` | `30s` | should exceed your longest job |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | _(empty)_ | tracing off when unset |

## Layout

```
cmd/                 api and worker entrypoints
internal/
  domain/            entities, the job state machine, retry policy, interfaces
  app/               use cases (job lifecycle, worker registry)
  infra/             postgres, redis, metrics, tracing, config
  transport/http/    gin handlers
  worker/            worker runtime and handlers
pkg/logger/          zap setup
web/                 dashboard (React + Vite + Tailwind, served by nginx)
deploy/              docker-compose + prometheus/grafana config
```

The dependency direction only ever points inward toward `domain`, which has no
imports outside the standard library and a uuid helper. That's what keeps the
business logic testable without a database or a broker.

## Tests

```bash
go test ./...
```

The unit tests cover the parts where the logic is subtle and easy to get wrong:
the backoff math, the state-machine transitions, the Redis score ordering, and
the full submit → run → retry → dead-letter lifecycle (against in-memory fakes,
no Docker needed).

## Status

The core, the dashboard, and the observability stack are done and run end to end.
Still on the list: gRPC for worker traffic, a cron/scheduler service, Redis leader
election so the maintenance loops run once rather than per-worker, and auth +
rate limiting + an audit log. The layering is set up so these slot in without
reworking what's there.

## License

MIT
