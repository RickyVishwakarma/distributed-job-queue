# Distributed Job Queue

A horizontally-scalable, fault-tolerant job queue written in Go. Postgres is the
durable source of truth; Redis is a fast, priority-aware broker with reliable
(at-least-once) delivery. Workers connect directly to both, lease jobs under a
time-bounded lock, and a crashed worker's in-flight jobs are automatically
returned to the queue.

> **Project status.** This repository is being built in vertical slices. The
> current slice delivers a **working end-to-end core** — submit → queue → execute
> → retry/backoff → dead-letter, with worker registration, heartbeats, failure
> detection, graceful shutdown, and a clean hexagonal architecture. The
> [roadmap](#roadmap) lists what is intentionally not yet implemented (gRPC,
> auth, Prometheus/OTel, K8s/Helm, the React dashboard). Nothing in this slice is
> stubbed: every feature listed under [What works today](#what-works-today) is
> real and tested.

## Architecture

```
                 ┌──────────────┐         ┌──────────────┐
   HTTP clients ─▶  API server  │         │   Worker(s)  │  (scale to N)
                 │   (Gin)      │         │  consumer    │
                 └──────┬───────┘         │  pool        │
                        │                 └──────┬───────┘
            submit/cancel│  lease/ack/promote/reap│
                        ▼                         ▼
                 ┌───────────────────────────────────────┐
                 │  Redis  — ready / delayed / processing │  (priority ZSETs)
                 └───────────────────────────────────────┘
                        ▲  source of truth (jobs/workers/  ▲
                        │   executions)                    │
                 ┌──────┴───────────────────────────────── ┴┐
                 │             PostgreSQL                    │
                 └───────────────────────────────────────────┘
```

Layering follows the **hexagonal / clean architecture** pattern. Dependencies
point inward only:

| Layer | Package | Responsibility |
|-------|---------|----------------|
| Domain | `internal/domain` | Entities, the job state machine, retry policy, and the **ports** (interfaces) — zero external dependencies |
| Application | `internal/app` | Use cases: job lifecycle and worker registry orchestration |
| Infrastructure | `internal/infra` | Adapters implementing the ports: Postgres repositories, the Redis reliable queue, config |
| Transport | `internal/transport/http` | Gin handlers, DTOs, request logging, health probes |
| Runtime | `internal/worker` | The worker consumer pool, maintenance loops, handler registry |

The interfaces live with their *consumer* (the domain), not their implementer,
so the application layer never imports Postgres or Redis. See
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the deep dive.

## What works today

- **Job submission** with JSON payloads
- **Priority queues** (0–9; higher dequeued first, FIFO within a band)
- **Delayed & scheduled jobs** via a delayed set + promoter loop
- **Retries with capped exponential backoff + full jitter**
- **Dead Letter Queue** when retries are exhausted
- **Reliable delivery**: leased jobs sit in a `processing` set; expired leases
  are reaped back to `ready` — so a **crashed worker loses no work**
- **Worker registration, heartbeats, and stale-worker reaping**
- **Job cancellation** and **per-job timeouts**
- **Queue statistics** (`ready` / `delayed` / `processing` depths)
- **Graceful shutdown** of both binaries (HTTP drain; worker job drain)
- **Persistence** of jobs, workers, and an append-only execution history
- **Concurrency-safe migrations** (advisory-locked, embedded, dependency-free)
- **Health/readiness probes** for Kubernetes
- **Structured JSON logging** (zap)
- **Observability**: Prometheus metrics on every service, OpenTelemetry tracing
  (→ Jaeger), and a pre-provisioned Grafana dashboard

## Quick start

```bash
# from the repository root
docker compose -f deploy/docker-compose.yml up --build
```

This starts Postgres, Redis, the API (on `:8080`), and two workers.

### Try it

```bash
# Submit a job
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"echo","payload":{"hello":"world"},"priority":5}' | jq

# A delayed job (runs in 10s)
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"sleep","payload":{"ms":2000},"delaySeconds":10}' | jq

# A job that always fails -> watch it retry then dead-letter
curl -s localhost:8080/v1/jobs -X POST -H 'content-type: application/json' \
  -d '{"type":"fail","maxRetries":3}' | jq

# Inspect
curl -s localhost:8080/v1/jobs/<id> | jq
curl -s 'localhost:8080/v1/jobs?state=dead_letter' | jq
curl -s localhost:8080/v1/queues | jq
curl -s localhost:8080/v1/workers | jq
curl -s localhost:8080/readyz | jq
```

Built-in demo handlers: `echo`, `sleep` (`payload.ms`), `fail` (always), `flaky`
(~50%). Replace them with your own in `internal/worker/handlers.go`.

## API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/v1/jobs` | Submit a job |
| `GET` | `/v1/jobs` | List jobs (`?state=&queue=&limit=&offset=`) |
| `GET` | `/v1/jobs/:id` | Get a job |
| `DELETE` | `/v1/jobs/:id` | Cancel a job |
| `POST` | `/v1/workers/register` | Register a worker |
| `GET` | `/v1/workers` | List workers |
| `GET` | `/v1/queues` | Queue depth statistics |
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe (pings Postgres + Redis) |

## Observability

`docker compose up` also starts a full monitoring stack. Open these in a browser:

| URL | What |
|-----|------|
| http://localhost:3001 | **Grafana** — the *Job Queue Overview* dashboard (workers, throughput, queue depth, job latency p50/p95, HTTP rate). No login required. |
| http://localhost:9090 | **Prometheus** — raw metrics & queries. Try `jobq_jobs_finished_total`. |
| http://localhost:16686 | **Jaeger** — distributed traces. Pick service `api` or `worker` to see request → job-execution spans. |
| http://localhost:8080/metrics | The API's raw Prometheus exposition. |

Each service exposes Prometheus metrics (API on `:8080/metrics`, every worker on
`:9100/metrics`), and Prometheus auto-discovers worker replicas via compose DNS —
so `--scale worker=N` is picked up with no config change. Traces are exported
over OTLP/HTTP to Jaeger; set `OTEL_EXPORTER_OTLP_ENDPOINT=` empty to disable.

## Configuration

All via environment variables (see [.env.example](.env.example)); every value
has a development default. Key ones: `POSTGRES_DSN`, `REDIS_ADDR`,
`WORKER_QUEUES`, `WORKER_CONCURRENCY`, `LEASE_TTL`, `HEARTBEAT_INTERVAL`.

## Development

```bash
make tidy      # resolve dependencies
make test      # unit tests (race detector on)
make vet       # static analysis
make up        # full system via docker compose
make scale N=4 # scale workers to 4
```

Tests cover the pure logic with no external dependencies: the retry/backoff
policy, the job state machine, the Redis score-ordering invariant, and the full
job lifecycle (submit → run → complete, and retry → backoff → dead-letter) via
in-memory fakes of every port.

## Roadmap

Planned subsequent slices, each building on the same architecture:

- **gRPC** worker transport alongside REST
- **Scheduler service**: cron jobs, fair scheduling, dependency scheduling
- **Leader election** (Redis) so maintenance loops run as a singleton
- **Auth & RBAC**: API keys, login, per-route authorization, rate limiting
- **Audit logging** table and middleware
- **React + TypeScript dashboard**
- **Kubernetes manifests + Helm chart**, GitHub Actions CI/CD
- **Load, benchmark, and recovery test suites**

## License

MIT.
