# Fault-Tolerant Event-Driven Job Processor

A Go job-processing service on **Redis Streams** that keeps working when workers crash. It has idempotent consumers, retries with exponential back-off and jitter, a dead-letter queue (DLQ) with replay, and **Prometheus** metrics. The test suite **kills a worker in the middle of a job** and checks that no job is lost and no side effect happens twice.

[![ci](https://github.com/d-kundariya/job-processor/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.22+-00ADD8) ![Redis](https://img.shields.io/badge/Redis-Streams-DC382D) ![Prometheus](https://img.shields.io/badge/metrics-Prometheus-E6522C)

---

## Highlights

| Concern | How it is handled |
|---|---|
| **Worker crash mid-job** | Messages stay in the consumer group's pending list until acked. Other workers `XCLAIM` messages that have been idle longer than `VISIBILITY_TIMEOUT`. |
| **Duplicate processing** | A lease-based idempotency store (`SET NX PX` + Lua) per `idempotency_key`, plus an idempotency key passed to the downstream call. Together these give *effectively-once* side effects on top of at-least-once delivery. |
| **Transient failures** | Exponential back-off with jitter (`1s, 2s, 4s… cap 5m`). Retries wait in a Redis ZSET and are promoted atomically by a Lua script, so no worker sleeps while holding a job. |
| **Permanent failures** | `job.Permanent(err)` skips retries and goes straight to the DLQ. |
| **Poison messages / crash loops** | A message delivered more than `MAX_DELIVERIES` times goes to the DLQ instead of taking down the fleet forever. |
| **Panics, hung handlers** | `recover()` per job, plus a `context.WithTimeout` deadline for each handler. |
| **Deploys (SIGTERM)** | Graceful drain. Jobs still running after the grace period are requeued **without** using up an attempt. |
| **Observability** | Prometheus counters, histograms and gauges, alert rules, Grafana, and structured JSON logs (`slog`). |

## Architecture

```mermaid
flowchart LR
    P[Producer] -->|POST /v1/jobs<br/>Idempotency-Key| API[API service]
    API -->|XADD| S[(Redis Stream<br/>jobs)]
    S -->|XREADGROUP| W1[Worker 1]
    S -->|XREADGROUP| W2[Worker N]
    W1 -. crash: no XACK .-> PEL[(Pending entries list)]
    PEL -->|XCLAIM after<br/>visibility timeout| W2
    W2 -->|SET NX PX lease| I[(Idempotency keys)]
    W2 -->|handler + idempotency key| D[Downstream<br/>e.g. payments ledger]
    W2 -->|fail: ZADD ready_at| Z[(Delayed retries ZSET)]
    Z -->|Lua promote| S
    W2 -->|exhausted / permanent| DLQ[(Dead-letter queue)]
    DLQ -->|POST /v1/dlq/:id/replay| S
    W1 & W2 & API -->|/metrics| PR[Prometheus] --> G[Grafana]
```

### Job lifecycle (worker)

```
dequeue / reclaim
   │
   ├─ delivery_count > MAX_DELIVERIES ───────────────► DLQ  (poison / crash loop)
   │
   ├─ idempotency.Begin(key, lease)
   │     ├─ AlreadyDone ─────────────────────────────► ACK  (duplicate)
   │     └─ InProgress  ─────────────────────────────► requeue after CONTENDED_DELAY
   │
   ├─ run handler (timeout, panic recovery)
   │     ├─ ok ──► idempotency.Complete ──► ACK ──► status=succeeded
   │     ├─ shutdown interrupted ──► release lease ──► requeue (attempt not counted)
   │     └─ error ──► release lease, attempt++
   │            ├─ permanent or attempt >= max ─────► DLQ
   │            └─ else ──► delayed retry (back-off + jitter)
```

### Why the timing invariants matter

```
JOB_TIMEOUT  <=  LEASE_TTL  <  VISIBILITY_TIMEOUT
```

* A handler is always cancelled **before** its idempotency lease runs out, so a live worker never loses ownership in the middle of a run.
* A message is reclaimed only **after** the dead owner's lease has expired, so the new owner can acquire it straight away.

`worker.Config.Validate()` refuses to start if these are violated.

## Quick start

### Option A: everything in Docker (recommended)

```bash
docker compose up --build -d          # redis, api, worker-1, worker-2, prometheus, grafana
curl -s localhost:8080/healthz && echo "api up"

# enqueue a job
curl -s -XPOST localhost:8080/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: order-1001' \
  -d '{"type":"payment.capture","payload":{"amount":4999}}'

# check its status
curl -s localhost:8080/v1/jobs/<id>

# load test: 300 payments, 20% transient failures, 30 duplicate requests
docker compose run --rm --no-deps --entrypoint /usr/local/bin/loadgen api \
  -api http://api:8080 -n 300 -dupes 30 -fail-rate 0.2

# chaos: SIGKILL worker-1 mid-batch, verify no loss and no double charge
./scripts/chaos.sh
```

| UI | URL |
|---|---|
| API | http://localhost:8080 |
| Worker metrics | http://localhost:9102/metrics, http://localhost:9103/metrics |
| Prometheus | http://localhost:9090 (try `sum by (outcome) (rate(jobs_processed_total[1m]))`) |
| Grafana | http://localhost:3000 (Prometheus data source is pre-provisioned) |

### Option B: run locally with Go

Prerequisites: Go 1.22+ and Redis 7 (`make run-redis` starts one in Docker).

```bash
make run-redis                                     # or your own redis-server
make run-api                                       # terminal 1  (:8080)
WORKER_ID=w1 METRICS_ADDR=:9102 make run-worker    # terminal 2
WORKER_ID=w2 METRICS_ADDR=:9103 make run-worker    # terminal 3
make loadgen                                       # terminal 4
```

## Tests

```bash
make test               # unit tests, no external deps (in-memory broker)
make test-race          # same, with the race detector
make test-integration   # needs Redis: broker contract tests + a real SIGKILL test
make lint
```

What is covered:

| Test | Scenario |
|---|---|
| `worker/crash_test.go` `TestWorkerKilledBeforeSideEffect_…` | Worker A takes a payment and dies mid-job. Worker B reclaims it after the visibility timeout. The ledger has exactly **one** charge. |
| `worker/crash_test.go` `TestWorkerKilledAfterSideEffectBeforeAck_NoDoubleCharge` | A moves the money and then dies before acking. B re-runs the job, the downstream idempotency key dedupes it, and there is still **one** charge. |
| `worker/crash_test.go` `TestCrashLoopingMessageEndsInDLQ` | A message that kills every worker that touches it ends up in the DLQ after `MAX_DELIVERIES`. |
| `test/integration/sigkill_test.go` | Builds the real `worker` binary, starts 2 processes against real Redis, runs 40 jobs, and **`SIGKILL`s one process mid-batch**. All 40 payments are applied exactly once and the sum matches. |
| `worker/worker_test.go` | Success, retry then success, back-off promotion, retries used up → DLQ, permanent error, unknown type, panic recovery, handler timeout, 5 duplicate requests → 1 charge, graceful drain, grace period exceeded → requeue without using an attempt, DLQ replay, config invariants |
| `queue/contract_test.go` | One behavioural contract run against **both** the in-memory and Redis brokers (reclaim semantics, no double-claim, delayed retry, DLQ, replay) |
| `api/server_test.go` | HTTP validation, `Idempotency-Key` header, 404s, DLQ list and replay, `/metrics` |

Sample output of the real SIGKILL test:

```
sigkill_test.go: SIGKILLed victim worker
sigkill_test.go: all 40 jobs done 4.5s after kill; survivor reclaimed 4 in-flight job(s) from the victim
--- PASS: TestSIGKILLWorkerMidBatch_AllJobsCompleteExactlyOnce
```

## HTTP API

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/jobs` | Enqueue `{"type","payload","idempotency_key"?,"max_attempts"?}`. The `Idempotency-Key` header takes precedence. Returns `202`. |
| `GET` | `/v1/jobs/{id}` | Job status: `queued, processing, retrying, succeeded, dead` |
| `GET` | `/v1/dlq?limit=100` | Dead-lettered jobs with their reason, newest first |
| `POST` | `/v1/dlq/{id}/replay` | Move a dead job back to the queue (attempts reset) |
| `GET` | `/v1/stats` | Queue depths and demo ledger totals |
| `GET` | `/metrics`, `/healthz` | Prometheus and liveness |

Built-in demo job types (`internal/worker/handlers.go`):

* `payment.capture` `{amount, sleep_ms, fail_rate}`: writes to an idempotent ledger (the "downstream system").
* `email.send` `{to, fail_rate}`
* `demo` `{sleep_ms, fail_times, permanent, panic}`: triggers each failure mode on demand.

To add a job type, register a `worker.Handler` in the `Registry`. Return `job.Permanent(err)` for errors that should not be retried. Pass `j.IdempotencyKey` to any external API you call.

## Metrics

| Metric | Type | Labels |
|---|---|---|
| `jobs_enqueued_total` | counter | `type` |
| `jobs_processed_total` | counter | `type`, `outcome` = `success, retry, dead, duplicate, contended, interrupted` |
| `job_duration_seconds` | histogram | `type`, `outcome` |
| `jobs_in_flight` | gauge | |
| `jobs_reclaimed_total` | counter | jobs taken over from dead or stuck workers |
| `jobs_retry_promoted_total` | counter | |
| `queue_depth` | gauge | `state` = `ready, pending, delayed, dead` |
| `dlq_replayed_total` | counter | |
| `broker_errors_total` | counter | `op` |

Alert rules in `deploy/alerts.yml`: DLQ growing, retry rate above 25%, ready backlog, workers being reclaimed.

## Configuration (env vars)

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `KEY_PREFIX` | `jp:` | Namespace for all keys |
| `CONSUMER_GROUP` | `workers` | Redis consumer group |
| `WORKER_ID` | `hostname-pid` | Consumer name (must be unique per process) |
| `WORKER_CONCURRENCY` | `8` | Jobs run in parallel per process |
| `MAX_ATTEMPTS` | `5` | Failed attempts before DLQ (a job can override this with `max_attempts`) |
| `MAX_DELIVERIES` | `10` | Poison-message guard |
| `JOB_TIMEOUT` | `30s` | Handler deadline |
| `LEASE_TTL` | `35s` | Idempotency lease (must be ≥ `JOB_TIMEOUT`) |
| `VISIBILITY_TIMEOUT` | `60s` | Idle time before reclaim (must be > `LEASE_TTL`) |
| `BACKOFF_BASE` / `BACKOFF_MAX` | `1s` / `5m` | Retry back-off |
| `SHUTDOWN_GRACE` | `20s` | Drain time on SIGTERM |
| `HTTP_ADDR` (api) / `METRICS_ADDR` (worker) | `:8080` / `:9102` | Listen addresses |

## Project layout

```
cmd/
  api/            HTTP producer and operator API
  worker/         consumer process
  loadgen/        load and duplicate generator
internal/
  job/            Job model, statuses, Permanent errors
  queue/          Broker interface, Redis Streams and in-memory implementations
  store/          idempotency leases, job status, demo ledger (Redis and memory)
  worker/         pool, back-off, handlers  ← core logic + crash tests
  api/            HTTP handlers
  metrics/        Prometheus collectors
  config/, platform/
test/integration/ real-process SIGKILL test (build tag: integration)
deploy/           prometheus.yml, alerts.yml, grafana datasource
scripts/chaos.sh  docker-compose chaos demo
docs/design.md    design notes and trade-offs
```

## Design decisions and trade-offs

See [docs/design.md](docs/design.md). In short:

* **Redis Streams instead of Kafka or RabbitMQ.** Consumer groups, a pending-entries list and `XCLAIM` give the semantics needed with one lightweight dependency. The `Broker` interface keeps a swap to Kafka or SQS local to one package.
* **At-least-once + idempotency instead of "exactly-once" claims.** A crash between a side effect and its ack can never be fully prevented, so correctness comes from idempotent consumers plus idempotency keys on downstream calls.
* **A delayed ZSET instead of sleeping in the worker.** A retrying job holds no worker slot and survives worker restarts.
* **No lease heartbeat (yet).** Jobs are bounded by `JOB_TIMEOUT`, which is simpler and safe given the invariants. Long-running jobs would need lease renewal. This is listed under future work.

## Push to GitHub

```bash
# 1. Replace the placeholder module path with your GitHub username
#    (Linux shown; on macOS use: sed -i '' ...)
grep -rl 'github.com/d-kundariya/job-processor' . | xargs sed -i 's#github.com/d-kundariya/job-processor#github.com/<you>/job-processor#g'

# 2. Commit and push
git init && git add . && git commit -m "Fault-tolerant event-driven job processor"
git branch -M main
git remote add origin https://github.com/<you>/job-processor.git
git push -u origin main
```

CI (`.github/workflows/ci.yml`) runs lint, the race-enabled unit tests, the Redis + SIGKILL integration test and a Docker build on every push.

## License

MIT
