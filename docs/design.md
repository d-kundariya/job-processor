# Design notes

## Goals

1. Never lose an accepted job, even if a worker is killed with `SIGKILL` at any instruction.
2. Never apply a job's side effect twice, even with duplicate submissions and crashes.
3. Make failure handling visible to operators: metrics, alerts, a DLQ with replay.

## Delivery model

Redis Streams consumer groups give **at-least-once** delivery:

* `XREADGROUP ... >` hands a new message to exactly one consumer and records it in the group's
  **pending entries list (PEL)** together with an idle timer and a delivery counter.
* The message leaves the PEL only on `XACK`. A worker that dies before acking leaves it there.
* Every `RECLAIM_INTERVAL`, each worker runs `XPENDING IDLE <visibility>` followed by `XCLAIM <min-idle>`.
  `XCLAIM` re-checks the idle time atomically, so two survivors can't both take the same message
  (`queue/contract_test.go: "reclaim only after min idle ..."` asserts this for both brokers).
* `XCLAIM` increments the delivery counter. It drives the poison-message guard (`MAX_DELIVERIES`).

## Effectively-once side effects

At-least-once delivery means a handler can run more than once for the same logical job:

| Cause | Protection |
|---|---|
| Producer retried the HTTP call (two messages, same key) | Idempotency store: the second message sees `AlreadyDone`, or `InProgress` and requeues |
| Worker crashed **before** the side effect | Lease expires, the job is reclaimed and runs normally |
| Worker crashed **after** the side effect but before `Complete`/`XACK` | The job is reclaimed and the handler runs again, so **the downstream call must accept an idempotency key**. The demo ledger dedupes on `SETNX ledger:entry:<key>` in the same way a payment provider honours `Idempotency-Key`. |
| `Complete` succeeded, `XACK` failed | Redelivery sees `AlreadyDone`, so it acks without re-running |

The idempotency store holds either `lease:<owner>` with a TTL or `done` (with a long TTL):

```
Begin:    GET key == "done"  -> AlreadyDone
          key exists         -> InProgress
          else SET key lease:<owner> PX ttl -> Acquired         (one Lua script, atomic)
Complete: SET key done EX 7d
Release:  if GET key == lease:<owner> then DEL                 (compare-and-delete)
```

## Retries

* `attempt` counts **failed handler runs**. Duplicates, contention and shutdown interruptions do not count.
* Delay = `min(BACKOFF_MAX, BACKOFF_BASE * 2^(attempt-1)) * (1 - jitter*rand)`.
  Jitter prevents a synchronised retry storm after a downstream outage.
* A retry is `XACK + XDEL + ZADD delayed <ready_at>` in one `MULTI`. Any worker can run the promoter
  Lua script (`ZRANGEBYSCORE` → `XADD` → `ZREM`) without risk of double-enqueueing.
* Exhausted or permanent failures are written to the DLQ (`HASH id → entry` + `ZSET by failed_at`),
  which supports O(1) replay by id.

## Shutdown

`SIGTERM` stops the fetch, reclaim and promote loops, then waits `SHUTDOWN_GRACE` for in-flight jobs.
Anything still running after that has its context cancelled and is requeued with delay 0 and the
**same** attempt number, so a deploy never pushes a job toward the DLQ.

## Failure-mode matrix

| Failure | Detected by | Outcome |
|---|---|---|
| Worker SIGKILL / OOM / node loss | PEL idle > visibility timeout | Reclaimed by a live worker |
| Handler hangs | `JOB_TIMEOUT` context | Counted as a failed attempt, retried |
| Handler panics | `recover()` | Counted as a failed attempt, retried |
| Message crashes every worker | delivery count > `MAX_DELIVERIES` | DLQ |
| Bad payload / business rule | `job.Permanent` | DLQ, no retries |
| Redis unavailable | errors on broker ops | `broker_errors_total{op}`, fetch loop backs off, message stays pending |
| Undecodable message | JSON decode error | Dropped (acked) so it can't block the group |

## Scaling

* Horizontal: add worker processes. Redis spreads messages across consumers in the group.
* Vertical: `WORKER_CONCURRENCY` per process.
* One stream bounds throughput at roughly what one Redis primary can serve (tens of thousands of jobs/s).
  Beyond that, shard by job type or key into several streams, or move to Kafka partitions
  behind the same `Broker` interface.

## Future work

* Lease heartbeat (`XCLAIM ... JUSTID` + `PEXPIRE`) for jobs longer than `JOB_TIMEOUT`.
* Per-type concurrency limits and rate limits.
* OpenTelemetry tracing across API → worker → downstream.
* Stream trimming policy (`XTRIM MINID`) for long-running deployments.
