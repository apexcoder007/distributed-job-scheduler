# Distributed Job Scheduler

A Go job scheduler with a PostgreSQL source of truth, an HTTP API, and optional Kafka dispatch. Any number of scheduler replicas can share the same database and Kafka consumer group.

This is a runnable foundation and learning project, not a fully hardened managed queue. Read [Design and tradeoffs](#design-and-tradeoffs) before using it for critical workloads.

## Architecture

```text
Clients --HTTP--> API replicas ----persist----> PostgreSQL (source of truth)
                        |                             ^
                 best-effort notify                  | lease/claim
                        v                            |
                      Kafka ----job ID events----> Worker replicas
                                                      |
                                                      v
                                              Registered handlers
```

The API, Kafka producer/consumer, and workers run in one service process in this starter. Scale replicas together, or split roles for resource isolation. Kafka carries job IDs as wake-up events; the full payload and status stay in PostgreSQL.

### Job lifecycle

```text
scheduled -> running -> succeeded
                    -> scheduled (retry with backoff)
                    -> failed (attempt limit reached)
scheduled/running -> cancelled
```

1. `POST /v1/jobs` persists a job before returning `202 Accepted`.
2. For an immediately due job, the API sends its ID to Kafka as a best-effort wake-up. A Kafka outage does not undo the accepted PostgreSQL write.
3. A worker claims an eligible job in one SQL statement. `FOR UPDATE SKIP LOCKED` lets competing workers skip rows already claimed by another transaction.
4. The claim increments `attempts` and records a unique lease token and expiry. The worker renews the lease while the handler runs.
5. The handler runs outside the database transaction. Completion, retry, and failure updates are conditional on the lease token, so a stale worker cannot overwrite a newer attempt.
6. Workers also poll PostgreSQL. This path picks up delayed jobs, retries, missed Kafka notifications, and expired leases after crashes.

> **Delivery guarantee:** at least once. A process can finish a side effect and crash before saving success, so a retry may repeat that side effect. Handlers should be idempotent (for example, use the job ID as a deduplication key in the downstream system). Exactly-once external side effects are not promised.

## Technology choices

- **Go:** simple deployment, strong standard library for HTTP and concurrency, and a good fit for a service that coordinates I/O. C++ can also work, but it would add implementation complexity here without removing the database or network bottlenecks.
- **PostgreSQL:** durable job state, transactions, row-level locking, indexes, and a familiar operational footprint. `SKIP LOCKED` is specifically useful for queue-like consumers, but its view is intentionally inconsistent and it is not a general-purpose query pattern. See the [PostgreSQL locking clause documentation](https://www.postgresql.org/docs/current/sql-select.html).
- **Kafka (optional dispatch):** a small keyed event carries only the job ID. It reduces dispatch delay and separates producers from workers. Kafka does not own job state, retries, or lease validity. The consumer group commits an event after its claim/execute path; duplicate events are safe because the database claim is conditional.
- **Polling fallback:** workers poll PostgreSQL every 250 ms without Kafka, or every 2 seconds with Kafka enabled. Polling recovers missed notifications and scheduled/retry work. Kafka mode therefore trades a broker dependency and producer overhead for faster dispatch in the measured workload.
- **Leases rather than permanent ownership:** a lease lets another worker recover after a crash. Lease duration must exceed expected heartbeat delays; handlers should respect cancellation and deadlines.
- **JSON payloads:** flexible and easy to inspect. Add explicit schema/version fields to job payloads before evolving long-lived job formats.

## Requirements

- Docker with Docker Compose (quick start), or Go 1.25+ and PostgreSQL 15+ (manual run).
- For API access: `curl`.

## Run locally with Docker Compose

From the project directory:

```sh
docker compose up --build
```

The API, PostgreSQL, and single-node Kafka become available at `localhost:8080`, `localhost:5432`, and `localhost:9092`. Compose creates the `scheduler-jobs` topic with 12 partitions and applies the schema on startup. This local Kafka broker has one replica and is for development only. Compose uses development credentials; do not reuse them in a deployed environment.

Submit a sample log job:

```sh
curl -i http://localhost:8080/v1/jobs \
  -H 'content-type: application/json' \
  -d '{"id":"hello-1","type":"log","payload":{"message":"hello"},"max_attempts":3}'
```

Check its state:

```sh
curl http://localhost:8080/v1/jobs/hello-1
```

The built-in `log` handler writes the payload to the service log. Stop with `Ctrl-C`; use `docker compose down` to stop containers. `docker compose down -v` also deletes the local database volume and all submitted jobs.

### Run the Go service directly

Start PostgreSQL separately, then set its connection string and run:

```sh
export DATABASE_URL='postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable'
go run ./cmd/schedulerd
```

Configuration:

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection string |
| `HTTP_ADDR` | `:8080` | API listen address |
| `WORKER_CONCURRENCY` | `4` | Concurrent handlers per process |
| `WORKER_POLL_INTERVAL` | `250ms` without Kafka; `2s` with Kafka | PostgreSQL fallback polling interval |
| `AUTO_MIGRATE` | `true` | Apply the embedded initial schema at startup |
| `KAFKA_BROKERS` | unset | Comma-separated Kafka brokers; unset disables Kafka dispatch |
| `KAFKA_TOPIC` | `scheduler-jobs` | Job ID notification topic |
| `KAFKA_GROUP_ID` | `scheduler-workers` | Consumer group shared by scheduler replicas |

For production, run schema changes as a controlled release step and set `AUTO_MIGRATE=false`. The migration is idempotent, but concurrent migration ownership belongs in deployment tooling.

## HTTP API

### Submit

`POST /v1/jobs` (maximum request size 1 MiB):

```json
{
  "id": "invoice-2026-0001",
  "type": "log",
  "queue": "default",
  "payload": {"invoice_id": "0001"},
  "run_at": "2026-12-18T10:00:00Z",
  "priority": 0,
  "max_attempts": 5
}
```

`id` and `type` are required. `queue` defaults to `default`, `run_at` to now, and `max_attempts` to 5. Reusing an ID returns `409 Conflict`. A job type must have a corresponding handler registered in every worker that can claim it.

### Inspect and cancel

- `GET /v1/jobs/{id}` returns the persisted job and its current state.
- `DELETE /v1/jobs/{id}` marks a scheduled or running job cancelled. Missing IDs return `404`; cancelling a terminal job is an idempotent no-op.
- `GET /healthz` checks database connectivity and returns `204` when healthy.

Cancellation is cooperative: it invalidates the lease, so the worker notices on its next heartbeat and cancels its handler context. A handler that ignores context cancellation may continue running, although it can no longer commit the old lease's result.

## Registering job handlers

Handlers are registered in `cmd/schedulerd/main.go` using `scheduler.Handler`, a function accepting a context and JSON bytes. Add a handler there and redeploy workers that support the job type. The starter includes `log` and `noop`; it deliberately has no arbitrary shell or code execution mechanism.

Handlers should:

- Honor context cancellation and impose timeouts on downstream calls.
- Be safe to run more than once, or use an application-level idempotency key.
- Return errors for retryable failures. Permanent errors currently consume the same retry budget; typed retry policies are a useful next addition.
- Avoid long CPU work on the API process; run API and workers separately if resource isolation is needed.

## Design and tradeoffs

| Decision | Benefit | Cost / limitation |
|---|---|---|
| PostgreSQL is authoritative | Durable state and straightforward recovery | Database throughput and availability bound the system |
| Kafka carries only dispatch IDs | Fast wake-ups, producer/worker decoupling, and database recovery remain intact | Extra broker to operate; notification and database writes are not atomic, so polling remains necessary |
| Claim with `SKIP LOCKED` | Multiple workers can compete without a separate coordinator | Hot queues and index churn need measurement; Kafka notification order means priority is best-effort in Kafka mode |
| One job per claim | Simple lease ownership and failure isolation | More database round trips than batch claiming |
| At-least-once | Recoverable after crashes | Duplicate handler execution is possible |
| Exponential retry plus jitter | Reduces synchronized retry storms | No per-error policy or dead-letter storage yet; terminal `failed` rows are the failure record |
| JSON payload and simple HTTP | Easy local use and inspection | No auth, tenant isolation, request idempotency key separate from job ID, or payload schema registry |
| Kafka plus PostgreSQL polling | Low dispatch delay with a recovery path | Kafka mode adds producer latency and infrastructure; polling may win for small workloads |

The Go service uses [`kafka-go`](https://github.com/segmentio/kafka-go) to publish and consume messages. Kafka producer idempotence and consumer offset behavior do not make external handler side effects exactly once; PostgreSQL lease tokens and idempotent handlers remain necessary. See the [Kafka delivery semantics documentation](https://kafka.apache.org/42/design/design/) and [kafka-go reader commit guidance](https://github.com/segmentio/kafka-go/blob/main/reader.go).

## Tests

Unit/API validation checks:

```sh
go test ./...
```

The PostgreSQL end-to-end test is enabled when `TEST_DATABASE_URL` is set. It migrates the schema, submits through the HTTP API, runs a worker, verifies retry and completion, and reads status back through the API:

```sh
docker compose up -d postgres
TEST_DATABASE_URL='postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable' go test ./...
```

The database test skips automatically when the variable is absent.

## Benchmarking

The repository includes a workload driver that creates unique `noop` jobs, submits concurrently, polls each accepted job to a terminal state, and emits JSON:

```sh
go run ./cmd/bench -jobs=1000 -concurrency=32
```

The numbers below are a local development comparison, not a production capacity claim. Setup: Apple Silicon Mac (arm64, macOS 27.3), Docker Desktop VM configured with 8 CPUs and 8 GiB RAM; PostgreSQL 17, Kafka 4.4 single broker, one scheduler process with four workers, 12 Kafka partitions; 1,000 empty-payload `noop` jobs, 32 concurrent HTTP clients; three measured runs per mode. Kafka consumer group was warmed with a separate 100-job run. The benchmark client ran on the host. Rows show the median across three runs; rates include ranges to show run-to-run variation. All six measured runs accepted and completed all jobs with zero failures.

| Dispatch mode | Submit jobs/s (range) | Submit p95 | Completion jobs/s (range) | Enqueue-to-success p50 / p95 (median of runs) |
|---|---:|---:|---:|---:|
| PostgreSQL polling only | 7,262 (5,223–7,500) | 8.2 ms | 1,909 (1,331–1,923) | 385 / 407 ms |
| Kafka notification + PostgreSQL fallback | 3,127 (3,043–3,698) | 14.5 ms | 1,626 (1,359–1,756) | 278 / 346 ms |

In this small local workload, Kafka dispatch lowered median observed completion latency while reducing submit throughput due to the extra publish step. The benchmark polls status every 100 ms, so enqueue-to-success includes up to one polling interval of observation delay. A single local broker and tiny no-op handlers do not predict production performance; larger workloads, broker replication, realistic handlers, and repeated longer runs are needed for capacity planning.

To compare modes, start Compose normally for Kafka, and run the benchmark. For polling-only mode, recreate only the scheduler with the broker variable empty:

```sh
KAFKA_BROKERS= docker compose up -d --force-recreate scheduler
go run ./cmd/bench -jobs=1000 -concurrency=32
docker compose up -d --force-recreate scheduler
```

For production benchmarks, also record database CPU/IO, queue age, retry rate, and worker utilization; test longer steady-state loads, bursts, realistic payloads, retries, delayed work, and worker/broker failures.

## Current production gaps

Before exposing this service to untrusted clients or critical workloads, add authentication/authorization, Kafka TLS/SASL and ACL configuration, rate limits and tenant quotas, structured metrics and tracing, a proper migration runner, graceful worker drain, configurable handler registry, poison payload controls, retention/archival, backup and restore procedures, and operational alerts. The local Kafka broker is single-node and replication factor one. The starter uses a single PostgreSQL database and is not multi-region or highly available by itself.
