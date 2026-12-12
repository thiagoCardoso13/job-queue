# job-queue

[![CI](https://github.com/thiagoCardoso13/job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/thiagoCardoso13/job-queue/actions/workflows/ci.yml)

A job queue on PostgreSQL, written in Go, whose delivery guarantees are tested by
killing workers and the database. **[Fault-injection report](https://thiagocardoso13.github.io/job-queue/)**

![Replay of the final run](docs/demo.gif)

## Result of the final run

50,003 jobs, 56 workers killed, 34 frozen past their lease, PostgreSQL killed 5
times, 233 stale results rejected:

- **0** accepted jobs lost, **0** left unfinished.
- **0** duplicated or missing effects for jobs that commit with their completion.
- **189** jobs with effects *outside* that transaction ran them more than once.
  Delivery is at least once, and handlers that call the outside world must be
  idempotent.

The [protocol](docs/PROTOCOL.md) was committed before the run, which happened
once ([raw result](docs/final_run.json)). The checker was first shown to fail on
a [deliberately broken build](docs/MUTATIONS.md).

## How it works

```mermaid
stateDiagram-v2
    [*] --> ready: enqueue
    ready --> running: claim (SKIP LOCKED, lease, token)
    running --> succeeded: complete
    running --> ready: fail, lease expired, or shutdown
    running --> dead: out of attempts or permanent error
    dead --> ready: redrive
```

- **Claiming** uses `FOR UPDATE SKIP LOCKED`: workers never wait on each other.
- **Leases** are extended by heartbeats. A crashed worker's jobs return when the
  lease expires. Each claim gets a new **fencing token**, so a slow worker cannot
  fail, release or extend a job that now belongs to another.
- **`CompleteTx`** commits a handler's database writes with the completion.
- **Transactional enqueue**: a job can be added in the same transaction as the
  data it is about.
- Retries with exponential backoff and jitter, dead letters and redrive,
  priorities, delayed jobs, unique keys, `LISTEN/NOTIFY` wake-up, graceful
  shutdown that hands unfinished jobs back.

```go
err := q.CompleteTx(ctx, job, func(tx pgx.Tx) error {
    _, err := tx.Exec(ctx, `INSERT INTO invoices (order_id) VALUES ($1)`, orderID)
    return err // ErrLeaseLost or an error rolls everything back
})
```

## Run it

```bash
docker compose up -d --build
curl -X POST localhost:8090/jobs -d '{"queue":"default","kind":"ledger"}'
curl localhost:8090/stats
```

| Route | |
|---|---|
| `POST /jobs` | enqueue (`delay_ms`, `priority`, `max_attempts`, `unique_key`) |
| `GET /jobs/{id}` | one job |
| `GET /queues/{queue}/dead` | dead letters |
| `POST /jobs/{id}/redrive` | try a dead job again |
| `GET /stats`, `GET /metrics` | counts, Prometheus gauges |

Set `API_TOKEN` to require a bearer token.

## Speed

Up to about 19,000 empty jobs per second with 4 workers, and an idle worker picks
a job up in 3.9 ms (p50) with `NOTIFY` against 561 ms with one-second polling, on
a laptop. [Method and numbers](docs/BENCHMARKS.md).

## Tests

```bash
TEST_DATABASE_URL=postgres://jobq:jobq@localhost:5432/jobq go test -race ./...
go build -o bin/jobq ./cmd/jobq
# drops the jobs table of DATABASE_URL
go run ./cmd/chaos -db-container <postgres container>
```

## Limits

One machine: no network partitions, disk loss or PostgreSQL failover. A worker
frozen inside its completion transaction keeps the row locked until it resumes
(`idle_in_transaction_session_timeout` would bound that). Finished jobs are never
deleted, so a long-running install needs a retention job. Queue statistics count
rows on every call.
