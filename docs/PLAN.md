# Plan

A job queue on PostgreSQL, written in Go, whose delivery guarantees are tested by killing things.

## Guarantees to build and verify

- An accepted job is never lost: it ends as `succeeded` or `dead`, whatever crashes.
- Delivery is **at least once**. A job can run twice.
- Database effects written through `CompleteTx` happen **exactly once**, because the
  effect and the completion commit together and a stale worker is fenced off.
- Effects outside the database can repeat. That is stated, measured, and not hidden.

## Phases

0. Skeleton: schema, migrations, enqueue, CI with a real PostgreSQL.
1. Claim with `FOR UPDATE SKIP LOCKED`, leases, heartbeats, fencing tokens, reaper.
2. Retries with exponential backoff and jitter, dead letters, redrive, delayed jobs,
   priorities, unique keys, `LISTEN/NOTIFY` wake-up.
3. Worker runtime with graceful shutdown, HTTP API, CLI, metrics, Docker.
4. Fault injection: protocol committed first, then the final run, once.
5. Benchmarks: throughput, batch size, latency with and without `NOTIFY`.
6. README, report on GitHub Pages, demo GIF.

## Out of scope

Multi-node PostgreSQL, a web dashboard, client libraries in other languages.
