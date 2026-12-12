# Fault-injection protocol

Written and committed before the final run. The final run happens once and its
result is published whatever it is.

## Setup

- 6 worker processes, 8 jobs at a time each, lease 2 s.
- PostgreSQL 17 in a container, default durability (`fsync` on).
- 50,000 jobs, enqueued while faults are injected:

| Share | Kind | What it does |
|---|---|---|
| 70% | `ledger` | writes its effect in the transaction that completes the job |
| 20% | `ledger-naive` | writes its effect first, completes later (like an outside call) |
| 10% | `flaky` | fails twice, then succeeds |
| 3 jobs | `poison` | exits the worker process; `max_attempts` 3 |

Durations are uniform in 20-200 ms; one job in 500 takes 3 s, longer than the
lease. Healthy jobs get `max_attempts` 30, because every crash uses one.

## Faults

- Every 1.5 s one random worker is either killed with `SIGKILL` (70%) and replaced,
  or frozen with `SIGSTOP` for 4 s, twice the lease, and resumed (30%).
- Every 25 s PostgreSQL is killed with `SIGKILL` and started again.

Faults stop when no job is left in `ready` or `running`.

## Must hold

1. Every accepted job exists and ends `succeeded` or `dead`.
2. Every succeeded `ledger` job has exactly one effect.
3. A `ledger` job that did not succeed has no effect.
4. The dead jobs are exactly the poison jobs.
5. Every succeeded `ledger-naive` job has at least one effect.

## The run only counts if it was hard enough

At least 30 kills, 10 freezes, 3 database restarts, 1 rejected stale result and
1 duplicated `ledger-naive` effect. Otherwise it is reported as inconclusive.
Duplicated naive effects are expected: they are the price of at-least-once
delivery, and they show that the checker can see a duplicate.

## Limits, known in advance

- One machine; no network partitions, disk loss or PostgreSQL failover.
- A worker frozen while its completion transaction is open keeps the row locked
  until it resumes. The test does not target that window on purpose.
