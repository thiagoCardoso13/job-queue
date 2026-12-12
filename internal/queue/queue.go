// Package queue is a job queue stored in PostgreSQL.
//
// Delivery is at least once. A worker owns a job only for the duration of a
// lease, identified by a fencing token that changes on every claim, so a worker
// that lost its lease cannot change the job any more.
package queue

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Channel is the LISTEN/NOTIFY channel; the payload is the queue name.
const Channel = "jobq_ready"

var (
	// ErrLeaseLost means the job was reclaimed or finished by someone else.
	ErrLeaseLost = errors.New("queue: lease lost")
	// ErrNotFound means there is no such job in the expected state.
	ErrNotFound = errors.New("queue: job not found")
)

// DB is satisfied by a pool and by a transaction, so a job can be enqueued in
// the same transaction as the business write that requires it.
type DB interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Job is one row of the queue.
type Job struct {
	ID          int64           `json:"id"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	State       string          `json:"state"`
	Priority    int16           `json:"priority"`
	RunAt       time.Time       `json:"run_at"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"max_attempts"`
	LeaseToken  int64           `json:"-"`
	LastError   *string         `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
}

const columns = `id, queue, kind, payload, state, priority, run_at, attempt,
	max_attempts, lease_token, last_error, created_at, finished_at`

func scan(row pgx.CollectableRow) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.State, &j.Priority, &j.RunAt,
		&j.Attempt, &j.MaxAttempts, &j.LeaseToken, &j.LastError, &j.CreatedAt, &j.FinishedAt)
	return j, err
}

// Backoff is the delay policy between attempts.
type Backoff struct {
	Base, Max time.Duration
}

// Delay doubles with each attempt up to Max, then picks a random value in the
// upper half so that jobs that failed together do not retry together.
func (b Backoff) Delay(attempt int) time.Duration {
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	d = min(d, b.Max)
	if d < 2 {
		return d
	}
	return d/2 + rand.N(d/2+1)
}

// Queue operates on the jobs table.
type Queue struct {
	Pool    *pgxpool.Pool
	Backoff Backoff
}

// New returns a queue with the default backoff (1s doubling to 1h).
func New(pool *pgxpool.Pool) *Queue {
	return &Queue{Pool: pool, Backoff: Backoff{Base: time.Second, Max: time.Hour}}
}

// Migrate creates the schema. It is safe to run from several processes at once.
func (q *Queue) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, q.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('jobq_migrate'))`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

// Params describes a new job.
type Params struct {
	Queue       string
	Kind        string
	Payload     any
	Priority    int16
	Delay       time.Duration
	MaxAttempts int // 0 means 5
	// UniqueKey, when set, makes Enqueue a no-op while a job with the same key
	// is ready or running in the queue.
	UniqueKey string
}

// Enqueue inserts a job. created is false when UniqueKey matched a live job, in
// which case the id of that job is returned.
func (q *Queue) Enqueue(ctx context.Context, db DB, p Params) (id int64, created bool, err error) {
	if p.Queue == "" || p.Kind == "" {
		return 0, false, errors.New("queue: queue and kind are required")
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 5
	}
	payload := []byte("{}")
	if p.Payload != nil {
		if payload, err = json.Marshal(p.Payload); err != nil {
			return 0, false, fmt.Errorf("queue: payload: %w", err)
		}
	}
	// The live job can finish between the insert and the lookup, so retry.
	for range 3 {
		err = db.QueryRow(ctx, `
			WITH ins AS (
				INSERT INTO jobs (queue, kind, payload, priority, run_at, max_attempts, unique_key)
				VALUES ($1, $2, $3, $4, now() + $5::interval, $6, NULLIF($7, ''))
				ON CONFLICT (queue, unique_key)
					WHERE unique_key IS NOT NULL AND state IN ('ready', 'running')
					DO NOTHING
				RETURNING id
			), wake AS (
				SELECT pg_notify($8, $1) FROM ins
			)
			SELECT ins.id FROM ins, wake`,
			p.Queue, p.Kind, payload, p.Priority, p.Delay, p.MaxAttempts, p.UniqueKey, Channel).Scan(&id)
		if err == nil {
			return id, true, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, false, err
		}
		err = db.QueryRow(ctx, `SELECT id FROM jobs
			WHERE queue = $1 AND unique_key = $2 AND state IN ('ready', 'running')`,
			p.Queue, p.UniqueKey).Scan(&id)
		if err == nil {
			return id, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, false, err
		}
	}
	return 0, false, errors.New("queue: unique key kept changing, try again")
}

// Claim leases up to n due jobs, highest priority first. Rows locked by other
// claimers are skipped, so concurrent workers never wait on each other.
func (q *Queue) Claim(ctx context.Context, name, worker string, n int, lease time.Duration) ([]Job, error) {
	rows, err := q.Pool.Query(ctx, `
		WITH picked AS (
			SELECT id FROM jobs
			WHERE queue = $1 AND state = 'ready' AND run_at <= now()
			ORDER BY priority DESC, run_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE jobs SET state = 'running', attempt = attempt + 1, lease_token = lease_token + 1,
			lease_expires_at = now() + $3::interval, worker_id = $4
		WHERE id IN (SELECT id FROM picked)
		RETURNING `+columns, name, n, lease, worker)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

// owned runs an update that applies only while the caller still holds the lease.
func owned(ctx context.Context, db DB, j Job, set string, args ...any) error {
	tag, err := db.Exec(ctx, `UPDATE jobs SET `+set+`
		WHERE id = $1 AND lease_token = $2 AND state = 'running'`,
		append([]any{j.ID, j.LeaseToken}, args...)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Heartbeat extends the lease.
func (q *Queue) Heartbeat(ctx context.Context, j Job, lease time.Duration) error {
	return owned(ctx, q.Pool, j, `lease_expires_at = now() + $3::interval`, lease)
}

// Complete marks the job as succeeded. Pass a transaction to commit it together
// with the job's database effects, and roll back if it returns ErrLeaseLost.
func (q *Queue) Complete(ctx context.Context, db DB, j Job) error {
	return owned(ctx, db, j, `state = 'succeeded', finished_at = now(), lease_expires_at = NULL`)
}

// Fail records an error and schedules a retry, or buries the job when it has no
// attempts left or the error is permanent.
func (q *Queue) Fail(ctx context.Context, j Job, cause error, permanent bool) error {
	dead := permanent || j.Attempt >= j.MaxAttempts
	return owned(ctx, q.Pool, j, `
		state = CASE WHEN $3 THEN 'dead' ELSE 'ready' END,
		run_at = CASE WHEN $3 THEN run_at ELSE now() + $4::interval END,
		finished_at = CASE WHEN $3 THEN now() END,
		lease_expires_at = NULL, last_error = $5`,
		dead, q.Backoff.Delay(j.Attempt), cause.Error())
}

// Release hands a job back without using up an attempt, for clean shutdowns.
func (q *Queue) Release(ctx context.Context, j Job) error {
	return owned(ctx, q.Pool, j, `state = 'ready', attempt = attempt - 1, lease_expires_at = NULL`)
}

// Reap returns jobs with expired leases to the queue, or buries them when they
// are out of attempts, which is how a job that kills its worker ends up dead.
func (q *Queue) Reap(ctx context.Context) (int64, error) {
	tag, err := q.Pool.Exec(ctx, `
		WITH expired AS (
			SELECT id FROM jobs
			WHERE state = 'running' AND lease_expires_at < now()
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET
			state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'ready' END,
			finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
			lease_expires_at = NULL, last_error = 'lease expired'
		WHERE id IN (SELECT id FROM expired)`)
	return tag.RowsAffected(), err
}

// Get returns one job.
func (q *Queue) Get(ctx context.Context, id int64) (Job, error) {
	rows, err := q.Pool.Query(ctx, `SELECT `+columns+` FROM jobs WHERE id = $1`, id)
	if err != nil {
		return Job{}, err
	}
	j, err := pgx.CollectExactlyOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

// Dead lists dead jobs of a queue, newest first.
func (q *Queue) Dead(ctx context.Context, name string, limit int) ([]Job, error) {
	rows, err := q.Pool.Query(ctx, `SELECT `+columns+` FROM jobs
		WHERE queue = $1 AND state = 'dead' ORDER BY id DESC LIMIT $2`, name, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scan)
}

// Redrive puts a dead job back with a fresh set of attempts. It fails if a live
// job already holds the same unique key.
func (q *Queue) Redrive(ctx context.Context, id int64) error {
	tag, err := q.Pool.Exec(ctx, `
		WITH revived AS (
			UPDATE jobs SET state = 'ready', attempt = 0, run_at = now(), finished_at = NULL
			WHERE id = $1 AND state = 'dead' RETURNING queue
		)
		SELECT pg_notify($2, queue) FROM revived`, id, Channel)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Stat is the number of jobs of a queue in one state.
type Stat struct {
	Queue string `json:"queue"`
	State string `json:"state"`
	Count int64  `json:"count"`
	// OldestSeconds is how long the oldest job of the group has been due.
	OldestSeconds float64 `json:"oldest_due_seconds"`
}

// Stats groups jobs by queue and state.
func (q *Queue) Stats(ctx context.Context) ([]Stat, error) {
	rows, err := q.Pool.Query(ctx, `SELECT queue, state, count(*),
		greatest(extract(epoch FROM now() - min(run_at)), 0)::float8
		FROM jobs GROUP BY queue, state ORDER BY queue, state`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Stat])
}

// CompleteTx completes the job and runs fn in one transaction, so the database
// writes made by fn happen exactly once. The job is completed first: that
// verifies the lease and locks the row before fn does anything.
func (q *Queue) CompleteTx(ctx context.Context, j Job, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, q.Pool, func(tx pgx.Tx) error {
		if err := q.Complete(ctx, tx, j); err != nil {
			return err
		}
		return fn(tx)
	})
}
