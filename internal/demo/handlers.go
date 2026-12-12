// Package demo has the job kinds used by the CLI, the fault-injection test and
// the benchmarks.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
	"github.com/thiagoCardoso13/job-queue/internal/worker"
)

// Payload is shared by the demo kinds.
type Payload struct {
	Millis    int `json:"ms,omitempty"`         // how long the job takes
	FailTimes int `json:"fail_times,omitempty"` // for "flaky"
}

// EffectsSchema stores what the ledger jobs did. There is deliberately no
// unique constraint: a duplicate must be visible.
const EffectsSchema = `CREATE TABLE IF NOT EXISTS effects (
	job_id bigint NOT NULL, worker text NOT NULL, at timestamptz NOT NULL DEFAULT now())`

const insertEffect = `INSERT INTO effects (job_id, worker) VALUES ($1, $2)`

func payload(j queue.Job) (p Payload, err error) {
	if err = json.Unmarshal(j.Payload, &p); err != nil {
		err = worker.Permanent(err)
	}
	return p, err
}

func sleep(ctx context.Context, ms int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(ms) * time.Millisecond):
		return nil
	}
}

// Handlers returns the demo kinds.
func Handlers(q *queue.Queue, id string) map[string]worker.Handler {
	work := func(then func(context.Context, queue.Job, Payload) error) worker.Handler {
		return func(ctx context.Context, j queue.Job) error {
			p, err := payload(j)
			if err != nil {
				return err
			}
			return then(ctx, j, p)
		}
	}
	return map[string]worker.Handler{
		"noop": func(context.Context, queue.Job) error { return nil },
		"sleep": work(func(ctx context.Context, _ queue.Job, p Payload) error {
			return sleep(ctx, p.Millis)
		}),
		"flaky": work(func(_ context.Context, j queue.Job, p Payload) error {
			if j.Attempt <= p.FailTimes {
				return errors.New("flaky: not yet")
			}
			return nil
		}),
		// ledger writes its effect in the transaction that completes the job.
		"ledger": work(func(ctx context.Context, j queue.Job, p Payload) error {
			if err := sleep(ctx, p.Millis); err != nil {
				return err
			}
			err := q.CompleteTx(ctx, j, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, insertEffect, j.ID, id)
				return err
			})
			if err != nil {
				return err
			}
			return worker.ErrCompleted
		}),
		// ledger-naive writes first and completes later, like a call to an
		// outside service. It can repeat.
		"ledger-naive": work(func(ctx context.Context, j queue.Job, p Payload) error {
			if _, err := q.Pool.Exec(ctx, insertEffect, j.ID, id); err != nil {
				return err
			}
			return sleep(ctx, p.Millis)
		}),
		// poison takes the whole process down.
		"poison": func(context.Context, queue.Job) error {
			os.Exit(3)
			return nil
		},
	}
}
