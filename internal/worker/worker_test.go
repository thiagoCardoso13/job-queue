package worker_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
	"github.com/thiagoCardoso13/job-queue/internal/testdb"
	"github.com/thiagoCardoso13/job-queue/internal/worker"
)

var ctx = context.Background()

// run starts a worker and returns a function that shuts it down and waits.
func run(t *testing.T, w *worker.Worker) (stop func()) {
	t.Helper()
	w.Name, w.ID = "q", "test"
	c, cancel := context.WithCancel(ctx)
	done := make(chan error)
	go func() { done <- w.Run(c) }()
	var stopped atomic.Bool
	stop = func() {
		if stopped.Swap(true) {
			return
		}
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func enqueue(t *testing.T, q *queue.Queue, kind string) int64 {
	t.Helper()
	id, _, err := q.Enqueue(ctx, q.Pool, queue.Params{Queue: "q", Kind: kind, MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func wait(t *testing.T, q *queue.Queue, id int64, state string) queue.Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		j, err := q.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.State == state {
			return j
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %d is %s, want %s", id, j.State, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOutcomes(t *testing.T) {
	q := testdb.Queue(t)
	q.Backoff = queue.Backoff{Base: time.Millisecond, Max: time.Millisecond}
	run(t, &worker.Worker{Queue: q, Poll: 20 * time.Millisecond, Handlers: map[string]worker.Handler{
		"ok":        func(context.Context, queue.Job) error { return nil },
		"fails":     func(context.Context, queue.Job) error { return errors.New("nope") },
		"permanent": func(context.Context, queue.Job) error { return worker.Permanent(errors.New("bad")) },
		"panics":    func(context.Context, queue.Job) error { panic("oh") },
	}})
	wait(t, q, enqueue(t, q, "ok"), "succeeded")
	for kind, attempts := range map[string]int{"fails": 3, "permanent": 1, "panics": 3, "unknown": 1} {
		if j := wait(t, q, enqueue(t, q, kind), "dead"); j.Attempt != attempts {
			t.Errorf("%s: %d attempts, want %d", kind, j.Attempt, attempts)
		}
	}
}

func TestHeartbeatKeepsALongJob(t *testing.T) {
	q := testdb.Queue(t)
	var runs atomic.Int32
	run(t, &worker.Worker{Queue: q, Lease: 300 * time.Millisecond, Handlers: map[string]worker.Handler{
		"long": func(context.Context, queue.Job) error {
			runs.Add(1)
			time.Sleep(1200 * time.Millisecond)
			return nil
		},
	}})
	wait(t, q, enqueue(t, q, "long"), "succeeded")
	if runs.Load() != 1 {
		t.Fatalf("ran %d times", runs.Load())
	}
}

func TestNotifyWakesAnIdleWorker(t *testing.T) {
	q := testdb.Queue(t)
	run(t, &worker.Worker{Queue: q, Poll: time.Hour, Handlers: map[string]worker.Handler{
		"ok": func(context.Context, queue.Job) error { return nil },
	}})
	time.Sleep(300 * time.Millisecond)
	wait(t, q, enqueue(t, q, "ok"), "succeeded")
}

func TestShutdownHandsBackUnfinishedJobs(t *testing.T) {
	q := testdb.Queue(t)
	started := make(chan struct{})
	stop := run(t, &worker.Worker{Queue: q, Grace: 100 * time.Millisecond, Handlers: map[string]worker.Handler{
		"slow": func(c context.Context, _ queue.Job) error {
			close(started)
			<-c.Done()
			return c.Err()
		},
	}})
	id := enqueue(t, q, "slow")
	<-started
	stop()
	if j := wait(t, q, id, "ready"); j.Attempt != 0 {
		t.Fatalf("attempt %d, want 0", j.Attempt)
	}
}

func TestCompleteTxDiscardsAStaleEffect(t *testing.T) {
	q := testdb.Queue(t)
	if _, err := q.Pool.Exec(ctx, `CREATE TABLE effects (job_id bigint)`); err != nil {
		t.Fatal(err)
	}
	effect := func(j queue.Job) error {
		return q.CompleteTx(ctx, j, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO effects VALUES ($1)`, j.ID)
			return err
		})
	}
	enqueue(t, q, "k")
	claim := func() queue.Job {
		jobs, err := q.Claim(ctx, "q", "w", 1, time.Millisecond)
		if err != nil || len(jobs) != 1 {
			t.Fatal(jobs, err)
		}
		return jobs[0]
	}
	stale := claim()
	time.Sleep(20 * time.Millisecond)
	if _, err := q.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	fresh := claim()
	if err := effect(stale); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale: %v", err)
	}
	if err := effect(fresh); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := q.Pool.QueryRow(ctx, `SELECT count(*) FROM effects`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d effects, %v", n, err)
	}
}
