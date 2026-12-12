package queue_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
	"github.com/thiagoCardoso13/job-queue/internal/testdb"
)

var ctx = context.Background()

func enqueue(t *testing.T, q *queue.Queue, p queue.Params) int64 {
	t.Helper()
	if p.Queue == "" {
		p.Queue = "q"
	}
	if p.Kind == "" {
		p.Kind = "k"
	}
	id, _, err := q.Enqueue(ctx, q.Pool, p)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func claim(t *testing.T, q *queue.Queue, n int, lease time.Duration) []queue.Job {
	t.Helper()
	jobs, err := q.Claim(ctx, "q", "w", n, lease)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func state(t *testing.T, q *queue.Queue, id int64) queue.Job {
	t.Helper()
	j, err := q.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestConcurrentClaimsNeverShareAJob(t *testing.T) {
	q := testdb.Queue(t)
	const total = 500
	for range total {
		enqueue(t, q, queue.Params{})
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				jobs, err := q.Claim(ctx, "q", "w", 7, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != total {
		t.Fatalf("claimed %d distinct jobs, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %d claimed %d times", id, n)
		}
	}
}

func TestPriorityAndDelay(t *testing.T) {
	q := testdb.Queue(t)
	low := enqueue(t, q, queue.Params{})
	enqueue(t, q, queue.Params{Delay: time.Hour, Priority: 9})
	high := enqueue(t, q, queue.Params{Priority: 1})
	for _, want := range []int64{high, low} {
		got := claim(t, q, 1, time.Minute)
		if len(got) != 1 || got[0].ID != want {
			t.Fatalf("got %+v, want job %d", got, want)
		}
	}
	if got := claim(t, q, 1, time.Minute); len(got) != 0 {
		t.Fatalf("delayed job claimed early: %+v", got)
	}
}

func TestStaleWorkerIsFenced(t *testing.T) {
	q := testdb.Queue(t)
	id := enqueue(t, q, queue.Params{})
	stale := claim(t, q, 1, time.Millisecond)[0]
	time.Sleep(20 * time.Millisecond)
	if n, err := q.Reap(ctx); err != nil || n != 1 {
		t.Fatalf("reaped %d, %v", n, err)
	}
	fresh := claim(t, q, 1, time.Minute)[0]

	for name, err := range map[string]error{
		"complete":  q.Complete(ctx, q.Pool, stale),
		"fail":      q.Fail(ctx, stale, errors.New("late"), false),
		"heartbeat": q.Heartbeat(ctx, stale, time.Minute),
		"release":   q.Release(ctx, stale),
	} {
		if !errors.Is(err, queue.ErrLeaseLost) {
			t.Errorf("stale %s: %v, want ErrLeaseLost", name, err)
		}
	}
	if err := q.Complete(ctx, q.Pool, fresh); err != nil {
		t.Fatal(err)
	}
	if got := state(t, q, id); got.State != "succeeded" || got.Attempt != 2 {
		t.Fatalf("got %s attempt %d", got.State, got.Attempt)
	}
}

func TestRetriesThenDeadThenRedrive(t *testing.T) {
	q := testdb.Queue(t)
	q.Backoff = queue.Backoff{Base: time.Millisecond, Max: time.Millisecond}
	id := enqueue(t, q, queue.Params{MaxAttempts: 3})
	for range 3 {
		time.Sleep(10 * time.Millisecond)
		j := claim(t, q, 1, time.Minute)[0]
		if err := q.Fail(ctx, j, errors.New("boom"), false); err != nil {
			t.Fatal(err)
		}
	}
	dead, err := q.Dead(ctx, "q", 10)
	if err != nil || len(dead) != 1 || *dead[0].LastError != "boom" {
		t.Fatalf("dead: %+v, %v", dead, err)
	}
	if err := q.Redrive(ctx, id); err != nil {
		t.Fatal(err)
	}
	if got := claim(t, q, 1, time.Minute); len(got) != 1 || got[0].Attempt != 1 {
		t.Fatalf("after redrive: %+v", got)
	}
}

func TestPermanentErrorSkipsRetries(t *testing.T) {
	q := testdb.Queue(t)
	id := enqueue(t, q, queue.Params{})
	j := claim(t, q, 1, time.Minute)[0]
	if err := q.Fail(ctx, j, errors.New("bad input"), true); err != nil {
		t.Fatal(err)
	}
	if got := state(t, q, id); got.State != "dead" {
		t.Fatalf("state %s", got.State)
	}
}

func TestJobThatKillsItsWorkerEndsDead(t *testing.T) {
	q := testdb.Queue(t)
	id := enqueue(t, q, queue.Params{MaxAttempts: 2})
	for range 2 {
		claim(t, q, 1, time.Millisecond) // and never report back
		time.Sleep(20 * time.Millisecond)
		if _, err := q.Reap(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := state(t, q, id); got.State != "dead" {
		t.Fatalf("state %s", got.State)
	}
}

func TestReleaseKeepsTheAttempt(t *testing.T) {
	q := testdb.Queue(t)
	id := enqueue(t, q, queue.Params{})
	if err := q.Release(ctx, claim(t, q, 1, time.Minute)[0]); err != nil {
		t.Fatal(err)
	}
	if got := state(t, q, id); got.State != "ready" || got.Attempt != 0 {
		t.Fatalf("got %s attempt %d", got.State, got.Attempt)
	}
}

func TestUniqueKeyUnderConcurrency(t *testing.T) {
	q := testdb.Queue(t)
	var mu sync.Mutex
	ids, created := map[int64]bool{}, 0
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			id, ok, err := q.Enqueue(ctx, q.Pool, queue.Params{Queue: "q", Kind: "k", UniqueKey: "invoice-7"})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[id] = true
			if ok {
				created++
			}
		})
	}
	wg.Wait()
	if len(ids) != 1 || created != 1 {
		t.Fatalf("%d ids, %d created", len(ids), created)
	}
}

func TestEnqueueRollsBackWithTheCallersTransaction(t *testing.T) {
	q := testdb.Queue(t)
	tx, err := q.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Enqueue(ctx, tx, queue.Params{Queue: "q", Kind: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := claim(t, q, 1, time.Minute); len(got) != 0 {
		t.Fatalf("rolled back job is visible: %+v", got)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	b := queue.Backoff{Base: time.Second, Max: 10 * time.Second}
	for attempt, full := range map[int]time.Duration{1: time.Second, 3: 4 * time.Second, 50: 10 * time.Second} {
		for range 100 {
			if d := b.Delay(attempt); d < full/2 || d > full {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, full/2, full)
			}
		}
	}
}
