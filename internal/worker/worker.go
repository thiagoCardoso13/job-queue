// Package worker runs handlers for the jobs of one queue.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
)

// Handler runs one job. The context is cancelled when the lease is lost or the
// shutdown grace period ends.
type Handler func(context.Context, queue.Job) error

// ErrCompleted is returned by a handler that already completed its job with
// Queue.CompleteTx.
var ErrCompleted = errors.New("worker: job already completed by handler")

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks an error that retrying cannot fix.
func Permanent(err error) error { return permanent{err} }

// Worker claims and runs jobs until its context ends.
type Worker struct {
	Queue    *queue.Queue
	Name     string // queue to consume
	ID       string
	Handlers map[string]Handler

	Concurrency int           // default 4
	Lease       time.Duration // default 30s
	Poll        time.Duration // default 1s; also picks up delayed jobs
	Grace       time.Duration // time given to running jobs on shutdown, default 15s
	NoNotify    bool          // poll only
	Log         *slog.Logger
}

func (w *Worker) defaults() {
	if w.Concurrency <= 0 {
		w.Concurrency = 4
	}
	if w.Lease <= 0 {
		w.Lease = 30 * time.Second
	}
	if w.Poll <= 0 {
		w.Poll = time.Second
	}
	if w.Grace <= 0 {
		w.Grace = 15 * time.Second
	}
	if w.Log == nil {
		w.Log = slog.Default()
	}
}

// Run blocks until ctx is cancelled and the running jobs have finished or been
// handed back.
func (w *Worker) Run(ctx context.Context) error {
	w.defaults()
	// Jobs outlive ctx by the grace period.
	jobCtx, stopJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer stopJobs()

	wake := make(chan struct{}, 1)
	if !w.NoNotify {
		go w.listen(ctx, wake)
	}
	go w.reap(ctx)

	done := make(chan struct{}, w.Concurrency)
	running := 0
	poll := time.NewTicker(w.Poll)
	defer poll.Stop()

	for ctx.Err() == nil {
		if free := w.Concurrency - running; free > 0 {
			jobs, err := w.Queue.Claim(ctx, w.Name, w.ID, free, w.Lease)
			if err != nil && ctx.Err() == nil {
				w.Log.Warn("claim failed", "error", err)
			}
			for _, j := range jobs {
				running++
				go func() {
					defer func() { done <- struct{}{} }()
					w.process(jobCtx, j)
				}()
			}
		}
		select {
		case <-ctx.Done():
		case <-done:
			running--
			for len(done) > 0 { // claim for all the free slots at once
				<-done
				running--
			}
		case <-wake:
		case <-poll.C:
		}
	}

	grace := time.NewTimer(w.Grace)
	defer grace.Stop()
	for running > 0 {
		select {
		case <-done:
			running--
		case <-grace.C:
			stopJobs()
		}
	}
	return nil
}

func (w *Worker) process(ctx context.Context, j queue.Job) {
	log := w.Log.With("job", j.ID, "kind", j.Kind, "attempt", j.Attempt)
	handlerCtx, cancel := context.WithCancel(ctx)
	beating := make(chan struct{})
	go func() {
		defer close(beating)
		w.heartbeat(handlerCtx, cancel, j, log)
	}()
	err := w.call(handlerCtx, j)
	cancel()
	<-beating

	// Reporting must work even when the job context has been cancelled.
	report, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	var p permanent
	switch {
	case errors.Is(err, ErrCompleted):
		return
	case errors.Is(err, queue.ErrLeaseLost):
		log.Warn("lease lost, result discarded")
		return
	case err == nil:
		err = w.Queue.Complete(report, w.Queue.Pool, j)
	case ctx.Err() != nil:
		err = w.Queue.Release(report, j)
	default:
		log.Info("job failed", "error", err)
		err = w.Queue.Fail(report, j, err, errors.As(err, &p))
	}
	switch {
	case errors.Is(err, queue.ErrLeaseLost):
		log.Warn("lease lost, result discarded")
	case err != nil:
		// The lease will expire and the job will run again.
		log.Error("could not report result", "error", err)
	}
}

func (w *Worker) call(ctx context.Context, j queue.Job) (err error) {
	h, ok := w.Handlers[j.Kind]
	if !ok {
		return Permanent(fmt.Errorf("no handler for kind %q", j.Kind))
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, j)
}

// heartbeat keeps the lease alive and cancels the handler once it cannot be
// sure of still owning the job.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelFunc, j queue.Job, log *slog.Logger) {
	t := time.NewTicker(w.Lease / 3)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		beat, stop := context.WithTimeout(ctx, w.Lease/3)
		err := w.Queue.Heartbeat(beat, j, w.Lease)
		stop()
		switch {
		case err == nil:
			last = time.Now()
		case ctx.Err() != nil:
			return
		case errors.Is(err, queue.ErrLeaseLost) || time.Since(last) > w.Lease:
			log.Debug("cancelling handler", "error", err)
			cancel()
			return
		}
	}
}

func (w *Worker) reap(ctx context.Context) {
	t := time.NewTicker(w.Lease / 2)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := w.Queue.Reap(ctx)
		if err != nil && ctx.Err() == nil {
			w.Log.Warn("reap failed", "error", err)
		} else if n > 0 {
			w.Log.Warn("expired leases reclaimed", "jobs", n)
		}
	}
}

// listen wakes the worker when a job is enqueued. Polling covers any gap, so
// errors only mean reconnecting.
func (w *Worker) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		err := func() error {
			pooled, err := w.Queue.Pool.Acquire(ctx)
			if err != nil {
				return err
			}
			conn := pooled.Hijack()
			defer conn.Close(context.WithoutCancel(ctx))
			if _, err := conn.Exec(ctx, "LISTEN "+queue.Channel); err != nil {
				return err
			}
			for {
				n, err := conn.WaitForNotification(ctx)
				if err != nil {
					return err
				}
				if n.Payload == w.Name {
					select {
					case wake <- struct{}{}:
					default:
					}
				}
			}
		}()
		if ctx.Err() == nil {
			w.Log.Warn("listener reconnecting", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(w.Poll):
			}
		}
	}
}
