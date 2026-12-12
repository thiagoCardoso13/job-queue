// Command bench measures throughput and pick-up latency against a real
// PostgreSQL and writes docs/bench. It drops and recreates the jobs table.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
	"github.com/thiagoCardoso13/job-queue/internal/worker"
)

const repeats = 5

type throughput struct {
	Workers     int       `json:"workers"`
	Concurrency int       `json:"concurrency"`
	Median      float64   `json:"jobs_per_second"`
	Runs        []float64 `json:"runs"`
}

type latency struct {
	Mode    string  `json:"mode"`
	Samples int     `json:"samples"`
	P50     float64 `json:"p50_ms"`
	P99     float64 `json:"p99_ms"`
}

type report struct {
	Date       string       `json:"date"`
	Machine    string       `json:"machine"`
	Go         string       `json:"go"`
	Postgres   string       `json:"postgres"`
	Jobs       int          `json:"jobs_per_run"`
	Enqueue    float64      `json:"enqueue_per_second_16_clients"`
	Throughput []throughput `json:"throughput"`
	Latency    []latency    `json:"latency"`
}

var ctx = context.Background()

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	must(err)
	cfg.MaxConns = 40
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(err)
	defer pool.Close()
	q := queue.New(pool)
	_, err = pool.Exec(ctx, "DROP TABLE IF EXISTS jobs")
	must(err)
	must(q.Migrate(ctx))

	rep := report{Date: time.Now().Format("2006-01-02"), Go: runtime.Version(), Jobs: 20000,
		Machine: fmt.Sprintf("%s/%s, %d CPUs, PostgreSQL in Docker on the same machine", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())}
	must(pool.QueryRow(ctx, "SHOW server_version").Scan(&rep.Postgres))

	var enq []float64
	for range repeats {
		truncate(pool)
		enq = append(enq, fill(q, rep.Jobs))
	}
	rep.Enqueue = median(enq)

	for _, c := range [][2]int{{1, 1}, {1, 8}, {1, 32}, {4, 8}, {4, 32}} {
		t := throughput{Workers: c[0], Concurrency: c[1]}
		for range repeats {
			truncate(pool)
			fill(q, rep.Jobs)
			t.Runs = append(t.Runs, drain(q, rep.Jobs, c[0], c[1]))
		}
		t.Median = median(t.Runs)
		log.Printf("%d workers x %d: %.0f jobs/s", t.Workers, t.Concurrency, t.Median)
		rep.Throughput = append(rep.Throughput, t)
	}

	truncate(pool)
	rep.Latency = []latency{pickup(q, "LISTEN/NOTIFY", false, 200), pickup(q, "polling every 1 s", true, 200)}

	b, _ := json.MarshalIndent(rep, "", "  ")
	must(os.WriteFile("docs/bench/results.json", append(b, '\n'), 0o644))
	var md strings.Builder
	write(&md, rep)
	must(os.WriteFile("docs/BENCHMARKS.md", []byte(md.String()), 0o644))
}

func truncate(pool *pgxpool.Pool) {
	_, err := pool.Exec(ctx, "TRUNCATE jobs")
	must(err)
}

// fill enqueues n jobs from 16 clients and returns the rate.
func fill(q *queue.Queue, n int) float64 {
	start := time.Now()
	var next atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for next.Add(1) <= int64(n) {
				_, _, err := q.Enqueue(ctx, q.Pool, queue.Params{Queue: "bench", Kind: "noop"})
				must(err)
			}
		})
	}
	wg.Wait()
	return float64(n) / time.Since(start).Seconds()
}

func start(q *queue.Queue, concurrency int, noNotify bool, h worker.Handler) (stop func()) {
	c, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w := &worker.Worker{Queue: q, Name: "bench", ID: "bench", Concurrency: concurrency, NoNotify: noNotify,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Handlers: map[string]worker.Handler{"noop": h}}
	go func() { defer close(done); _ = w.Run(c) }()
	return func() { cancel(); <-done }
}

// drain returns jobs completed per second for an already filled queue.
func drain(q *queue.Queue, n, workers, concurrency int) float64 {
	var ran atomic.Int64
	all := make(chan struct{})
	h := func(context.Context, queue.Job) error {
		if ran.Add(1) == int64(n) {
			close(all)
		}
		return nil
	}
	begin := time.Now()
	var stops []func()
	for range workers {
		stops = append(stops, start(q, concurrency, false, h))
	}
	<-all
	for _, stop := range stops {
		stop() // waits for the last completions
	}
	elapsed := time.Since(begin)
	var done int
	must(q.Pool.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE state = 'succeeded'").Scan(&done))
	if done != n {
		log.Fatalf("%d of %d succeeded", done, n)
	}
	return float64(n) / elapsed.Seconds()
}

// pickup measures enqueue to handler start on an idle worker.
func pickup(q *queue.Queue, mode string, noNotify bool, n int) latency {
	started := make(chan time.Time, 1)
	stop := start(q, 4, noNotify, func(context.Context, queue.Job) error {
		started <- time.Now()
		return nil
	})
	defer stop()
	time.Sleep(500 * time.Millisecond)
	var ms []float64
	for range n {
		// Spread arrivals over a whole poll period. A shorter pause would tie
		// them to the previous tick and inflate the polling latency.
		time.Sleep(rand.N(time.Second))
		t0 := time.Now()
		_, _, err := q.Enqueue(ctx, q.Pool, queue.Params{Queue: "bench", Kind: "noop"})
		must(err)
		ms = append(ms, float64((<-started).Sub(t0).Microseconds())/1000)
	}
	slices.Sort(ms)
	return latency{Mode: mode, Samples: n, P50: ms[n/2], P99: ms[n*99/100]}
}

func median(v []float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	return s[len(s)/2]
}

func write(b *strings.Builder, r report) {
	fmt.Fprintf(b, "# Benchmarks\n\nGenerated by `go run ./cmd/bench` on %s. %s. %s, PostgreSQL %s.\n",
		r.Date, r.Machine, r.Go, r.Postgres)
	fmt.Fprintf(b, "\nJobs do nothing, so this is the cost of the queue itself. Median of %d runs of %d jobs.\n", repeats, r.Jobs)
	fmt.Fprintf(b, "Docker on macOS runs PostgreSQL in a virtual machine: compare the rows, not the absolute numbers.\n")
	fmt.Fprintf(b, "\nEnqueue, 16 clients: **%.0f jobs/s**.\n\n| Workers | Concurrency each | Jobs completed per second | Slowest - fastest run |\n|---|---|---|---|\n", r.Enqueue)
	for _, t := range r.Throughput {
		fmt.Fprintf(b, "| %d | %d | %.0f | %.0f - %.0f |\n", t.Workers, t.Concurrency, t.Median, slices.Min(t.Runs), slices.Max(t.Runs))
	}
	fmt.Fprintf(b, "\n## Pick-up latency on an idle worker\n\nFrom the call to `Enqueue` until the handler starts.\n\n| Wake-up | p50 | p99 |\n|---|---|---|\n")
	for _, l := range r.Latency {
		fmt.Fprintf(b, "| %s | %.1f ms | %.1f ms |\n", l.Mode, l.P50, l.P99)
	}
}
