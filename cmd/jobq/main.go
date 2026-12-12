// Command jobq runs the HTTP API or a worker, and enqueues jobs by hand.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagoCardoso13/job-queue/internal/api"
	"github.com/thiagoCardoso13/job-queue/internal/demo"
	"github.com/thiagoCardoso13/job-queue/internal/queue"
	"github.com/thiagoCardoso13/job-queue/internal/worker"
)

const usage = `usage: jobq <command> [flags]

  migrate   create the tables
  serve     run the HTTP API
  work      run a worker with the demo job kinds
  enqueue   add jobs
  stats     count jobs by queue and state

DATABASE_URL selects the database.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "jobq:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	name := fs.String("queue", "default", "queue name")
	addr := fs.String("addr", "127.0.0.1:8090", "serve: listen address")
	concurrency := fs.Int("concurrency", 4, "work: jobs run at once")
	lease := fs.Duration("lease", 30*time.Second, "work: lease duration")
	kind := fs.String("kind", "noop", "enqueue: job kind")
	payload := fs.String("payload", "{}", "enqueue: JSON payload")
	count := fs.Int("count", 1, "enqueue: number of jobs")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is not set")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return err
	}
	cfg.MaxConns = max(cfg.MaxConns, int32(*concurrency)+4)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	q := queue.New(pool)

	switch args[0] {
	case "migrate":
		if err := q.Migrate(ctx); err != nil {
			return err
		}
		_, err := pool.Exec(ctx, demo.EffectsSchema)
		return err
	case "serve":
		srv := &http.Server{Addr: *addr, Handler: api.New(q, os.Getenv("API_TOKEN")),
			ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
		go func() {
			<-ctx.Done()
			shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdown)
		}()
		slog.Info("listening", "addr", *addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case "work":
		host, _ := os.Hostname()
		id := fmt.Sprintf("%s-%d", host, os.Getpid())
		slog.Info("working", "queue", *name, "worker", id, "concurrency", *concurrency)
		w := &worker.Worker{Queue: q, Name: *name, ID: id, Handlers: demo.Handlers(q, id),
			Concurrency: *concurrency, Lease: *lease}
		return w.Run(ctx)
	case "enqueue":
		if !json.Valid([]byte(*payload)) {
			return errors.New("payload is not valid JSON")
		}
		for range *count {
			id, _, err := q.Enqueue(ctx, pool, queue.Params{Queue: *name, Kind: *kind, Payload: json.RawMessage(*payload)})
			if err != nil {
				return err
			}
			fmt.Println(id)
		}
		return nil
	case "stats":
		stats, err := q.Stats(ctx)
		if err != nil {
			return err
		}
		for _, s := range stats {
			fmt.Printf("%-12s %-10s %d\n", s.Queue, s.State, s.Count)
		}
		return nil
	}
	return errors.New(usage)
}
