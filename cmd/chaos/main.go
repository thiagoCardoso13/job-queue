// Command chaos runs workers against a real PostgreSQL while killing them,
// freezing them and killing the database, then checks what happened to every
// job. It follows docs/PROTOCOL.md. It drops and recreates the jobs table.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/thiagoCardoso13/job-queue/internal/demo"
	"github.com/thiagoCardoso13/job-queue/internal/queue"
)

type result struct {
	Seed    uint64    `json:"seed"`
	Jobs    int       `json:"jobs"`
	Started time.Time `json:"started"`
	Seconds float64   `json:"seconds"`

	Kills           int   `json:"kills"`
	Freezes         int   `json:"freezes"`
	DBRestarts      int   `json:"db_restarts"`
	PoisonExits     int64 `json:"poison_exits"`
	OtherExits      int64 `json:"unexpected_exits"`
	StaleRejected   int64 `json:"stale_results_rejected"`
	ReclaimedLeases int   `json:"jobs_run_more_than_once"`

	Accepted        int    `json:"accepted"`
	Lost            int    `json:"accepted_but_missing"`
	Unfinished      int    `json:"unfinished"`
	Succeeded       int    `json:"succeeded"`
	Dead            int    `json:"dead"`
	LedgerWrong     int    `json:"ledger_succeeded_without_exactly_one_effect"`
	LedgerStray     int    `json:"ledger_effects_without_success"`
	DeadUnexpected  int    `json:"healthy_jobs_dead_or_poison_alive"`
	NaiveMissing    int    `json:"naive_succeeded_without_effect"`
	NaiveDuplicated int    `json:"naive_jobs_duplicated"`
	NaiveExtra      int    `json:"naive_extra_effects"`
	Verdict         string `json:"verdict"`
}

type fleet struct {
	bin   string
	mu    sync.Mutex
	procs []*exec.Cmd
	stop  atomic.Bool
	wg    sync.WaitGroup

	poisonExits, otherExits, stale atomic.Int64
}

// start runs worker slot i and replaces it whenever it exits.
func (f *fleet) start(i int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stop.Load() {
		return
	}
	cmd := exec.Command(f.bin, "work", "-concurrency", "8", "-lease", "2s")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		log.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		log.Fatal(err)
	}
	f.procs[i] = cmd
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			if strings.Contains(sc.Text(), "lease lost") {
				f.stale.Add(1)
			}
		}
		err := cmd.Wait()
		if f.stop.Load() {
			return
		}
		var exit *exec.ExitError
		switch {
		case errors.As(err, &exit) && exit.ExitCode() == 3:
			f.poisonExits.Add(1)
		case errors.As(err, &exit) && exit.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL:
		default:
			f.otherExits.Add(1)
			log.Printf("worker exited: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
		f.start(i)
	}()
}

func (f *fleet) signal(i int, s syscall.Signal) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.procs[i].Process.Signal(s)
}

func (f *fleet) shutdown() {
	f.stop.Store(true)
	f.mu.Lock()
	for _, p := range f.procs {
		_ = p.Process.Signal(syscall.SIGCONT)
		_ = p.Process.Kill()
	}
	f.mu.Unlock()
	f.wg.Wait()
}

func main() {
	bin := flag.String("bin", "bin/jobq", "worker binary")
	jobs := flag.Int("jobs", 50000, "jobs to enqueue")
	workers := flag.Int("workers", 6, "worker processes")
	seed := flag.Uint64("seed", 1, "seed for the job mix and the faults")
	container := flag.String("db-container", "", "Docker container to kill and restart")
	every := flag.Duration("db-every", 25*time.Second, "time between database kills")
	out := flag.String("out", "", "write the result as JSON; never overwrites")
	flag.Parse()
	if *out != "" {
		if _, err := os.Stat(*out); err == nil {
			log.Fatalf("%s exists: a recorded run is not repeated", *out)
		}
	}
	res, err := run(context.Background(), *bin, *jobs, *workers, *seed, *container, *every)
	if err != nil {
		log.Fatal(err)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if *out != "" {
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if res.Verdict == "failed" {
		os.Exit(1)
	}
}

func run(ctx context.Context, bin string, total, workers int, seed uint64, container string, dbEvery time.Duration) (*result, error) {
	url := os.Getenv("DATABASE_URL")
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	q := queue.New(pool)
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS jobs, effects"); err != nil {
		return nil, err
	}
	if err := q.Migrate(ctx); err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, demo.EffectsSchema); err != nil {
		return nil, err
	}

	res := &result{Seed: seed, Jobs: total, Started: time.Now().UTC()}
	f := &fleet{bin: bin, procs: make([]*exec.Cmd, workers)}
	for i := range workers {
		f.start(i)
	}
	defer f.shutdown()

	accepted := make(chan []int64, 1)
	go func() { accepted <- enqueueAll(ctx, q, total, rand.New(rand.NewPCG(seed, 1))) }()

	faults := rand.New(rand.NewPCG(seed, 2))
	tick := time.NewTicker(1500 * time.Millisecond)
	defer tick.Stop()
	frozen := map[int]time.Time{}
	lastDB, deadline := time.Now(), time.Now().Add(20*time.Minute)
	var ids []int64
	for {
		<-tick.C
		if ids == nil {
			select {
			case ids = <-accepted:
			default:
			}
		}
		for i, until := range frozen {
			if time.Now().After(until) {
				f.signal(i, syscall.SIGCONT)
				delete(frozen, i)
			}
		}
		if ids != nil {
			var open int
			err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state IN ('ready','running')`).Scan(&open)
			if err == nil && open == 0 {
				break
			}
			if err == nil {
				log.Printf("open jobs: %d, kills %d, freezes %d, db restarts %d", open, res.Kills, res.Freezes, res.DBRestarts)
			}
		}
		if time.Now().After(deadline) {
			log.Print("drain deadline reached")
			if ids == nil {
				ids = <-accepted
			}
			break
		}
		i := faults.IntN(workers)
		if _, ok := frozen[i]; !ok {
			if faults.Float64() < 0.7 {
				f.signal(i, syscall.SIGKILL)
				res.Kills++
			} else {
				f.signal(i, syscall.SIGSTOP)
				frozen[i] = time.Now().Add(4 * time.Second)
				res.Freezes++
			}
		}
		if container != "" && time.Since(lastDB) >= dbEvery {
			if err := restartDB(container); err != nil {
				return nil, err
			}
			res.DBRestarts++
			lastDB = time.Now()
		}
	}
	res.Seconds = time.Since(res.Started).Round(100 * time.Millisecond).Seconds()
	f.shutdown()
	res.PoisonExits, res.OtherExits, res.StaleRejected = f.poisonExits.Load(), f.otherExits.Load(), f.stale.Load()
	return res, check(ctx, pool, res, ids)
}

func restartDB(container string) error {
	for _, args := range [][]string{{"kill", "-s", "KILL", container}, {"start", container}} {
		if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("docker %v: %w: %s", args, err, out)
		}
	}
	return nil
}

// enqueueAll adds the job mix, retrying while the database is down, and returns
// the ids that were acknowledged.
func enqueueAll(ctx context.Context, q *queue.Queue, total int, r *rand.Rand) []int64 {
	ids := make([]int64, 0, total+3)
	add := func(p queue.Params) {
		p.Queue = "default"
		for {
			id, _, err := q.Enqueue(ctx, q.Pool, p)
			if err == nil {
				ids = append(ids, id)
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	for n := range total {
		if n%(total/3+1) == total/6 {
			add(queue.Params{Kind: "poison", MaxAttempts: 3})
		}
		p := queue.Params{Kind: "ledger", MaxAttempts: 30}
		ms := 20 + r.IntN(181)
		if r.IntN(500) == 0 {
			ms = 3000
		}
		switch share := r.IntN(10); {
		case share >= 9:
			p.Kind = "flaky"
		case share >= 7:
			p.Kind = "ledger-naive"
		}
		if p.Kind == "flaky" {
			p.Payload = demo.Payload{FailTimes: 2}
		} else {
			p.Payload = demo.Payload{Millis: ms}
		}
		add(p)
	}
	return ids
}

func check(ctx context.Context, pool *pgxpool.Pool, res *result, ids []int64) error {
	res.Accepted = len(ids)
	const perJob = `WITH per AS (
		SELECT j.id, j.kind, j.state, j.attempt, count(e.job_id) AS n
		FROM jobs j LEFT JOIN effects e ON e.job_id = j.id GROUP BY j.id) `
	err := pool.QueryRow(ctx, perJob+`SELECT
		count(*) FILTER (WHERE state IN ('ready','running')),
		count(*) FILTER (WHERE state = 'succeeded'),
		count(*) FILTER (WHERE state = 'dead'),
		count(*) FILTER (WHERE kind = 'ledger' AND state = 'succeeded' AND n <> 1),
		count(*) FILTER (WHERE kind = 'ledger' AND state <> 'succeeded' AND n > 0),
		count(*) FILTER (WHERE (kind = 'poison') <> (state = 'dead')),
		count(*) FILTER (WHERE kind = 'ledger-naive' AND state = 'succeeded' AND n = 0),
		count(*) FILTER (WHERE kind = 'ledger-naive' AND n > 1),
		coalesce(sum(n - 1) FILTER (WHERE kind = 'ledger-naive' AND n > 1), 0),
		count(*) FILTER (WHERE attempt > 1 AND kind <> 'flaky')
		FROM per`).Scan(&res.Unfinished, &res.Succeeded, &res.Dead, &res.LedgerWrong, &res.LedgerStray,
		&res.DeadUnexpected, &res.NaiveMissing, &res.NaiveDuplicated, &res.NaiveExtra, &res.ReclaimedLeases)
	if err != nil {
		return err
	}
	err = pool.QueryRow(ctx, `SELECT count(*) FROM unnest($1::bigint[]) a(id)
		WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE jobs.id = a.id)`, ids).Scan(&res.Lost)
	if err != nil {
		return err
	}
	switch {
	case res.Lost+res.Unfinished+res.LedgerWrong+res.LedgerStray+res.DeadUnexpected+res.NaiveMissing > 0:
		res.Verdict = "failed"
	case res.Kills < 30 || res.Freezes < 10 || res.DBRestarts < 3 || res.StaleRejected < 1 || res.NaiveDuplicated < 1:
		res.Verdict = "inconclusive"
	default:
		res.Verdict = "passed"
	}
	return nil
}
