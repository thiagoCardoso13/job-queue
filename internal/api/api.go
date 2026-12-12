// Package api exposes the queue over HTTP.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/thiagoCardoso13/job-queue/internal/queue"
)

const maxBody = 64 << 10

type enqueueRequest struct {
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int16           `json:"priority"`
	DelayMillis int64           `json:"delay_ms"`
	MaxAttempts int             `json:"max_attempts"`
	UniqueKey   string          `json:"unique_key"`
}

// New returns the handler. With a non-empty token every route except /healthz
// requires "Authorization: Bearer <token>".
func New(q *queue.Queue, token string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var req enqueueRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			fail(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if req.Queue == "" || req.Kind == "" || req.MaxAttempts < 0 || req.MaxAttempts > 100 || req.DelayMillis < 0 {
			fail(w, http.StatusBadRequest, "queue and kind are required; max_attempts is 0-100; delay_ms is not negative")
			return
		}
		var payload any
		if len(req.Payload) > 0 {
			payload = req.Payload
		}
		id, created, err := q.Enqueue(r.Context(), q.Pool, queue.Params{
			Queue: req.Queue, Kind: req.Kind, Payload: payload, Priority: req.Priority,
			Delay: time.Duration(req.DelayMillis) * time.Millisecond, MaxAttempts: req.MaxAttempts, UniqueKey: req.UniqueKey,
		})
		if err != nil {
			internal(w, err)
			return
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		reply(w, status, map[string]any{"id": id, "created": created})
	})

	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			fail(w, http.StatusBadRequest, "invalid id")
			return
		}
		j, err := q.Get(r.Context(), id)
		if errors.Is(err, queue.ErrNotFound) {
			fail(w, http.StatusNotFound, "no such job")
		} else if err != nil {
			internal(w, err)
		} else {
			reply(w, http.StatusOK, j)
		}
	})

	mux.HandleFunc("POST /jobs/{id}/redrive", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			fail(w, http.StatusBadRequest, "invalid id")
			return
		}
		err = q.Redrive(r.Context(), id)
		if errors.Is(err, queue.ErrNotFound) {
			fail(w, http.StatusNotFound, "no dead job with that id")
		} else if err != nil {
			internal(w, err)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	})

	mux.HandleFunc("GET /queues/{queue}/dead", func(w http.ResponseWriter, r *http.Request) {
		jobs, err := q.Dead(r.Context(), r.PathValue("queue"), 100)
		if err != nil {
			internal(w, err)
			return
		}
		if jobs == nil {
			jobs = []queue.Job{}
		}
		reply(w, http.StatusOK, jobs)
	})

	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := q.Stats(r.Context())
		if err != nil {
			internal(w, err)
			return
		}
		if stats == nil {
			stats = []queue.Stat{}
		}
		reply(w, http.StatusOK, stats)
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		stats, err := q.Stats(r.Context())
		if err != nil {
			internal(w, err)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintln(w, "# TYPE jobq_jobs gauge")
		for _, s := range stats {
			fmt.Fprintf(w, "jobq_jobs{queue=%q,state=%q} %d\n", s.Queue, s.State, s.Count)
		}
		fmt.Fprintln(w, "# TYPE jobq_oldest_due_seconds gauge")
		for _, s := range stats {
			if s.State == "ready" {
				fmt.Fprintf(w, "jobq_oldest_due_seconds{queue=%q} %g\n", s.Queue, s.OldestSeconds)
			}
		}
	})

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := q.Pool.Ping(r.Context()); err != nil {
			fail(w, http.StatusServiceUnavailable, "database unreachable")
			return
		}
		reply(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	root.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			fail(w, http.StatusUnauthorized, "missing or wrong bearer token")
			return
		}
		mux.ServeHTTP(w, r)
	})
	return root
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}

func internal(w http.ResponseWriter, err error) {
	// Database errors can carry details that clients should not see.
	fmt.Println("api error:", err)
	fail(w, http.StatusInternalServerError, "internal error")
}
