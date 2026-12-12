package api_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/thiagoCardoso13/job-queue/internal/api"
	"github.com/thiagoCardoso13/job-queue/internal/testdb"
)

func TestAPI(t *testing.T) {
	q := testdb.Queue(t)
	srv := httptest.NewServer(api.New(q, "secret"))
	defer srv.Close()

	call := func(method, path, token, body string) (int, string) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}

	body := `{"queue":"q","kind":"noop","unique_key":"a"}`
	for _, c := range []struct {
		method, path, token, body string
		status                    int
		contains                  string
	}{
		{"GET", "/healthz", "", "", 200, "ok"},
		{"POST", "/jobs", "", body, 401, "bearer"},
		{"POST", "/jobs", "wrong", body, 401, "bearer"},
		{"POST", "/jobs", "secret", body, 201, `"created":true`},
		{"POST", "/jobs", "secret", body, 200, `"created":false`},
		{"POST", "/jobs", "secret", `{"queue":"q"}`, 400, "required"},
		{"POST", "/jobs", "secret", `{"nope":1}`, 400, "invalid JSON"},
		{"GET", "/jobs/1", "secret", "", 200, `"state":"ready"`},
		{"GET", "/jobs/999", "secret", "", 404, "no such job"},
		{"POST", "/jobs/1/redrive", "secret", "", 404, "no dead job"},
		{"GET", "/queues/q/dead", "secret", "", 200, "[]"},
		{"GET", "/stats", "secret", "", 200, `"count":1`},
		{"GET", "/metrics", "secret", "", 200, `jobq_jobs{queue="q",state="ready"} 1`},
	} {
		status, got := call(c.method, c.path, c.token, c.body)
		if status != c.status || !strings.Contains(got, c.contains) {
			t.Errorf("%s %s: %d %s; want %d containing %q", c.method, c.path, status, got, c.status, c.contains)
		}
	}
}
