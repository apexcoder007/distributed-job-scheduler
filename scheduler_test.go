package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestAPIRejectsInvalidRequest(t *testing.T) {
	api := API{}
	r := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"type":"x"}`))
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestDatabaseWorkerAndHTTPAPI(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run the PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	id := "test-" + time.Now().Format("150405.000000000")
	defer db.Exec(context.Background(), `DELETE FROM jobs WHERE id=$1`, id)
	started := make(chan struct{}, 1)
	attempt := 0
	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()
	w := &Worker{DB: db, Concurrency: 1, PollInterval: 10 * time.Millisecond, LeaseDuration: 3 * time.Second, RetryBase: 10 * time.Millisecond, RetryMax: 10 * time.Millisecond, Handlers: map[string]Handler{"test": func(_ context.Context, p []byte) error {
		attempt++
		var payload map[string]any
		if err := json.Unmarshal(p, &payload); err != nil || payload["ok"] != true {
			t.Errorf("payload=%s", p)
		}
		if attempt == 1 {
			return context.DeadlineExceeded
		}
		started <- struct{}{}
		return nil
	}}}
	workerDone := make(chan struct{})
	go func() { defer close(workerDone); _ = w.Run(workerCtx) }()
	h := API{DB: db}.Handler()
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"id":"`+id+`","type":"test","payload":{"ok":true},"max_attempts":2}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST status=%d body=%s", rec.Code, rec.Body.String())
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("job did not complete")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		j, e := Get(ctx, db, id)
		if e == nil && j.State == Succeeded {
			if j.Attempts != 2 {
				t.Fatalf("attempts=%d", j.Attempts)
			}
			g := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id, nil)
			gw := httptest.NewRecorder()
			h.ServeHTTP(gw, g)
			if gw.Code != http.StatusOK || !strings.Contains(gw.Body.String(), `"state":"succeeded"`) {
				t.Fatalf("GET status=%d body=%s", gw.Code, gw.Body.String())
			}
			workerCancel()
			<-workerDone
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job state did not become succeeded")
}
