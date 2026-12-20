package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type API struct {
	DB     *pgxpool.Pool
	Notify func(context.Context, string) error
}

func (a API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.DB.Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/jobs", a.create)
	mux.HandleFunc("GET /v1/jobs/{id}", a.get)
	mux.HandleFunc("DELETE /v1/jobs/{id}", a.cancel)
	return mux
}

type createRequest struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	RunAt       *time.Time      `json:"run_at,omitempty"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
}

func (a API) create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	defer r.Body.Close()
	var req createRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.ID == "" || req.Type == "" {
		http.Error(w, "id and type are required", http.StatusBadRequest)
		return
	}
	runAt := time.Now()
	if req.RunAt != nil {
		runAt = *req.RunAt
	}
	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if !json.Valid(payload) {
		http.Error(w, "payload must be valid JSON", http.StatusBadRequest)
		return
	}
	j, err := Enqueue(r.Context(), a.DB, EnqueueOptions{ID: req.ID, Type: req.Type, Queue: req.Queue, Payload: payload, RunAt: runAt, Priority: req.Priority, MaxAttempts: req.MaxAttempts})
	if err != nil {
		if strings.Contains(err.Error(), "already exists") || strings.Contains(err.Error(), "duplicate key") {
			http.Error(w, "job id already exists", http.StatusConflict)
		} else {
			http.Error(w, "could not enqueue job", http.StatusInternalServerError)
		}
		return
	}
	if a.Notify != nil && !j.RunAt.After(time.Now()) {
		if err := a.Notify(r.Context(), j.ID); err != nil {
			slog.Warn("Kafka dispatch notification failed; PostgreSQL polling will recover the job", "job_id", j.ID, "error", err)
		}
	}
	writeJSON(w, http.StatusAccepted, j)
}
func (a API) get(w http.ResponseWriter, r *http.Request) {
	j, err := Get(r.Context(), a.DB, r.PathValue("id"))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			http.NotFound(w, r)
		} else if strings.Contains(err.Error(), "no rows in result set") {
			http.NotFound(w, r)
		} else {
			http.Error(w, "could not read job", http.StatusInternalServerError)
		}
		return
	}
	writeJSON(w, http.StatusOK, j)
}
func (a API) cancel(w http.ResponseWriter, r *http.Request) {
	err := Cancel(r.Context(), a.DB, r.PathValue("id"))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			http.NotFound(w, r)
		} else {
			http.Error(w, "could not cancel job", http.StatusInternalServerError)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
