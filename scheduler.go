// Package scheduler implements a PostgreSQL-backed, at-least-once job queue.
package scheduler

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrNotFound = errors.New("job not found")

type State string

const (
	Scheduled State = "scheduled"
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Cancelled State = "cancelled"
)

type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	State       State           `json:"state"`
	Priority    int             `json:"priority"`
	RunAt       time.Time       `json:"run_at"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type EnqueueOptions struct {
	ID          string
	Type        string
	Queue       string
	Payload     json.RawMessage
	RunAt       time.Time
	Priority    int
	MaxAttempts int
}

type Handler func(context.Context, []byte) error

type Worker struct {
	DB            *pgxpool.Pool
	Handlers      map[string]Handler
	Concurrency   int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	RetryBase     time.Duration
	RetryMax      time.Duration
	Queues        []string
	ID            string
	KafkaBrokers  []string
	KafkaTopic    string
	KafkaGroup    string
}

func Enqueue(ctx context.Context, db *pgxpool.Pool, o EnqueueOptions) (Job, error) {
	if o.ID == "" || o.Type == "" {
		return Job{}, errors.New("id and type are required")
	}
	if o.Queue == "" {
		o.Queue = "default"
	}
	if len(o.Payload) == 0 {
		o.Payload = json.RawMessage(`{}`)
	}
	if o.RunAt.IsZero() {
		o.RunAt = time.Now()
	}
	if o.MaxAttempts < 1 {
		o.MaxAttempts = 5
	}
	var j Job
	err := db.QueryRow(ctx, `INSERT INTO jobs (id, job_type, queue, payload, state, priority, run_at, max_attempts)
		VALUES ($1,$2,$3,$4::jsonb,'scheduled',$5,$6,$7)
		RETURNING id, job_type, queue, payload, state, priority, run_at, attempts, max_attempts, COALESCE(last_error,''), created_at, updated_at`,
		o.ID, o.Type, o.Queue, string(o.Payload), o.Priority, o.RunAt, o.MaxAttempts).Scan(&j.ID, &j.Type, &j.Queue, &j.Payload, &j.State, &j.Priority, &j.RunAt, &j.Attempts, &j.MaxAttempts, &j.LastError, &j.CreatedAt, &j.UpdatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Job{}, fmt.Errorf("job %q already exists", o.ID)
		}
		return Job{}, fmt.Errorf("enqueue job: %w", err)
	}
	return j, nil
}

func Get(ctx context.Context, db *pgxpool.Pool, id string) (Job, error) {
	var j Job
	err := db.QueryRow(ctx, `SELECT id,job_type,queue,payload,state,priority,run_at,attempts,max_attempts,COALESCE(last_error,''),created_at,updated_at FROM jobs WHERE id=$1`, id).
		Scan(&j.ID, &j.Type, &j.Queue, &j.Payload, &j.State, &j.Priority, &j.RunAt, &j.Attempts, &j.MaxAttempts, &j.LastError, &j.CreatedAt, &j.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("get job %q: %w", id, err)
	}
	return j, nil
}

func Cancel(ctx context.Context, db *pgxpool.Pool, id string) error {
	tag, err := db.Exec(ctx, `UPDATE jobs SET state='cancelled', lease_until=NULL, lease_owner=NULL, lease_token=NULL, updated_at=now() WHERE id=$1 AND state IN ('scheduled','running')`, id)
	if err != nil {
		return fmt.Errorf("cancel job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var exists bool
		if err = db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)`, id).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return ErrNotFound
		}
	}
	return nil
}

func randomToken() (string, error) {
	b := make([]byte, 16)
	if _, e := crand.Read(b); e != nil {
		return "", e
	}
	return hex.EncodeToString(b), nil
}

func (w *Worker) Run(ctx context.Context) error {
	if w.DB == nil {
		return errors.New("worker database is required")
	}
	if w.Concurrency < 1 {
		w.Concurrency = 1
	}
	if w.PollInterval <= 0 {
		w.PollInterval = 250 * time.Millisecond
	}
	if w.LeaseDuration <= 0 {
		w.LeaseDuration = 30 * time.Second
	}
	if w.RetryBase <= 0 {
		w.RetryBase = time.Second
	}
	if w.RetryMax <= 0 {
		w.RetryMax = time.Minute
	}
	if w.ID == "" {
		token, e := randomToken()
		if e != nil {
			return e
		}
		w.ID = token
	}
	errCh := make(chan error, w.Concurrency)
	slots := make(chan struct{}, w.Concurrency)
	for i := 0; i < w.Concurrency; i++ {
		go func(n int) { errCh <- w.loop(ctx, fmt.Sprintf("%s-%d", w.ID, n), slots) }(i)
	}
	var kafkaDone chan struct{}
	if len(w.KafkaBrokers) > 0 && w.KafkaTopic != "" && w.KafkaGroup != "" {
		kafkaDone = make(chan struct{})
		var consumers sync.WaitGroup
		for i := 0; i < w.Concurrency; i++ {
			consumers.Add(1)
			go func() { defer consumers.Done(); w.consumeKafka(ctx, slots) }()
		}
		go func() { consumers.Wait(); close(kafkaDone) }()
	}
	<-ctx.Done()
	for i := 0; i < w.Concurrency; i++ {
		<-errCh
	}
	if kafkaDone != nil {
		<-kafkaDone
	}
	return nil
}

type claimed struct {
	Job
	token string
}

func (w *Worker) loop(ctx context.Context, owner string, slots chan struct{}) error {
	ticker := time.NewTicker(w.PollInterval)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return nil
		}
		c, err := w.claim(ctx, owner, "")
		if err != nil {
			<-slots
			if ctx.Err() != nil {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			continue
		}
		if c == nil {
			<-slots
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			continue
		}
		w.execute(ctx, *c)
		<-slots
	}
}

func (w *Worker) claim(ctx context.Context, owner, onlyID string) (*claimed, error) {
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	var c claimed
	err = w.DB.QueryRow(ctx, `WITH exhausted AS (
		UPDATE jobs SET state='failed',last_error=COALESCE(last_error,'lease expired after final attempt'),lease_owner=NULL,lease_token=NULL,lease_until=NULL,updated_at=now()
		WHERE state='running' AND lease_until<now() AND attempts>=max_attempts
	), candidate AS (
		SELECT id FROM jobs WHERE ((state='scheduled' AND run_at<=now()) OR (state='running' AND lease_until<now() AND attempts<max_attempts)) AND (COALESCE(cardinality($3::text[]),0)=0 OR queue=ANY($3)) AND ($5::text IS NULL OR id=$5)
		ORDER BY priority DESC,run_at,created_at FOR UPDATE SKIP LOCKED LIMIT 1
	) UPDATE jobs j SET state='running',attempts=j.attempts+1,lease_owner=$1,lease_token=$2,lease_until=now()+($4::double precision * interval '1 millisecond'),updated_at=now()
	FROM candidate c WHERE j.id=c.id
	RETURNING j.id,j.job_type,j.queue,j.payload,j.state,j.priority,j.run_at,j.attempts,j.max_attempts,COALESCE(j.last_error,''),j.created_at,j.updated_at,j.lease_token`, owner, token, w.Queues, w.LeaseDuration.Milliseconds(), nullableString(onlyID)).
		Scan(&c.ID, &c.Type, &c.Queue, &c.Payload, &c.State, &c.Priority, &c.RunAt, &c.Attempts, &c.MaxAttempts, &c.LastError, &c.CreatedAt, &c.UpdatedAt, &c.token)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (w *Worker) execute(parent context.Context, c claimed) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	beatDone := make(chan struct{})
	go w.heartbeat(ctx, c, cancel, beatDone)
	handler := w.Handlers[c.Type]
	var runErr error
	if handler == nil {
		runErr = fmt.Errorf("no handler registered for job type %q", c.Type)
	} else {
		runErr = handler(ctx, c.Payload)
	}
	cancel()
	<-beatDone
	if runErr == nil {
		_, _ = w.DB.Exec(parent, `UPDATE jobs SET state='succeeded',lease_owner=NULL,lease_token=NULL,lease_until=NULL,last_error=NULL,updated_at=now() WHERE id=$1 AND state='running' AND lease_token=$2 AND lease_until>now()`, c.ID, c.token)
		return
	}
	msg := runErr.Error()
	if len(msg) > 4000 {
		msg = msg[:4000]
	}
	if c.Attempts >= c.MaxAttempts {
		_, _ = w.DB.Exec(parent, `UPDATE jobs SET state='failed',last_error=$3,lease_owner=NULL,lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1 AND state='running' AND lease_token=$2 AND lease_until>now()`, c.ID, c.token, msg)
		return
	}
	d := w.RetryBase * time.Duration(1<<min(c.Attempts-1, 20))
	if d > w.RetryMax {
		d = w.RetryMax
	}
	d = time.Duration(float64(d) * (0.8 + mrand.Float64()*0.4))
	_, _ = w.DB.Exec(parent, `UPDATE jobs SET state='scheduled',run_at=now()+($3::double precision * interval '1 millisecond'),last_error=$4,lease_owner=NULL,lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1 AND state='running' AND lease_token=$2 AND lease_until>now()`, c.ID, c.token, d.Milliseconds(), msg)
}

func (w *Worker) heartbeat(ctx context.Context, c claimed, cancel context.CancelFunc, done chan<- struct{}) {
	defer close(done)
	interval := w.LeaseDuration / 3
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			qctx, qcancel := context.WithTimeout(context.Background(), interval)
			tag, err := w.DB.Exec(qctx, `UPDATE jobs SET lease_until=now()+($3::double precision * interval '1 millisecond'),updated_at=now() WHERE id=$1 AND state='running' AND lease_token=$2 AND lease_until>now()`, c.ID, c.token, w.LeaseDuration.Milliseconds())
			qcancel()
			if err != nil || tag.RowsAffected() == 0 {
				cancel()
				return
			}
		}
	}
}
