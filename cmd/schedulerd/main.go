package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"example.com/distributed-scheduler"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func envInt(key string, fallback int) int {
	n, e := strconv.Atoi(os.Getenv(key))
	if e != nil || n < 1 {
		return fallback
	}
	return n
}
func envDuration(key string, fallback time.Duration) time.Duration {
	v, err := time.ParseDuration(os.Getenv(key))
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		slog.Error("DATABASE_URL is required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		slog.Error("open database", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	if err = db.Ping(ctx); err != nil {
		slog.Error("connect database", "error", err)
		os.Exit(1)
	}
	if strings.EqualFold(env("AUTO_MIGRATE", "true"), "true") {
		if err = scheduler.Migrate(ctx, db); err != nil {
			slog.Error("apply migration", "error", err)
			os.Exit(1)
		}
	}
	port := env("HTTP_ADDR", ":8080")
	brokers := splitCSV(os.Getenv("KAFKA_BROKERS"))
	topic := env("KAFKA_TOPIC", "scheduler-jobs")
	group := env("KAFKA_GROUP_ID", "scheduler-workers")
	pollInterval := 250 * time.Millisecond
	if len(brokers) > 0 {
		pollInterval = 2 * time.Second
	}
	pollInterval = envDuration("WORKER_POLL_INTERVAL", pollInterval)
	var writer *kafka.Writer
	var notify func(context.Context, string) error
	if len(brokers) > 0 {
		writer = &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, Async: false, BatchSize: 100, BatchTimeout: 5 * time.Millisecond, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond}
		defer writer.Close()
		kafkaNotifier := scheduler.KafkaNotifier{Writer: writer, Timeout: 500 * time.Millisecond}
		notify = kafkaNotifier.Notify
		slog.Info("Kafka dispatch enabled", "brokers", brokers, "topic", topic, "group", group)
	}
	server := &http.Server{Addr: port, Handler: scheduler.API{DB: db, Notify: notify}.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	worker := &scheduler.Worker{DB: db, Concurrency: envInt("WORKER_CONCURRENCY", 4), PollInterval: pollInterval, LeaseDuration: 30 * time.Second, KafkaBrokers: brokers, KafkaTopic: topic, KafkaGroup: group, Handlers: map[string]scheduler.Handler{
		"log":  func(_ context.Context, p []byte) error { slog.Info("job executed", "payload", string(p)); return nil },
		"noop": func(context.Context, []byte) error { return nil },
	}}
	errCh := make(chan error, 2)
	workerDone := make(chan struct{})
	go func() { slog.Info("HTTP API listening", "addr", port); errCh <- server.ListenAndServe() }()
	go func() { defer close(workerDone); errCh <- worker.Run(ctx) }()
	select {
	case <-ctx.Done():
	case err = <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("service stopped", "error", err)
		}
		stop()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = server.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP shutdown", "error", err)
	}
	<-workerDone
}

func splitCSV(s string) []string {
	var values []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			values = append(values, v)
		}
	}
	return values
}
