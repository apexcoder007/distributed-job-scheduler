package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaNotifier publishes job IDs as low-latency wake-up events. PostgreSQL
// remains authoritative; Worker also polls PostgreSQL for recovery.
type KafkaNotifier struct {
	Writer  *kafka.Writer
	Timeout time.Duration
}

func (n KafkaNotifier) Notify(ctx context.Context, id string) error {
	if n.Writer == nil {
		return errors.New("Kafka writer is not configured")
	}
	timeout := n.Timeout
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return n.Writer.WriteMessages(writeCtx, kafka.Message{Key: []byte(id), Value: []byte(id)})
}

func (w *Worker) consumeKafka(ctx context.Context, slots chan struct{}) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: w.KafkaBrokers, Topic: w.KafkaTopic, GroupID: w.KafkaGroup,
		MinBytes: 1, MaxBytes: 10 << 20, CommitInterval: 0,
	})
	defer reader.Close()
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("Kafka fetch failed; retrying", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		id := string(msg.Key)
		if id == "" {
			id = string(msg.Value)
		}
		if id == "" {
			slog.Warn("discarding Kafka dispatch with empty job ID", "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
			if err := reader.CommitMessages(ctx, msg); err != nil {
				slog.Warn("commit malformed Kafka dispatch", "error", err)
			}
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		owner := w.ID + "-kafka"
		claimed, err := w.claim(ctx, owner, id)
		if err == nil && claimed != nil {
			w.execute(ctx, *claimed)
		}
		<-slots
		if err != nil {
			slog.Warn("claim Kafka-dispatched job failed; leaving message uncommitted", "job_id", id, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if err := reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			slog.Warn("commit Kafka dispatch failed; duplicate delivery is safe", "job_id", id, "error", err)
		}
	}
}
