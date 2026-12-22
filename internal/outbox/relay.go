// Package outbox implements the transactional outbox relay worker with retry and DLQ support.
package outbox

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/observability"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
)

// Relay polls pending outbox records and publishes them reliably to Kafka.
// Failed messages are retried with exponential backoff until MaxAttempts, after
// which they are routed to the dead-letter topic and marked dead_letter.
type Relay struct {
	store        repository.Store
	publisher    repository.Publisher
	metrics      *observability.Metrics
	logger       *slog.Logger
	pollInterval time.Duration
	batchSize    int
	maxAttempts  int
	dlqTopic     string
}

// NewRelay constructs a transactional outbox relay worker.
func NewRelay(
	store repository.Store,
	publisher repository.Publisher,
	metrics *observability.Metrics,
	logger *slog.Logger,
	pollInterval time.Duration,
	batchSize int,
	maxAttempts int,
	dlqTopic string,
) *Relay {
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	return &Relay{
		store:        store,
		publisher:    publisher,
		metrics:      metrics,
		logger:       logger,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		maxAttempts:  maxAttempts,
		dlqTopic:     dlqTopic,
	}
}

// Run starts the polling loop until ctx is canceled.
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		if err := r.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("outbox relay cycle failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// ProcessOnce claims and dispatches a single batch of pending outbox events.
func (r *Relay) ProcessOnce(ctx context.Context) error {
	return r.store.ClaimPendingOutbox(ctx, r.batchSize, func(txCtx context.Context, events []domain.OutboxEvent) []repository.OutboxDispatchOutcome {
		outcomes := make([]repository.OutboxDispatchOutcome, 0, len(events))
		for _, ev := range events {
			pubCtx, cancel := context.WithTimeout(txCtx, 5*time.Second)
			err := r.publisher.Publish(pubCtx, ev.Topic, ev.PartitionKey, ev.Payload)
			cancel()

			if err == nil {
				if r.metrics != nil {
					r.metrics.OutboxPublished.Inc()
				}
				outcomes = append(outcomes, repository.OutboxDispatchOutcome{
					ID:        ev.ID,
					Published: true,
				})
				continue
			}

			if r.metrics != nil {
				r.metrics.OutboxFailed.Inc()
			}
			nextAttempt := ev.Attempts + 1
			if nextAttempt >= r.maxAttempts {
				r.routeToDLQ(txCtx, ev)
				if r.metrics != nil {
					r.metrics.OutboxDeadLetter.Inc()
				}
				outcomes = append(outcomes, repository.OutboxDispatchOutcome{
					ID:         ev.ID,
					DeadLetter: true,
					NextRetry:  time.Now().UTC(),
					ErrMsg:     err.Error(),
				})
				continue
			}

			outcomes = append(outcomes, repository.OutboxDispatchOutcome{
				ID:        ev.ID,
				NextRetry: time.Now().UTC().Add(backoffDelay(nextAttempt)),
				ErrMsg:    err.Error(),
			})
		}
		return outcomes
	})
}

func (r *Relay) routeToDLQ(ctx context.Context, ev domain.OutboxEvent) {
	if r.dlqTopic == "" {
		return
	}
	dlqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := r.publisher.Publish(dlqCtx, r.dlqTopic, ev.PartitionKey, ev.Payload); err != nil {
		r.logger.Error("failed to publish outbox event to DLQ", "outbox_id", ev.ID, "topic", r.dlqTopic, "error", err)
	}
}

func backoffDelay(attempt int) time.Duration {
	secs := math.Pow(2, float64(attempt))
	if secs > 60 {
		secs = 60
	}
	return time.Duration(secs) * time.Second
}
