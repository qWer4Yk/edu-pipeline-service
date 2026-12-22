// Package repository defines persistence, caching, and messaging abstractions.
package repository

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
)

// Store defines persistent storage operations for pipelines, events, runs, and transactional outbox.
type Store interface {
	Ping(ctx context.Context) error
	Close()

	CreatePipeline(ctx context.Context, p domain.Pipeline) (domain.Pipeline, error)
	GetPipeline(ctx context.Context, id uuid.UUID) (domain.Pipeline, error)
	ListPipelines(ctx context.Context, eventType string, limit, offset int) ([]domain.Pipeline, error)
	SetPipelineEnabled(ctx context.Context, id uuid.UUID, enabled bool) (domain.Pipeline, error)

	// IngestEventTx atomically records an event, creates queued PipelineRuns for all
	// matching enabled pipelines, and writes OutboxEvents in the same transaction.
	IngestEventTx(ctx context.Context, ev domain.Event, topic string) (event domain.Event, runs []domain.PipelineRun, deduplicated bool, err error)

	GetRun(ctx context.Context, id uuid.UUID) (domain.PipelineRun, error)
	UpdateRunStatus(ctx context.Context, id uuid.UUID, status domain.RunStatus, errMsg string) error

	// ClaimPendingOutbox claims up to batchSize pending outbox events ready for retry
	// using SELECT ... FOR UPDATE SKIP LOCKED semantics.
	ClaimPendingOutbox(ctx context.Context, batchSize int, fn func(context.Context, []domain.OutboxEvent) []OutboxDispatchOutcome) error
	GetOutboxStats(ctx context.Context) (domain.OutboxStats, error)
}

// OutboxDispatchOutcome describes the delivery outcome for a single claimed outbox event.
type OutboxDispatchOutcome struct {
	ID         uuid.UUID
	Published  bool
	DeadLetter bool
	NextRetry  time.Time
	ErrMsg     string
}

// Cache provides idempotency locking and Cache-Aside storage for hot pipeline queries.
type Cache interface {
	Ping(ctx context.Context) error
	Close() error
	AcquireIdempotency(ctx context.Context, key string, ttl time.Duration) (acquired bool, err error)
	GetPipelinesByEventType(ctx context.Context, eventType string) ([]domain.Pipeline, bool, error)
	SetPipelinesByEventType(ctx context.Context, eventType string, pipelines []domain.Pipeline, ttl time.Duration) error
	InvalidateEventType(ctx context.Context, eventType string) error
}

// Publisher abstracts asynchronous event publishing (e.g. Kafka / Redpanda).
type Publisher interface {
	Publish(ctx context.Context, topic, key string, payload []byte) error
	Close() error
}
