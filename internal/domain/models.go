package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// StepSpec defines a single configurable step inside a pipeline.
type StepSpec struct {
	Name   string            `json:"name"`
	Action string            `json:"action"`
	Config map[string]string `json:"config,omitempty"`
}

// Pipeline represents an event-driven automation workflow.
type Pipeline struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	EventType string     `json:"event_type"`
	Steps     []StepSpec `json:"steps"`
	Enabled   bool       `json:"enabled"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// Event represents an incoming domain event that triggers matching pipelines.
type Event struct {
	ID             uuid.UUID       `json:"id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Type           string          `json:"type"`
	Source         string          `json:"source"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

// RunStatus enumerates lifecycle states of a pipeline execution.
type RunStatus string

// Pipeline run lifecycle statuses.
const (
	RunStatusQueued    RunStatus = "queued"
	RunStatusRunning   RunStatus = "running"
	RunStatusSucceeded RunStatus = "succeeded"
	RunStatusFailed    RunStatus = "failed"
)

// PipelineRun tracks the execution of a single pipeline for an event.
type PipelineRun struct {
	ID         uuid.UUID  `json:"id"`
	PipelineID uuid.UUID  `json:"pipeline_id"`
	EventID    uuid.UUID  `json:"event_id"`
	Status     RunStatus  `json:"status"`
	ErrorMsg   string     `json:"error_msg,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// OutboxStatus enumerates delivery states for transactional outbox records.
type OutboxStatus string

// Transactional outbox delivery statuses.
const (
	OutboxStatusPending    OutboxStatus = "pending"
	OutboxStatusPublished  OutboxStatus = "published"
	OutboxStatusDeadLetter OutboxStatus = "dead_letter"
)

// OutboxEvent represents an event persisted atomically in the same DB transaction
// as domain state changes, then relayed asynchronously to Kafka.
type OutboxEvent struct {
	ID            uuid.UUID       `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	Topic         string          `json:"topic"`
	PartitionKey  string          `json:"partition_key"`
	Payload       json.RawMessage `json:"payload"`
	Status        OutboxStatus    `json:"status"`
	Attempts      int             `json:"attempts"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	LastError     string          `json:"last_error,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	PublishedAt   *time.Time      `json:"published_at,omitempty"`
}

// OutboxStats aggregates counts of outbox events by status.
type OutboxStats struct {
	Pending    int64 `json:"pending"`
	Published  int64 `json:"published"`
	DeadLetter int64 `json:"dead_letter"`
}
