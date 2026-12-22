package service_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
)

type memStore struct {
	mu        sync.RWMutex
	pipelines map[uuid.UUID]domain.Pipeline
	events    map[string]domain.Event
	runs      map[uuid.UUID]domain.PipelineRun
	outbox    []domain.OutboxEvent
	pingErr   error
}

func newMemStore() *memStore {
	return &memStore{
		pipelines: make(map[uuid.UUID]domain.Pipeline),
		events:    make(map[string]domain.Event),
		runs:      make(map[uuid.UUID]domain.PipelineRun),
	}
}

func (m *memStore) Ping(context.Context) error { return m.pingErr }
func (m *memStore) Close()                     {}

func (m *memStore) CreatePipeline(_ context.Context, p domain.Pipeline) (domain.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.ID == uuid.Nil {
		p.ID = uuid.New()
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now
	m.pipelines[p.ID] = p
	return p, nil
}

func (m *memStore) GetPipeline(_ context.Context, id uuid.UUID) (domain.Pipeline, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pipelines[id]
	if !ok {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	return p, nil
}

func (m *memStore) ListPipelines(_ context.Context, eventType string, _, _ int) ([]domain.Pipeline, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []domain.Pipeline
	for _, p := range m.pipelines {
		if eventType == "" || p.EventType == eventType {
			out = append(out, p)
		}
	}
	return out, nil
}

func (m *memStore) SetPipelineEnabled(_ context.Context, id uuid.UUID, enabled bool) (domain.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pipelines[id]
	if !ok {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	p.Enabled = enabled
	p.UpdatedAt = time.Now().UTC()
	m.pipelines[id] = p
	return p, nil
}

func (m *memStore) IngestEventTx(_ context.Context, ev domain.Event, topic string) (domain.Event, []domain.PipelineRun, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.events[ev.IdempotencyKey]; ok {
		var runs []domain.PipelineRun
		for _, r := range m.runs {
			if r.EventID == existing.ID {
				runs = append(runs, r)
			}
		}
		return existing, runs, true, nil
	}

	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	ev.CreatedAt = time.Now().UTC()
	m.events[ev.IdempotencyKey] = ev

	var runs []domain.PipelineRun
	for _, p := range m.pipelines {
		if p.EventType == ev.Type && p.Enabled {
			run := domain.PipelineRun{
				ID:         uuid.New(),
				PipelineID: p.ID,
				EventID:    ev.ID,
				Status:     domain.RunStatusQueued,
				StartedAt:  ev.CreatedAt,
			}
			m.runs[run.ID] = run
			runs = append(runs, run)
		}
	}

	m.outbox = append(m.outbox, domain.OutboxEvent{
		ID:            uuid.New(),
		AggregateType: "event",
		AggregateID:   ev.ID,
		Topic:         topic,
		PartitionKey:  ev.ID.String(),
		Payload:       ev.Payload,
		Status:        domain.OutboxStatusPending,
		NextAttemptAt: ev.CreatedAt,
		CreatedAt:     ev.CreatedAt,
	})

	return ev, runs, false, nil
}

func (m *memStore) GetRun(_ context.Context, id uuid.UUID) (domain.PipelineRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.runs[id]
	if !ok {
		return domain.PipelineRun{}, domain.ErrNotFound
	}
	return r, nil
}

func (m *memStore) UpdateRunStatus(_ context.Context, id uuid.UUID, status domain.RunStatus, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[id]
	if !ok {
		return domain.ErrNotFound
	}
	r.Status = status
	r.ErrorMsg = errMsg
	if status == domain.RunStatusSucceeded || status == domain.RunStatusFailed {
		now := time.Now().UTC()
		r.FinishedAt = &now
	}
	m.runs[id] = r
	return nil
}

func (m *memStore) ClaimPendingOutbox(context.Context, int, func(context.Context, []domain.OutboxEvent) []repository.OutboxDispatchOutcome) error {
	return nil
}

func (m *memStore) GetOutboxStats(_ context.Context) (domain.OutboxStats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var st domain.OutboxStats
	for _, o := range m.outbox {
		switch o.Status {
		case domain.OutboxStatusPending:
			st.Pending++
		case domain.OutboxStatusPublished:
			st.Published++
		case domain.OutboxStatusDeadLetter:
			st.DeadLetter++
		}
	}
	return st, nil
}

func TestPipelineService_IngestAndExecuteIdempotently(t *testing.T) {
	store := newMemStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.NewPipelineService(store, nil, nil, logger, "edu.pipeline.events", 16)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.StartWorkers(ctx, 2)

	_, err := svc.CreatePipeline(ctx, "Lesson Complete", "lesson.completed", []domain.StepSpec{
		{Name: "update-progress", Action: "update_progress"},
		{Name: "save-note", Action: "save_note"},
	}, true)
	if err != nil {
		t.Fatalf("CreatePipeline failed: %v", err)
	}

	payload := json.RawMessage(`{"user_id":"u-1","lesson_id":"go-101"}`)
	ev1, runs1, dedup1, err := svc.IngestEvent(ctx, "key-1", "lesson.completed", "lms", payload)
	if err != nil {
		t.Fatalf("IngestEvent failed: %v", err)
	}
	if dedup1 || len(runs1) != 1 {
		t.Fatalf("expected 1 run and dedup=false, got runs=%d dedup=%v", len(runs1), dedup1)
	}

	// Wait for worker completion
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, getErr := svc.GetRun(ctx, runs1[0].ID)
		if getErr == nil && r.Status == domain.RunStatusSucceeded {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	r, err := svc.GetRun(ctx, runs1[0].ID)
	if err != nil || r.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded, got status=%v err=%v", r.Status, err)
	}

	// Duplicate idempotency key should return original event without new runs
	ev2, runs2, dedup2, err := svc.IngestEvent(ctx, "key-1", "lesson.completed", "lms", payload)
	if err != nil {
		t.Fatalf("duplicate IngestEvent failed: %v", err)
	}
	if !dedup2 || ev2.ID != ev1.ID || len(runs2) != 1 {
		t.Fatalf("expected deduplicated response with same event ID")
	}

	shCtx, shCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shCancel()
	if err := svc.Shutdown(shCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

func TestPipelineService_ValidationAndUnsupportedStep(t *testing.T) {
	store := newMemStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.NewPipelineService(store, nil, nil, logger, "", 8)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.StartWorkers(ctx, 1)

	if _, err := svc.CreatePipeline(ctx, "", "lesson.completed", nil, true); err == nil {
		t.Fatalf("expected validation error for empty pipeline")
	}

	_, err := svc.CreatePipeline(ctx, "Bad Step Pipeline", "task.submitted", []domain.StepSpec{
		{Name: "bad", Action: "unknown_action"},
	}, true)
	if err != nil {
		t.Fatalf("CreatePipeline failed: %v", err)
	}

	_, runs, _, err := svc.IngestEvent(ctx, "key-bad", "task.submitted", "lms", json.RawMessage(`{}`))
	if err != nil || len(runs) != 1 {
		t.Fatalf("IngestEvent failed: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, _ := svc.GetRun(ctx, runs[0].ID)
		if r.Status == domain.RunStatusFailed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	r, _ := svc.GetRun(ctx, runs[0].ID)
	if r.Status != domain.RunStatusFailed {
		t.Fatalf("expected run failed for unsupported action, got %s", r.Status)
	}

	shCtx, shCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shCancel()
	_ = svc.Shutdown(shCtx)
}
