package httptransport_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
	httptransport "github.com/qWer4Yk/edu-pipeline-service/internal/transport/http"
)

type stubStore struct {
	mu        sync.Mutex
	pipelines map[uuid.UUID]domain.Pipeline
	events    map[string]domain.Event
	runs      map[uuid.UUID]domain.PipelineRun
}

func newStubStore() *stubStore {
	return &stubStore{
		pipelines: make(map[uuid.UUID]domain.Pipeline),
		events:    make(map[string]domain.Event),
		runs:      make(map[uuid.UUID]domain.PipelineRun),
	}
}

func (s *stubStore) Ping(context.Context) error { return nil }
func (s *stubStore) Close()                     {}

func (s *stubStore) CreatePipeline(_ context.Context, p domain.Pipeline) (domain.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.ID = uuid.New()
	s.pipelines[p.ID] = p
	return p, nil
}
func (s *stubStore) GetPipeline(_ context.Context, id uuid.UUID) (domain.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pipelines[id]
	if !ok {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	return p, nil
}
func (s *stubStore) ListPipelines(_ context.Context, eventType string, _, _ int) ([]domain.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.Pipeline
	for _, p := range s.pipelines {
		if eventType == "" || p.EventType == eventType {
			out = append(out, p)
		}
	}
	return out, nil
}
func (s *stubStore) SetPipelineEnabled(_ context.Context, id uuid.UUID, enabled bool) (domain.Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pipelines[id]
	if !ok {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	p.Enabled = enabled
	s.pipelines[id] = p
	return p, nil
}
func (s *stubStore) IngestEventTx(_ context.Context, ev domain.Event, _ string) (domain.Event, []domain.PipelineRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ex, ok := s.events[ev.IdempotencyKey]; ok {
		return ex, nil, true, nil
	}
	ev.ID = uuid.New()
	ev.CreatedAt = time.Now().UTC()
	s.events[ev.IdempotencyKey] = ev
	return ev, nil, false, nil
}
func (s *stubStore) GetRun(_ context.Context, id uuid.UUID) (domain.PipelineRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[id]
	if !ok {
		return domain.PipelineRun{}, domain.ErrNotFound
	}
	return r, nil
}
func (s *stubStore) UpdateRunStatus(context.Context, uuid.UUID, domain.RunStatus, string) error {
	return nil
}
func (s *stubStore) ClaimPendingOutbox(context.Context, int, func(context.Context, []domain.OutboxEvent) []repository.OutboxDispatchOutcome) error {
	return nil
}
func (s *stubStore) GetOutboxStats(context.Context) (domain.OutboxStats, error) {
	return domain.OutboxStats{Published: 3}, nil
}

func TestHTTP_EndpointsAndIdempotency(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.NewPipelineService(newStubStore(), nil, nil, logger, "edu.pipeline.events", 8)
	router := httptransport.NewRouter(svc, nil, logger)

	// Healthz
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	// Create pipeline
	body := `{"name":"Onboarding","event_type":"course.enrolled","steps":[{"name":"access","action":"assign_access"}]}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/pipelines", bytes.NewBufferString(body))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on POST /api/v1/pipelines, got %d: %s", rec.Code, rec.Body.String())
	}

	// Ingest event first time -> 202 Accepted
	evBody := `{"type":"course.enrolled","source":"portal","payload":{"student_id":42}}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(evBody))
	req.Header.Set("Idempotency-Key", "enroll-42")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on first event, got %d", rec.Code)
	}

	// Ingest same Idempotency-Key -> 200 OK with deduplicated=true
	req = httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(evBody))
	req.Header.Set("Idempotency-Key", "enroll-42")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on duplicate event, got %d", rec.Code)
	}
	var resp struct {
		Deduplicated bool `json:"deduplicated"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || !resp.Deduplicated {
		t.Fatalf("expected deduplicated=true, got %+v err=%v", resp, err)
	}
}
