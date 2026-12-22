// Package service implements core pipeline orchestration and worker pool execution.
package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/observability"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
)

type runJob struct {
	run       domain.PipelineRun
	event     domain.Event
	steps     []domain.StepSpec
	pipeName  string
	enqueuedAt time.Time
}

// PipelineService coordinates pipeline management, idempotent event ingestion,
// and bounded background execution via a worker pool.
type PipelineService struct {
	store      repository.Store
	cache      repository.Cache
	metrics    *observability.Metrics
	logger     *slog.Logger
	eventTopic string

	jobs chan runJob
	wg   sync.WaitGroup

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewPipelineService creates the core application service and bounded worker queue.
func NewPipelineService(
	store repository.Store,
	cache repository.Cache,
	metrics *observability.Metrics,
	logger *slog.Logger,
	eventTopic string,
	queueSize int,
) *PipelineService {
	if queueSize <= 0 {
		queueSize = 256
	}
	if eventTopic == "" {
		eventTopic = "edu.pipeline.events"
	}
	return &PipelineService{
		store:      store,
		cache:      cache,
		metrics:    metrics,
		logger:     logger,
		eventTopic: eventTopic,
		jobs:       make(chan runJob, queueSize),
		stopCh:     make(chan struct{}),
	}
}

// StartWorkers launches workerCount goroutines that process queued pipeline runs until ctx is canceled.
func (s *PipelineService) StartWorkers(ctx context.Context, workerCount int) {
	if workerCount <= 0 {
		workerCount = 1
	}
	for i := 0; i < workerCount; i++ {
		s.wg.Add(1)
		go func(workerID int) {
			defer s.wg.Done()
			s.workerLoop(ctx, workerID)
		}(i + 1)
	}
}

// Shutdown closes the job channel and waits for active workers to finish draining.
func (s *PipelineService) Shutdown(ctx context.Context) error {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		close(s.jobs)
	})

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CreatePipeline validates and creates a new pipeline definition.
func (s *PipelineService) CreatePipeline(ctx context.Context, name, eventType string, steps []domain.StepSpec, enabled bool) (domain.Pipeline, error) {
	name = strings.TrimSpace(name)
	eventType = strings.TrimSpace(eventType)
	if name == "" || eventType == "" {
		return domain.Pipeline{}, fmt.Errorf("%w: name and event_type are required", domain.ErrInvalidArgument)
	}
	if len(steps) == 0 {
		return domain.Pipeline{}, fmt.Errorf("%w: at least one step is required", domain.ErrInvalidArgument)
	}
	for _, st := range steps {
		if strings.TrimSpace(st.Name) == "" || strings.TrimSpace(st.Action) == "" {
			return domain.Pipeline{}, fmt.Errorf("%w: each step requires name and action", domain.ErrInvalidArgument)
		}
	}

	created, err := s.store.CreatePipeline(ctx, domain.Pipeline{
		Name:      name,
		EventType: eventType,
		Steps:     steps,
		Enabled:   enabled,
	})
	if err != nil {
		return domain.Pipeline{}, err
	}

	if s.cache != nil {
		_ = s.cache.InvalidateEventType(ctx, eventType)
	}
	return created, nil
}

// GetPipeline retrieves a pipeline by ID.
func (s *PipelineService) GetPipeline(ctx context.Context, id uuid.UUID) (domain.Pipeline, error) {
	if id == uuid.Nil {
		return domain.Pipeline{}, domain.ErrInvalidArgument
	}
	return s.store.GetPipeline(ctx, id)
}

// ListPipelines lists pipelines with optional event type filtering and pagination.
func (s *PipelineService) ListPipelines(ctx context.Context, eventType string, limit, offset int) ([]domain.Pipeline, error) {
	return s.store.ListPipelines(ctx, strings.TrimSpace(eventType), limit, offset)
}

// SetPipelineEnabled enables or disables a pipeline and invalidates cache.
func (s *PipelineService) SetPipelineEnabled(ctx context.Context, id uuid.UUID, enabled bool) (domain.Pipeline, error) {
	if id == uuid.Nil {
		return domain.Pipeline{}, domain.ErrInvalidArgument
	}
	p, err := s.store.SetPipelineEnabled(ctx, id, enabled)
	if err != nil {
		return domain.Pipeline{}, err
	}
	if s.cache != nil {
		_ = s.cache.InvalidateEventType(ctx, p.EventType)
	}
	return p, nil
}

// IngestEvent validates, deduplicates, persists event+runs+outbox atomically, and schedules background workers.
func (s *PipelineService) IngestEvent(ctx context.Context, idempotencyKey, eventType, source string, payload json.RawMessage) (domain.Event, []domain.PipelineRun, bool, error) {
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	eventType = strings.TrimSpace(eventType)
	if eventType == "" {
		return domain.Event{}, nil, false, fmt.Errorf("%w: event type is required", domain.ErrInvalidArgument)
	}
	if idempotencyKey == "" {
		idempotencyKey = uuid.NewString()
	}
	if len(payload) > 0 && !json.Valid(payload) {
		return domain.Event{}, nil, false, fmt.Errorf("%w: payload must be valid JSON", domain.ErrInvalidArgument)
	}

	ev, runs, dedup, err := s.store.IngestEventTx(ctx, domain.Event{
		IdempotencyKey: idempotencyKey,
		Type:           eventType,
		Source:         strings.TrimSpace(source),
		Payload:        payload,
	}, s.eventTopic)
	if err != nil {
		return domain.Event{}, nil, false, err
	}

	if dedup {
		if s.metrics != nil {
			s.metrics.EventsDeduplicated.Inc()
		}
		return ev, runs, true, nil
	}

	if s.metrics != nil {
		s.metrics.EventsIngested.WithLabelValues(eventType).Inc()
	}

	if len(runs) > 0 {
		pipelines, err := s.loadPipelinesCached(ctx, eventType)
		if err == nil {
			byID := make(map[uuid.UUID]domain.Pipeline, len(pipelines))
			for _, p := range pipelines {
				byID[p.ID] = p
			}
			for _, run := range runs {
				p := byID[run.PipelineID]
				s.enqueueRun(runJob{
					run:        run,
					event:      ev,
					steps:      p.Steps,
					pipeName:   p.Name,
					enqueuedAt: time.Now(),
				})
			}
		}
	}

	return ev, runs, false, nil
}

func (s *PipelineService) loadPipelinesCached(ctx context.Context, eventType string) ([]domain.Pipeline, error) {
	if s.cache != nil {
		if cached, hit, err := s.cache.GetPipelinesByEventType(ctx, eventType); err == nil && hit {
			return cached, nil
		}
	}
	pipelines, err := s.store.ListPipelines(ctx, eventType, 200, 0)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		_ = s.cache.SetPipelinesByEventType(ctx, eventType, pipelines, 5*time.Minute)
	}
	return pipelines, nil
}

func (s *PipelineService) enqueueRun(job runJob) {
	select {
	case <-s.stopCh:
		return
	default:
	}

	select {
	case s.jobs <- job:
	default:
		s.logger.Warn("worker queue full, dropping async execution (run remains queued in DB)", "run_id", job.run.ID)
	}
}

func (s *PipelineService) workerLoop(ctx context.Context, workerID int) {
	for job := range s.jobs {
		s.executeRun(ctx, workerID, job)
	}
}

func (s *PipelineService) executeRun(ctx context.Context, workerID int, job runJob) {
	execCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := s.store.UpdateRunStatus(execCtx, job.run.ID, domain.RunStatusRunning, ""); err != nil {
		s.logger.Error("failed to mark run running", "worker_id", workerID, "run_id", job.run.ID, "error", err)
		return
	}

	start := time.Now()
	var stepErr error
	for _, st := range job.steps {
		if err := s.runStep(execCtx, job.event, st); err != nil {
			stepErr = fmt.Errorf("step %q (%s): %w", st.Name, st.Action, err)
			break
		}
	}

	if s.metrics != nil {
		name := job.pipeName
		if name == "" {
			name = "unknown"
		}
		s.metrics.RunDurationSeconds.WithLabelValues(name).Observe(time.Since(start).Seconds())
	}

	if stepErr != nil {
		_ = s.store.UpdateRunStatus(context.Background(), job.run.ID, domain.RunStatusFailed, stepErr.Error())
		if s.metrics != nil {
			s.metrics.RunsTotal.WithLabelValues(string(domain.RunStatusFailed)).Inc()
		}
		s.logger.Warn("pipeline run failed", "worker_id", workerID, "run_id", job.run.ID, "error", stepErr)
		return
	}

	_ = s.store.UpdateRunStatus(context.Background(), job.run.ID, domain.RunStatusSucceeded, "")
	if s.metrics != nil {
		s.metrics.RunsTotal.WithLabelValues(string(domain.RunStatusSucceeded)).Inc()
	}
	s.logger.Info("pipeline run succeeded", "worker_id", workerID, "run_id", job.run.ID, "pipeline", job.pipeName)
}

func (s *PipelineService) runStep(ctx context.Context, ev domain.Event, step domain.StepSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch step.Action {
	case "save_note", "update_progress", "send_reminder", "assign_access", "trigger_review", "noop":
		s.logger.Debug("executed pipeline step", "action", step.Action, "step", step.Name, "event_id", ev.ID)
		return nil
	default:
		return fmt.Errorf("unsupported step action %q", step.Action)
	}
}

// GetRun retrieves a pipeline run by ID.
func (s *PipelineService) GetRun(ctx context.Context, id uuid.UUID) (domain.PipelineRun, error) {
	if id == uuid.Nil {
		return domain.PipelineRun{}, domain.ErrInvalidArgument
	}
	return s.store.GetRun(ctx, id)
}

// GetOutboxStats returns aggregated transactional outbox metrics.
func (s *PipelineService) GetOutboxStats(ctx context.Context) (domain.OutboxStats, error) {
	return s.store.GetOutboxStats(ctx)
}

// CheckHealth verifies connectivity to Postgres and Redis.
func (s *PipelineService) CheckHealth(ctx context.Context) error {
	if err := s.store.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if s.cache != nil {
		if err := s.cache.Ping(ctx); err != nil {
			return fmt.Errorf("redis: %w", err)
		}
	}
	return nil
}
