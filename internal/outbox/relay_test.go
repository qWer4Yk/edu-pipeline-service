package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/outbox"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
)

type fakeOutboxStore struct {
	mu     sync.Mutex
	events []domain.OutboxEvent
}

func (f *fakeOutboxStore) Ping(context.Context) error { return nil }
func (f *fakeOutboxStore) Close()                     {}
func (f *fakeOutboxStore) CreatePipeline(context.Context, domain.Pipeline) (domain.Pipeline, error) {
	return domain.Pipeline{}, nil
}
func (f *fakeOutboxStore) GetPipeline(context.Context, uuid.UUID) (domain.Pipeline, error) {
	return domain.Pipeline{}, nil
}
func (f *fakeOutboxStore) ListPipelines(context.Context, string, int, int) ([]domain.Pipeline, error) {
	return nil, nil
}
func (f *fakeOutboxStore) SetPipelineEnabled(context.Context, uuid.UUID, bool) (domain.Pipeline, error) {
	return domain.Pipeline{}, nil
}
func (f *fakeOutboxStore) IngestEventTx(context.Context, domain.Event, string) (domain.Event, []domain.PipelineRun, bool, error) {
	return domain.Event{}, nil, false, nil
}
func (f *fakeOutboxStore) GetRun(context.Context, uuid.UUID) (domain.PipelineRun, error) {
	return domain.PipelineRun{}, nil
}
func (f *fakeOutboxStore) UpdateRunStatus(context.Context, uuid.UUID, domain.RunStatus, string) error {
	return nil
}
func (f *fakeOutboxStore) GetOutboxStats(context.Context) (domain.OutboxStats, error) {
	return domain.OutboxStats{}, nil
}

func (f *fakeOutboxStore) ClaimPendingOutbox(ctx context.Context, _ int, fn func(context.Context, []domain.OutboxEvent) []repository.OutboxDispatchOutcome) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	var pending []domain.OutboxEvent
	for _, ev := range f.events {
		if ev.Status == domain.OutboxStatusPending {
			pending = append(pending, ev)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	outcomes := fn(ctx, pending)
	for _, o := range outcomes {
		for i := range f.events {
			if f.events[i].ID == o.ID {
				f.events[i].Attempts++
				f.events[i].LastError = o.ErrMsg
				if o.Published {
					f.events[i].Status = domain.OutboxStatusPublished
				} else if o.DeadLetter {
					f.events[i].Status = domain.OutboxStatusDeadLetter
				}
			}
		}
	}
	return nil
}

type mockPublisher struct {
	mu      sync.Mutex
	fail    bool
	topics  []string
	keys    []string
}

func (p *mockPublisher) Publish(_ context.Context, topic, key string, _ []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail && topic != "edu.pipeline.events.dlq" {
		return errors.New("broker unavailable")
	}
	p.topics = append(p.topics, topic)
	p.keys = append(p.keys, key)
	return nil
}

func (p *mockPublisher) Close() error { return nil }

func TestRelay_SuccessAndDeadLetter(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idSuccess := uuid.New()
	idDLQ := uuid.New()

	store := &fakeOutboxStore{
		events: []domain.OutboxEvent{
			{ID: idSuccess, Topic: "edu.pipeline.events", PartitionKey: "k1", Payload: []byte(`{}`), Status: domain.OutboxStatusPending},
		},
	}
	pub := &mockPublisher{}
	relay := outbox.NewRelay(store, pub, nil, logger, 50*time.Millisecond, 10, 3, "edu.pipeline.events.dlq")

	if err := relay.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce failed: %v", err)
	}
	if store.events[0].Status != domain.OutboxStatusPublished {
		t.Fatalf("expected published status, got %s", store.events[0].Status)
	}

	// Now test DLQ after maxAttempts
	store.events = []domain.OutboxEvent{
		{ID: idDLQ, Topic: "edu.pipeline.events", PartitionKey: "k2", Payload: []byte(`{}`), Status: domain.OutboxStatusPending, Attempts: 2},
	}
	pub.fail = true
	if err := relay.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce DLQ failed: %v", err)
	}
	if store.events[0].Status != domain.OutboxStatusDeadLetter {
		t.Fatalf("expected dead_letter status, got %s", store.events[0].Status)
	}
	if len(pub.topics) < 2 || pub.topics[len(pub.topics)-1] != "edu.pipeline.events.dlq" {
		t.Fatalf("expected message routed to DLQ, got topics %v", pub.topics)
	}
}
