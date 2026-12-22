package grpctransport_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pipelinev1 "github.com/qWer4Yk/edu-pipeline-service/gen/pipeline/v1"
	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
	grpctransport "github.com/qWer4Yk/edu-pipeline-service/internal/transport/grpc"
)

type grpcStubStore struct {
	pipelines map[uuid.UUID]domain.Pipeline
}

func (g *grpcStubStore) Ping(context.Context) error { return nil }
func (g *grpcStubStore) Close()                     {}
func (g *grpcStubStore) CreatePipeline(_ context.Context, p domain.Pipeline) (domain.Pipeline, error) {
	p.ID = uuid.New()
	p.CreatedAt = time.Now().UTC()
	p.UpdatedAt = p.CreatedAt
	g.pipelines[p.ID] = p
	return p, nil
}
func (g *grpcStubStore) GetPipeline(_ context.Context, id uuid.UUID) (domain.Pipeline, error) {
	p, ok := g.pipelines[id]
	if !ok {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	return p, nil
}
func (g *grpcStubStore) ListPipelines(context.Context, string, int, int) ([]domain.Pipeline, error) {
	return nil, nil
}
func (g *grpcStubStore) SetPipelineEnabled(context.Context, uuid.UUID, bool) (domain.Pipeline, error) {
	return domain.Pipeline{}, nil
}
func (g *grpcStubStore) IngestEventTx(_ context.Context, ev domain.Event, _ string) (domain.Event, []domain.PipelineRun, bool, error) {
	ev.ID = uuid.New()
	return ev, nil, false, nil
}
func (g *grpcStubStore) GetRun(context.Context, uuid.UUID) (domain.PipelineRun, error) {
	return domain.PipelineRun{}, domain.ErrNotFound
}
func (g *grpcStubStore) UpdateRunStatus(context.Context, uuid.UUID, domain.RunStatus, string) error {
	return nil
}
func (g *grpcStubStore) ClaimPendingOutbox(context.Context, int, func(context.Context, []domain.OutboxEvent) []repository.OutboxDispatchOutcome) error {
	return nil
}
func (g *grpcStubStore) GetOutboxStats(context.Context) (domain.OutboxStats, error) {
	return domain.OutboxStats{}, nil
}

func TestGRPC_CreateAndGetPipeline(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.NewPipelineService(&grpcStubStore{pipelines: make(map[uuid.UUID]domain.Pipeline)}, nil, nil, logger, "edu.pipeline.events", 8)
	srv := grpctransport.NewGRPCServer(svc)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := pipelinev1.NewPipelineServiceClient(conn)
	ctx := context.Background()

	created, err := client.CreatePipeline(ctx, &pipelinev1.CreatePipelineRequest{
		Name:      "Notes Sync",
		EventType: "note.created",
		Enabled:   true,
		Steps:     []*pipelinev1.StepSpec{{Name: "store", Action: "save_note"}},
	})
	if err != nil {
		t.Fatalf("CreatePipeline RPC failed: %v", err)
	}

	got, err := client.GetPipeline(ctx, &pipelinev1.GetPipelineRequest{Id: created.GetPipeline().GetId()})
	if err != nil {
		t.Fatalf("GetPipeline RPC failed: %v", err)
	}
	if got.GetPipeline().GetName() != "Notes Sync" {
		t.Fatalf("expected Notes Sync, got %s", got.GetPipeline().GetName())
	}

	_, err = client.GetPipeline(ctx, &pipelinev1.GetPipelineRequest{Id: uuid.NewString()})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected codes.NotFound, got %v", err)
	}
}
