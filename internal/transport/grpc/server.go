// Package grpctransport exposes the PipelineService gRPC API.
package grpctransport

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pipelinev1 "github.com/qWer4Yk/edu-pipeline-service/gen/pipeline/v1"
	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
)

// Server implements the gRPC PipelineService contract.
type Server struct {
	pipelinev1.UnimplementedPipelineServiceServer
	svc *service.PipelineService
}

// NewGRPCServer constructs a gRPC server with PipelineService and reflection registered.
func NewGRPCServer(svc *service.PipelineService) *grpc.Server {
	srv := grpc.NewServer()
	pipelinev1.RegisterPipelineServiceServer(srv, &Server{svc: svc})
	reflection.Register(srv)
	return srv
}

// CreatePipeline creates a new automation pipeline.
func (s *Server) CreatePipeline(ctx context.Context, req *pipelinev1.CreatePipelineRequest) (*pipelinev1.PipelineResponse, error) {
	steps := make([]domain.StepSpec, 0, len(req.GetSteps()))
	for _, st := range req.GetSteps() {
		steps = append(steps, domain.StepSpec{
			Name:   st.GetName(),
			Action: st.GetAction(),
			Config: st.GetConfig(),
		})
	}
	p, err := s.svc.CreatePipeline(ctx, req.GetName(), req.GetEventType(), steps, req.GetEnabled())
	if err != nil {
		return nil, mapError(err)
	}
	return &pipelinev1.PipelineResponse{Pipeline: toProtoPipeline(p)}, nil
}

// GetPipeline fetches a pipeline by ID.
func (s *Server) GetPipeline(ctx context.Context, req *pipelinev1.GetPipelineRequest) (*pipelinev1.PipelineResponse, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid pipeline id")
	}
	p, err := s.svc.GetPipeline(ctx, id)
	if err != nil {
		return nil, mapError(err)
	}
	return &pipelinev1.PipelineResponse{Pipeline: toProtoPipeline(p)}, nil
}

// ListPipelines lists pipelines with optional event type filtering.
func (s *Server) ListPipelines(ctx context.Context, req *pipelinev1.ListPipelinesRequest) (*pipelinev1.ListPipelinesResponse, error) {
	list, err := s.svc.ListPipelines(ctx, req.GetEventType(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*pipelinev1.Pipeline, 0, len(list))
	for _, p := range list {
		out = append(out, toProtoPipeline(p))
	}
	return &pipelinev1.ListPipelinesResponse{Pipelines: out}, nil
}

// IngestEvent ingests an event idempotently and enqueues matching pipeline runs.
func (s *Server) IngestEvent(ctx context.Context, req *pipelinev1.IngestEventRequest) (*pipelinev1.IngestEventResponse, error) {
	ev, runs, dedup, err := s.svc.IngestEvent(ctx, req.GetIdempotencyKey(), req.GetType(), req.GetSource(), req.GetPayloadJson())
	if err != nil {
		return nil, mapError(err)
	}
	runIDs := make([]string, 0, len(runs))
	for _, r := range runs {
		runIDs = append(runIDs, r.ID.String())
	}
	return &pipelinev1.IngestEventResponse{
		EventId:      ev.ID.String(),
		Deduplicated: dedup,
		RunIds:       runIDs,
	}, nil
}

// GetRun fetches a pipeline run status by ID.
func (s *Server) GetRun(ctx context.Context, req *pipelinev1.GetRunRequest) (*pipelinev1.PipelineRunResponse, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid run id")
	}
	r, err := s.svc.GetRun(ctx, id)
	if err != nil {
		return nil, mapError(err)
	}
	pb := &pipelinev1.PipelineRun{
		Id:           r.ID.String(),
		PipelineId:   r.PipelineID.String(),
		EventId:      r.EventID.String(),
		Status:       string(r.Status),
		ErrorMessage: r.ErrorMsg,
		StartedAt:    timestamppb.New(r.StartedAt),
	}
	if r.FinishedAt != nil {
		pb.FinishedAt = timestamppb.New(*r.FinishedAt)
	}
	return &pipelinev1.PipelineRunResponse{Run: pb}, nil
}

func toProtoPipeline(p domain.Pipeline) *pipelinev1.Pipeline {
	steps := make([]*pipelinev1.StepSpec, 0, len(p.Steps))
	for _, st := range p.Steps {
		steps = append(steps, &pipelinev1.StepSpec{
			Name:   st.Name,
			Action: st.Action,
			Config: st.Config,
		})
	}
	return &pipelinev1.Pipeline{
		Id:        p.ID.String(),
		Name:      p.Name,
		EventType: p.EventType,
		Steps:     steps,
		Enabled:   p.Enabled,
		CreatedAt: timestamppb.New(p.CreatedAt),
		UpdatedAt: timestamppb.New(p.UpdatedAt),
	}
}

func mapError(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrDuplicateEvent):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
