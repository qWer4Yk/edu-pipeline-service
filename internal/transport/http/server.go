// Package httptransport exposes the REST API, health probes, and Prometheus metrics.
package httptransport

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/observability"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
)

// Handler exposes REST endpoints for pipelines, events, runs, and observability.
type Handler struct {
	svc     *service.PipelineService
	metrics *observability.Metrics
	logger  *slog.Logger
}

// NewRouter builds a chi HTTP router with standard middlewares and API routes.
func NewRouter(svc *service.PipelineService, metrics *observability.Metrics, logger *slog.Logger) http.Handler {
	h := &Handler{
		svc:     svc,
		metrics: metrics,
		logger:  logger,
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(15 * time.Second))
	r.Use(h.metricsMiddleware)

	r.Get("/healthz", h.healthz)
	r.Get("/readyz", h.readyz)
	r.Handle("/metrics", promhttp.Handler())

	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/pipelines", h.createPipeline)
		r.Get("/pipelines", h.listPipelines)
		r.Get("/pipelines/{id}", h.getPipeline)
		r.Patch("/pipelines/{id}/status", h.setPipelineStatus)

		r.Post("/events", h.ingestEvent)
		r.Get("/runs/{id}", h.getRun)
		r.Get("/outbox/stats", h.outboxStats)
	})

	return r
}

func (h *Handler) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		if h.metrics != nil {
			routePattern := chi.RouteContext(r.Context()).RoutePattern()
			if routePattern == "" {
				routePattern = r.URL.Path
			}
			h.metrics.HTTPRequestsTotal.WithLabelValues(r.Method, routePattern, strconv.Itoa(ww.Status())).Inc()
		}
	})
}

func (h *Handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) readyz(w http.ResponseWriter, r *http.Request) {
	if err := h.svc.CheckHealth(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type createPipelineReq struct {
	Name      string            `json:"name"`
	EventType string            `json:"event_type"`
	Steps     []domain.StepSpec `json:"steps"`
	Enabled   *bool             `json:"enabled"`
}

func (h *Handler) createPipeline(w http.ResponseWriter, r *http.Request) {
	var req createPipelineReq
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	p, err := h.svc.CreatePipeline(r.Context(), req.Name, req.EventType, req.Steps, enabled)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (h *Handler) listPipelines(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	eventType := q.Get("event_type")
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	list, err := h.svc.ListPipelines(r.Context(), eventType, limit, offset)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	if list == nil {
		list = []domain.Pipeline{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": list})
}

func (h *Handler) getPipeline(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid pipeline id")
		return
	}
	p, err := h.svc.GetPipeline(r.Context(), id)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

type setStatusReq struct {
	Enabled bool `json:"enabled"`
}

func (h *Handler) setPipelineStatus(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid pipeline id")
		return
	}
	var req setStatusReq
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p, err := h.svc.SetPipelineEnabled(r.Context(), id, req.Enabled)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

type ingestEventReq struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Type           string          `json:"type"`
	Source         string          `json:"source"`
	Payload        json.RawMessage `json:"payload"`
}

func (h *Handler) ingestEvent(w http.ResponseWriter, r *http.Request) {
	var req ingestEventReq
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}

	ev, runs, dedup, err := h.svc.IngestEvent(r.Context(), req.IdempotencyKey, req.Type, req.Source, req.Payload)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	status := http.StatusAccepted
	if dedup {
		status = http.StatusOK
	}
	if runs == nil {
		runs = []domain.PipelineRun{}
	}
	writeJSON(w, status, map[string]any{
		"event":        ev,
		"runs":         runs,
		"deduplicated": dedup,
	})
}

func (h *Handler) getRun(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid run id")
		return
	}
	run, err := h.svc.GetRun(r.Context(), id)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (h *Handler) outboxStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.svc.GetOutboxStats(r.Context())
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) handleServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidArgument):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrDuplicateEvent):
		writeError(w, http.StatusConflict, err.Error())
	default:
		h.logger.Error("internal http handler error", "error", err)
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
