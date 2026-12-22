// Package postgres implements persistent storage backed by PostgreSQL and pgxpool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
	"github.com/qWer4Yk/edu-pipeline-service/migrations"
)

// Store implements repository.Store backed by PostgreSQL and pgxpool.
type Store struct {
	pool *pgxpool.Pool
}

// New connects to PostgreSQL, verifies connectivity, and runs embedded goose migrations.
func New(ctx context.Context, dsn string, maxConns, minConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pgx config: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	if minConns > 0 {
		cfg.MinConns = minConns
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	if err := runMigrations(pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	return &Store{pool: pool}, nil
}

func runMigrations(pool *pgxpool.Pool) error {
	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()
	return goose.Up(db, ".")
}

// Ping checks PostgreSQL pool connectivity.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close closes the underlying connection pool.
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// CreatePipeline persists a new pipeline definition.
func (s *Store) CreatePipeline(ctx context.Context, p domain.Pipeline) (domain.Pipeline, error) {
	if p.ID == uuid.Nil {
		p.ID = uuid.New()
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now

	stepsJSON, err := json.Marshal(p.Steps)
	if err != nil {
		return domain.Pipeline{}, fmt.Errorf("marshal steps: %w", err)
	}

	const q = `
		INSERT INTO pipelines (id, name, event_type, steps, enabled, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id, name, event_type, steps, enabled, created_at, updated_at`

	return scanPipeline(s.pool.QueryRow(ctx, q, p.ID, p.Name, p.EventType, stepsJSON, p.Enabled, p.CreatedAt, p.UpdatedAt))
}

// GetPipeline fetches a pipeline by ID.
func (s *Store) GetPipeline(ctx context.Context, id uuid.UUID) (domain.Pipeline, error) {
	const q = `
		SELECT id, name, event_type, steps, enabled, created_at, updated_at
		FROM pipelines
		WHERE id = $1`
	return scanPipeline(s.pool.QueryRow(ctx, q, id))
}

// ListPipelines lists pipelines optionally filtered by event type.
func (s *Store) ListPipelines(ctx context.Context, eventType string, limit, offset int) ([]domain.Pipeline, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	const q = `
		SELECT id, name, event_type, steps, enabled, created_at, updated_at
		FROM pipelines
		WHERE ($1 = '' OR event_type = $1)
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`

	rows, err := s.pool.Query(ctx, q, eventType, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []domain.Pipeline
	for rows.Next() {
		p, err := scanPipeline(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, p)
	}
	return list, rows.Err()
}

// SetPipelineEnabled updates a pipeline's enabled flag.
func (s *Store) SetPipelineEnabled(ctx context.Context, id uuid.UUID, enabled bool) (domain.Pipeline, error) {
	const q = `
		UPDATE pipelines
		SET enabled = $2, updated_at = NOW()
		WHERE id = $1
		RETURNING id, name, event_type, steps, enabled, created_at, updated_at`
	return scanPipeline(s.pool.QueryRow(ctx, q, id, enabled))
}

// IngestEventTx atomically records an event, creates runs, and writes an outbox message.
func (s *Store) IngestEventTx(ctx context.Context, ev domain.Event, topic string) (domain.Event, []domain.PipelineRun, bool, error) {
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	ev.CreatedAt = time.Now().UTC()
	if len(ev.Payload) == 0 {
		ev.Payload = json.RawMessage(`{}`)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Event{}, nil, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const insertEv = `
		INSERT INTO events (id, idempotency_key, type, source, payload, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`
	_, err = tx.Exec(ctx, insertEv, ev.ID, ev.IdempotencyKey, ev.Type, ev.Source, ev.Payload, ev.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			existing, runs, fetchErr := s.fetchExistingEventAndRuns(ctx, tx, ev.IdempotencyKey)
			if fetchErr != nil {
				return domain.Event{}, nil, false, fetchErr
			}
			return existing, runs, true, nil
		}
		return domain.Event{}, nil, false, fmt.Errorf("insert event: %w", err)
	}

	const selectPipelines = `
		SELECT id, name
		FROM pipelines
		WHERE event_type = $1 AND enabled = TRUE`
	pRows, err := tx.Query(ctx, selectPipelines, ev.Type)
	if err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("query matching pipelines: %w", err)
	}
	type matchedPipeline struct {
		id   uuid.UUID
		name string
	}
	var matched []matchedPipeline
	for pRows.Next() {
		var mp matchedPipeline
		if scanErr := pRows.Scan(&mp.id, &mp.name); scanErr != nil {
			pRows.Close()
			return domain.Event{}, nil, false, scanErr
		}
		matched = append(matched, mp)
	}
	if err := pRows.Err(); err != nil {
		pRows.Close()
		return domain.Event{}, nil, false, err
	}
	pRows.Close()

	var runs []domain.PipelineRun
	for _, mp := range matched {
		run := domain.PipelineRun{
			ID:         uuid.New(),
			PipelineID: mp.id,
			EventID:    ev.ID,
			Status:     domain.RunStatusQueued,
			StartedAt:  ev.CreatedAt,
		}
		const insertRun = `
			INSERT INTO pipeline_runs (id, pipeline_id, event_id, status, started_at)
			VALUES ($1, $2, $3, $4, $5)`
		if _, err := tx.Exec(ctx, insertRun, run.ID, run.PipelineID, run.EventID, string(run.Status), run.StartedAt); err != nil {
			return domain.Event{}, nil, false, fmt.Errorf("insert pipeline run: %w", err)
		}
		runs = append(runs, run)
	}

	outboxPayload, err := json.Marshal(map[string]any{
		"event_id":   ev.ID.String(),
		"event_type": ev.Type,
		"source":     ev.Source,
		"payload":    ev.Payload,
		"run_count":  len(runs),
		"created_at": ev.CreatedAt,
	})
	if err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("marshal outbox payload: %w", err)
	}

	const insertOutbox = `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, topic, partition_key, payload, status, next_attempt_at, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $7)`
	if _, err := tx.Exec(ctx, insertOutbox, uuid.New(), "event", ev.ID, topic, ev.ID.String(), outboxPayload, ev.CreatedAt); err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Event{}, nil, false, fmt.Errorf("commit ingest tx: %w", err)
	}
	return ev, runs, false, nil
}

func (s *Store) fetchExistingEventAndRuns(ctx context.Context, tx pgx.Tx, idempKey string) (domain.Event, []domain.PipelineRun, error) {
	const qEv = `
		SELECT id, idempotency_key, type, source, payload, created_at
		FROM events
		WHERE idempotency_key = $1`
	var ev domain.Event
	if err := tx.QueryRow(ctx, qEv, idempKey).Scan(&ev.ID, &ev.IdempotencyKey, &ev.Type, &ev.Source, &ev.Payload, &ev.CreatedAt); err != nil {
		return domain.Event{}, nil, err
	}

	const qRuns = `
		SELECT id, pipeline_id, event_id, status, error_msg, started_at, finished_at
		FROM pipeline_runs
		WHERE event_id = $1`
	rows, err := tx.Query(ctx, qRuns, ev.ID)
	if err != nil {
		return domain.Event{}, nil, err
	}
	defer rows.Close()

	var runs []domain.PipelineRun
	for rows.Next() {
		var r domain.PipelineRun
		var st string
		if err := rows.Scan(&r.ID, &r.PipelineID, &r.EventID, &st, &r.ErrorMsg, &r.StartedAt, &r.FinishedAt); err != nil {
			return domain.Event{}, nil, err
		}
		r.Status = domain.RunStatus(st)
		runs = append(runs, r)
	}
	return ev, runs, rows.Err()
}

// GetRun fetches a pipeline run by ID.
func (s *Store) GetRun(ctx context.Context, id uuid.UUID) (domain.PipelineRun, error) {
	const q = `
		SELECT id, pipeline_id, event_id, status, error_msg, started_at, finished_at
		FROM pipeline_runs
		WHERE id = $1`
	var r domain.PipelineRun
	var st string
	err := s.pool.QueryRow(ctx, q, id).Scan(&r.ID, &r.PipelineID, &r.EventID, &st, &r.ErrorMsg, &r.StartedAt, &r.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.PipelineRun{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.PipelineRun{}, err
	}
	r.Status = domain.RunStatus(st)
	return r, nil
}

// UpdateRunStatus updates the status and optional error message of a pipeline run.
func (s *Store) UpdateRunStatus(ctx context.Context, id uuid.UUID, status domain.RunStatus, errMsg string) error {
	var q string
	if status == domain.RunStatusSucceeded || status == domain.RunStatusFailed {
		q = `UPDATE pipeline_runs SET status = $2, error_msg = $3, finished_at = NOW() WHERE id = $1`
	} else {
		q = `UPDATE pipeline_runs SET status = $2, error_msg = $3 WHERE id = $1`
	}
	tag, err := s.pool.Exec(ctx, q, id, string(status), errMsg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// ClaimPendingOutbox claims pending outbox events with SKIP LOCKED and updates delivery outcomes.
func (s *Store) ClaimPendingOutbox(ctx context.Context, batchSize int, fn func(context.Context, []domain.OutboxEvent) []repository.OutboxDispatchOutcome) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const q = `
		SELECT id, aggregate_type, aggregate_id, topic, partition_key, payload, status, attempts, next_attempt_at, last_error, created_at, published_at
		FROM outbox_events
		WHERE status = 'pending' AND next_attempt_at <= NOW()
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED`

	rows, err := tx.Query(ctx, q, batchSize)
	if err != nil {
		return err
	}

	var batch []domain.OutboxEvent
	for rows.Next() {
		var item domain.OutboxEvent
		var st string
		if scanErr := rows.Scan(
			&item.ID, &item.AggregateType, &item.AggregateID, &item.Topic,
			&item.PartitionKey, &item.Payload, &st, &item.Attempts,
			&item.NextAttemptAt, &item.LastError, &item.CreatedAt, &item.PublishedAt,
		); scanErr != nil {
			rows.Close()
			return scanErr
		}
		item.Status = domain.OutboxStatus(st)
		batch = append(batch, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	if len(batch) == 0 {
		return tx.Commit(ctx)
	}

	outcomes := fn(ctx, batch)
	for _, out := range outcomes {
		if out.Published {
			const qPub = `
				UPDATE outbox_events
				SET status = 'published', attempts = attempts + 1, last_error = '', published_at = NOW()
				WHERE id = $1`
			if _, err := tx.Exec(ctx, qPub, out.ID); err != nil {
				return err
			}
			continue
		}
		nextStatus := string(domain.OutboxStatusPending)
		if out.DeadLetter {
			nextStatus = string(domain.OutboxStatusDeadLetter)
		}
		const qFail = `
			UPDATE outbox_events
			SET status = $2, attempts = attempts + 1, next_attempt_at = $3, last_error = $4
			WHERE id = $1`
		if _, err := tx.Exec(ctx, qFail, out.ID, nextStatus, out.NextRetry, out.ErrMsg); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// GetOutboxStats returns counts of outbox messages grouped by status.
func (s *Store) GetOutboxStats(ctx context.Context) (domain.OutboxStats, error) {
	const q = `
		SELECT
			COALESCE(SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'published' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'dead_letter' THEN 1 ELSE 0 END), 0)
		FROM outbox_events`
	var stats domain.OutboxStats
	err := s.pool.QueryRow(ctx, q).Scan(&stats.Pending, &stats.Published, &stats.DeadLetter)
	return stats, err
}

func scanPipeline(row pgx.Row) (domain.Pipeline, error) {
	var p domain.Pipeline
	var stepsRaw []byte
	err := row.Scan(&p.ID, &p.Name, &p.EventType, &stepsRaw, &p.Enabled, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Pipeline{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Pipeline{}, err
	}
	if len(stepsRaw) > 0 {
		if unmErr := json.Unmarshal(stepsRaw, &p.Steps); unmErr != nil {
			return domain.Pipeline{}, fmt.Errorf("unmarshal steps: %w", unmErr)
		}
	}
	return p, nil
}
