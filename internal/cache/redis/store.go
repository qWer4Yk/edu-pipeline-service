// Package redis implements Cache-Aside and idempotency storage backed by Redis.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/qWer4Yk/edu-pipeline-service/internal/domain"
)

// Store implements repository.Cache using Redis.
type Store struct {
	client *goredis.Client
}

// New initializes a Redis client and checks connectivity.
func New(ctx context.Context, addr, password string, db int) (*Store, error) {
	c := goredis.NewClient(&goredis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Store{client: c}, nil
}

// Ping checks Redis connectivity.
func (s *Store) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

// Close closes the underlying Redis client.
func (s *Store) Close() error {
	return s.client.Close()
}

// AcquireIdempotency atomically claims an idempotency key for the given TTL.
func (s *Store) AcquireIdempotency(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.client.SetNX(ctx, "idemp:"+key, "1", ttl).Result()
}

// GetPipelinesByEventType reads cached pipelines for an event type.
func (s *Store) GetPipelinesByEventType(ctx context.Context, eventType string) ([]domain.Pipeline, bool, error) {
	raw, err := s.client.Get(ctx, "pipelines:"+eventType).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var list []domain.Pipeline
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, false, err
	}
	return list, true, nil
}

// SetPipelinesByEventType caches pipelines for an event type with TTL.
func (s *Store) SetPipelinesByEventType(ctx context.Context, eventType string, pipelines []domain.Pipeline, ttl time.Duration) error {
	raw, err := json.Marshal(pipelines)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, "pipelines:"+eventType, raw, ttl).Err()
}

// InvalidateEventType removes cached pipelines for an event type.
func (s *Store) InvalidateEventType(ctx context.Context, eventType string) error {
	return s.client.Del(ctx, "pipelines:"+eventType).Err()
}
