// Command server runs the edu-pipeline-service HTTP, gRPC, and worker servers.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/qWer4Yk/edu-pipeline-service/internal/broker/kafka"
	"github.com/qWer4Yk/edu-pipeline-service/internal/cache/redis"
	"github.com/qWer4Yk/edu-pipeline-service/internal/config"
	"github.com/qWer4Yk/edu-pipeline-service/internal/observability"
	"github.com/qWer4Yk/edu-pipeline-service/internal/outbox"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository"
	"github.com/qWer4Yk/edu-pipeline-service/internal/repository/postgres"
	"github.com/qWer4Yk/edu-pipeline-service/internal/service"
	grpctransport "github.com/qWer4Yk/edu-pipeline-service/internal/transport/grpc"
	httptransport "github.com/qWer4Yk/edu-pipeline-service/internal/transport/http"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("service terminated with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := postgres.New(rootCtx, cfg.DatabaseURL, cfg.DBMaxConns, cfg.DBMinConns)
	if err != nil {
		return err
	}
	defer store.Close()

	var cache repository.Cache
	redisStore, err := redis.New(rootCtx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		logger.Warn("redis unavailable, continuing without cache", "addr", cfg.RedisAddr, "error", err)
	} else {
		cache = redisStore
		defer func() { _ = redisStore.Close() }()
	}

	var publisher repository.Publisher
	if cfg.KafkaEnabled {
		publisher = kafka.NewProducer(cfg.KafkaBrokers)
	} else {
		publisher = kafka.NoopPublisher{}
	}
	defer func() { _ = publisher.Close() }()

	metrics := observability.NewMetrics(nil)
	svc := service.NewPipelineService(store, cache, metrics, logger, cfg.KafkaTopicEvents, cfg.WorkerQueueSize)
	svc.StartWorkers(rootCtx, cfg.WorkerCount)

	relay := outbox.NewRelay(
		store,
		publisher,
		metrics,
		logger,
		cfg.OutboxPollInterval,
		cfg.OutboxBatchSize,
		cfg.OutboxMaxAttempts,
		cfg.KafkaTopicDLQ,
	)

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httptransport.NewRouter(svc, metrics, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}
	grpcSrv := grpctransport.NewGRPCServer(svc)

	g, gCtx := errgroup.WithContext(rootCtx)

	g.Go(func() error {
		logger.Info("starting outbox relay", "interval", cfg.OutboxPollInterval, "topic", cfg.KafkaTopicEvents)
		relay.Run(gCtx)
		return nil
	})

	g.Go(func() error {
		logger.Info("starting HTTP server", "addr", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	g.Go(func() error {
		logger.Info("starting gRPC server", "addr", cfg.GRPCAddr)
		return grpcSrv.Serve(grpcLis)
	})

	g.Go(func() error {
		<-gCtx.Done()
		logger.Info("shutdown signal received, draining services")

		shCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		_ = httpSrv.Shutdown(shCtx)
		grpcSrv.GracefulStop()
		_ = svc.Shutdown(shCtx)
		return nil
	})

	return g.Wait()
}
