// Package config loads and validates service configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration loaded from environment variables.
type Config struct {
	AppName string
	AppEnv  string
	LogLevel string

	HTTPAddr string
	GRPCAddr string

	DatabaseURL string
	DBMaxConns  int32
	DBMinConns  int32

	RedisAddr     string
	RedisPassword string
	RedisDB       int

	KafkaBrokers       []string
	KafkaTopicEvents   string
	KafkaTopicDLQ      string
	KafkaEnabled       bool
	OutboxPollInterval time.Duration
	OutboxBatchSize    int
	OutboxMaxAttempts  int

	WorkerCount     int
	WorkerQueueSize int
	ShutdownTimeout time.Duration
}

// Load reads service configuration from environment variables with sane local defaults.
func Load() (*Config, error) {
	httpPort := getEnv("APP_PORT", "8080")
	grpcPort := getEnv("GRPC_PORT", "9090")

	dbURL := getEnv("DATABASE_URL", "")
	if dbURL == "" {
		user := getEnv("POSTGRES_USER", "postgres")
		pass := getEnv("POSTGRES_PASSWORD", "postgres")
		host := getEnv("POSTGRES_HOST", "localhost")
		port := getEnv("POSTGRES_PORT", "5432")
		db := getEnv("POSTGRES_DB", "edu_pipeline")
		dbURL = fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", user, pass, host, port, db)
	}

	redisAddr := getEnv("REDIS_ADDR", "")
	if redisAddr == "" {
		redisAddr = fmt.Sprintf("%s:%s", getEnv("REDIS_HOST", "localhost"), getEnv("REDIS_PORT", "6379"))
	}

	brokersRaw := getEnv("KAFKA_BROKERS", "localhost:9092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		b = strings.TrimSpace(b)
		if b != "" {
			brokers = append(brokers, b)
		}
	}

	cfg := &Config{
		AppName:            getEnv("APP_NAME", "edu-pipeline-service"),
		AppEnv:             getEnv("APP_ENV", "local"),
		LogLevel:           getEnv("LOG_LEVEL", "info"),
		HTTPAddr:           ":" + httpPort,
		GRPCAddr:           ":" + grpcPort,
		DatabaseURL:        dbURL,
		DBMaxConns:         int32(getEnvInt("DB_MAX_CONNS", 16)),
		DBMinConns:         int32(getEnvInt("DB_MIN_CONNS", 2)),
		RedisAddr:          redisAddr,
		RedisPassword:      getEnv("REDIS_PASSWORD", ""),
		RedisDB:            getEnvInt("REDIS_DB", 0),
		KafkaBrokers:       brokers,
		KafkaTopicEvents:   getEnv("KAFKA_TOPIC_EVENTS", "edu.pipeline.events"),
		KafkaTopicDLQ:      getEnv("KAFKA_TOPIC_DLQ", "edu.pipeline.events.dlq"),
		KafkaEnabled:       getEnvBool("KAFKA_ENABLED", true),
		OutboxPollInterval: getEnvDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),
		OutboxBatchSize:    getEnvInt("OUTBOX_BATCH_SIZE", 50),
		OutboxMaxAttempts:  getEnvInt("OUTBOX_MAX_ATTEMPTS", 5),
		WorkerCount:        getEnvInt("WORKER_COUNT", 4),
		WorkerQueueSize:    getEnvInt("WORKER_QUEUE_SIZE", 256),
		ShutdownTimeout:    getEnvDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
	}

	if cfg.WorkerCount <= 0 {
		return nil, fmt.Errorf("WORKER_COUNT must be positive, got %d", cfg.WorkerCount)
	}
	if cfg.OutboxBatchSize <= 0 {
		return nil, fmt.Errorf("OUTBOX_BATCH_SIZE must be positive, got %d", cfg.OutboxBatchSize)
	}
	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
