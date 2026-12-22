# EduPipeline Service

[![CI](https://github.com/qWer4Yk/edu-pipeline-service/actions/workflows/ci.yml/badge.svg)](https://github.com/qWer4Yk/edu-pipeline-service/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Transactional%20Outbox-231F20?logo=apachekafka)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244c5a)
![License](https://img.shields.io/badge/License-MIT-green)

**EduPipeline Service** — отказоустойчивый событийно-ориентированный Go-микросервис для автоматизации учебных и бизнес-воркфлоу с **REST (`chi`)**, **gRPC (`protobuf`)**, **Transactional Outbox** (`SELECT FOR UPDATE SKIP LOCKED` + Kafka + DLQ), **PostgreSQL (`pgxpool` + `goose`)**, **Redis** и **Prometheus**-метриками.

---

## Архитектура

```mermaid
flowchart LR
    Client["Client / LMS"] -->|REST :8080| HTTP["HTTP API (chi)"]
    Client -->|gRPC :9090| GRPC["gRPC Server (Protobuf)"]

    HTTP --> SVC["PipelineService"]
    GRPC --> SVC

    SVC -->|Atomic Tx: events + runs + outbox| PG[("PostgreSQL (pgxpool)")]
    SVC -->|Cache-Aside / Lookup| RD[("Redis")]
    SVC -->|Bounded Queue| WP["Worker Pool"]
    WP -->|Update Run Status| PG

    Relay["Outbox Relay (SKIP LOCKED)"] -->|Poll & Claim| PG
    Relay -->|At-Least-Once| Kafka[("Kafka / Redpanda")]
    Relay -->|MaxAttempts -> DLQ| DLQ[("Kafka DLQ Topic")]

    Prom["Prometheus"] -->|Scrape /metrics| HTTP
```

---

## Ключевые инженерные решения

- **Transactional Outbox + `SELECT FOR UPDATE SKIP LOCKED`:** приём события, создание `pipeline_runs` и запись в `outbox_events` выполняются в **одной транзакции PostgreSQL** — исключена проблема Dual-Write между БД и Kafka.
- **Экспоненциальный Backoff и Dead Letter Queue (DLQ):** при сбоях брокера воркер ретраит публикацию с ростом задержки ($2^n$ сек) и переносит «ядовитые» сообщения в DLQ-топик после `OUTBOX_MAX_ATTEMPTS`.
- **Идемпотентность обработки:** уникальный `idempotency_key` (`Idempotency-Key` в HTTP или поле в gRPC) предотвращает дублирование запусков при повторных доставках от клиентов.
- **Два транспорта:** HTTP REST (`chi` + middleware RequestID, Recoverer, Timeout, Prometheus) и gRPC (`PipelineService` с server reflection).
- **Concurrency и Graceful Shutdown:** ограниченный пул воркеров (`WORKER_COUNT`), единое управление жизненным циклом через `errgroup` и плавная остановка HTTP, gRPC, Outbox Relay и воркеров по `SIGINT`/`SIGTERM`.
- **Observability:** структурированное JSON-логирование (`log/slog`), пробы `/healthz` и `/readyz`, метрики `/metrics` (`edu_pipeline_events_ingested_total`, `edu_pipeline_runs_total`, `edu_pipeline_run_duration_seconds`, `edu_pipeline_outbox_*`).

---

## Структура проекта

```text
├── api/proto/pipeline/v1/   # Контракт gRPC (Protobuf)
├── cmd/server/              # Точка входа, DI и graceful shutdown
├── gen/pipeline/v1/         # Сгенерированный gRPC-код
├── internal/
│   ├── broker/kafka/        # Продюсер Kafka (segmentio/kafka-go)
│   ├── cache/redis/         # Cache-Aside и идемпотентность (go-redis/v9)
│   ├── config/              # Конфигурация из ENV
│   ├── domain/              # Доменные сущности и ошибки
│   ├── observability/       # Prometheus-метрики
│   ├── outbox/              # Transactional Outbox Relay + DLQ
│   ├── repository/postgres/ # PostgreSQL-хранилище (pgxpool + goose)
│   ├── service/             # Бизнес-логика и Worker Pool
│   └── transport/
│       ├── grpc/            # gRPC PipelineService + reflection
│       └── http/            # REST API (chi) + health + /metrics
├── migrations/              # SQL-миграции (embed + goose)
├── Dockerfile               # Multi-stage сборка (alpine non-root)
└── docker-compose.yml       # PostgreSQL + Redis + Redpanda (Kafka) + App
```

---

## Быстрый старт

### 1. Запуск всего кластера в Docker Compose
```bash
docker compose up -d --build
```
Сервис поднимется вместе с **PostgreSQL 16**, **Redis 7** и **Redpanda (Kafka)**:
- REST API & Metrics: `http://localhost:8080`
- gRPC: `localhost:9090`

### 2. Локальные проверки (тесты с `-race`, линтер, сборка)
```bash
make test-race
make lint
make build
```

---

## Примеры API

### Создать пайплайн (`POST /api/v1/pipelines`)
```bash
curl -s -X POST http://localhost:8080/api/v1/pipelines \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Lesson Completion Workflow",
    "event_type": "lesson.completed",
    "steps": [
      {"name": "update-progress", "action": "update_progress"},
      {"name": "save-note", "action": "save_note"}
    ]
  }'
```

### Отправить событие с ключом идемпотентности (`POST /api/v1/events`)
```bash
curl -s -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: lesson-42-user-7" \
  -d '{
    "type": "lesson.completed",
    "source": "lms-core",
    "payload": {"user_id": 7, "lesson_id": 42}
  }'
```

### Проверка здоровья, Outbox и метрик
```bash
curl -s http://localhost:8080/readyz
curl -s http://localhost:8080/api/v1/outbox/stats
curl -s http://localhost:8080/metrics | head -n 20
```

---

## Лицензия

[MIT](LICENSE)
