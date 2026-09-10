# EduPipeline Service

**EduPipeline Service** is a Go backend service for automating learning workflows using pipelines.

The service receives events, processes them through configurable pipelines, and performs actions such as note-taking, personal knowledge base maintenance, task execution, notifications, and external API calls.

> Status: MVP in development.

---

## What this project does

EduPipeline Service is designed to automate educational and learning-related processes.

Examples of workflows:

- a student completes a lesson, and the service updates progress;
- a lecture note is created, and the service stores it in a personal knowledge base;
- a deadline is approaching, and the service sends a reminder;
- a task is submitted, and the service starts a review or validation pipeline;
- a user enrolls in a course, and the service assigns access and sends onboarding messages.

The main idea is to represent such scenarios as configurable pipelines triggered by events.

---

## Key features

- Event-driven architecture
- Configurable automation pipelines
- Pipeline execution history
- Background task processing
- REST API for managing entities and pipelines
- Retry and error handling support
- Idempotent event processing
- Docker-based local environment
- Structured logging
- Health checks

---

## Use cases

- learning process automation
- automatic note processing
- personal knowledge base maintenance
- task creation and tracking
- deadline reminders
- course enrollment workflows
- progress tracking
- integration with external educational services

---

## Tech stack

| Component | Technology |
|---|---|
| Language | Go |
| HTTP router | chi |
| Database | PostgreSQL |
| Queue / background tasks | Redis |
| Local environment | Docker, Docker Compose |
| Logging | log/slog |
| Configuration | environment variables |

---

## Architecture

```mermaid
flowchart LR
    Client[Client / External System] --> API[REST API]
    API --> DB[(PostgreSQL)]
    API --> Queue[(Redis)]
    Queue --> Worker[Worker]
    Worker --> DB
    Worker --> Integrations[External Services]
