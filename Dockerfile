# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder

WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /out/edu-pipeline-service ./cmd/server

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 appuser

WORKDIR /app
COPY --from=builder /out/edu-pipeline-service /app/edu-pipeline-service

USER appuser
EXPOSE 8080 9090

ENTRYPOINT ["/app/edu-pipeline-service"]
