.PHONY: all proto build run test test-race lint cover docker-up docker-down clean

APP_NAME := edu-pipeline-service
BIN_DIR := bin

all: lint test-race build

proto:
	@mkdir -p gen/pipeline/v1
	@PATH="$$PATH:$$(go env GOPATH)/bin" protoc \
		--proto_path=api/proto \
		--go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative \
		api/proto/pipeline/v1/pipeline.proto

build:
	@mkdir -p $(BIN_DIR)
	@CGO_ENABLED=0 go build -ldflags="-w -s" -o $(BIN_DIR)/$(APP_NAME) ./cmd/server

run:
	@go run ./cmd/server

test:
	@go test -v ./...

test-race:
	@go test -race -count=1 ./...

cover:
	@go test -race -coverprofile=coverage.out ./...
	@go tool cover -func=coverage.out

lint:
	@PATH="$$PATH:$$(go env GOPATH)/bin" golangci-lint run ./...

docker-up:
	@docker compose up -d --build

docker-down:
	@docker compose down -v

clean:
	@rm -rf $(BIN_DIR) coverage.out coverage.html
