.PHONY: help build test test-race test-integration cover lint run-redis run-api run-worker loadgen up down logs chaos

REDIS_ADDR ?= localhost:6379

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-18s %s\n", $$1, $$2}'

build: ## Build api, worker and loadgen into ./bin
	go build -o bin/ ./cmd/...

test: ## Unit tests (no external deps; includes in-memory crash tests)
	go test ./...

test-race: ## Unit tests with the race detector
	go test -race -count=1 ./...

test-integration: ## Redis contract tests + real SIGKILL test (needs Redis at REDIS_ADDR)
	REDIS_ADDR=$(REDIS_ADDR) go test -tags integration -count=1 -v ./internal/queue/ ./test/integration/

cover: ## Coverage report
	go test -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

lint: ## gofmt + go vet
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	go vet ./...
	go vet -tags integration ./...

run-redis: ## Start only Redis in Docker
	docker run -d --name jp-redis -p 6379:6379 redis:7.4-alpine

run-api: ## Run the API locally
	REDIS_ADDR=$(REDIS_ADDR) go run ./cmd/api

run-worker: ## Run a worker locally (WORKER_ID=w1 METRICS_ADDR=:9102 make run-worker)
	REDIS_ADDR=$(REDIS_ADDR) go run ./cmd/worker

loadgen: ## Enqueue 200 demo payments through the API
	go run ./cmd/loadgen -n 200 -type payment.capture -fail-rate 0.2 -sleep-ms 200

up: ## Start the full stack (Redis, API, 2 workers, Prometheus, Grafana)
	docker compose up --build -d

down: ## Stop the stack and remove volumes
	docker compose down -v

logs: ## Tail worker logs
	docker compose logs -f worker-1 worker-2

chaos: ## Kill a worker mid-batch and verify exactly-once effects
	./scripts/chaos.sh
