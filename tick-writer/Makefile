.PHONY: test test-integration test-e2e lint build image

# Pinned so a lint run gives the same answer everywhere. golangci-lint is a GPL-3.0 dev tool,
# run as a separate program and never linked into our code (docs/agent/conventions/go.md).
GOLANGCI_LINT_VERSION ?= v2.15.0

# The gate. The database tests start a throwaway TimescaleDB container with the Docker CLI (the
# image of the dev stack), so Docker must be running; `go test -short ./...` skips them.
test:
	go test -race -count=1 ./...

# Against the dev stack's Kafka (localhost:29092, or KAFKA_BROKERS); `make up` in deploy/ first.
# internal/latest starts its own throwaway Valkey with Docker unless VALKEY_ADDR is set.
test-integration:
	go test -tags integration -count=1 -timeout 15m ./internal/consume/ ./internal/latest/ ./internal/quality/

# The end-to-end replay proof (E3.6): builds ingestion and tick-writer, starts TimescaleDB, Valkey and Kafka as throwaway containers, kills the
# writer part-way. About 2 minutes per run; Docker must be running.
test-e2e:
	go test -tags e2e -count=1 -timeout 30m -v ./tests/replay/

image:
	docker build -t pp/tick-writer:dev .

build:
	go build -o bin/tick-writer ./cmd/tick-writer

lint:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed on:"; gofmt -l .; exit 1; }
	go vet ./...
	go vet -tags integration ./...
	go vet -tags e2e ./...
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run
