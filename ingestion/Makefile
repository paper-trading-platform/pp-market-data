.PHONY: test test-memory test-integration bench lint build

# Pinned so a lint run gives the same answer everywhere. golangci-lint is a GPL-3.0 dev tool,
# run as a separate program and never linked into our code (docs/agent/conventions/go.md).
GOLANGCI_LINT_VERSION ?= v2.15.0

# The gate. -short skips the 1 GiB constant-memory test, which is too slow under the race
# detector (minutes); run it with `make test-memory`.
test:
	go test -race -short ./...

# Builds a dataset of more than 1 GiB in a temp dir and streams it (about a minute, no -race).
test-memory:
	go test -run TestConstantMemory -count=1 -v ./internal/reader/

# The integration tests: the sample read from the dev stack's SeaweedFS (needs the S3_ACCESS_KEY and
# S3_SECRET_KEY of deploy/compose/.env in the environment), and the producer, the DLQ and the replay
# control against its Kafka (localhost:29092, or KAFKA_BROKERS). The stack must be up.
test-integration:
	go test -tags integration -count=1 -v ./...

# The load mode's throughput check (E13.1): the multiplication and encoding with a sink that
# acknowledges at once, no Kafka. Fails below 100,000 ticks per second. Run it without -race.
bench:
	go test -run '^$$' -bench LoadMode -benchtime 3s ./internal/publish/

build:
	go build -o bin/ingestion ./cmd/ingestion

lint:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed on:"; gofmt -l .; exit 1; }
	go vet ./...
	go vet -tags integration ./...
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run
