.PHONY: test test-memory test-integration lint build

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

# Reads the valid sample back from the dev stack's SeaweedFS. Needs the stack up and
# S3_ACCESS_KEY / S3_SECRET_KEY from deploy/compose/.env in the environment (see the test).
test-integration:
	go test -tags integration -count=1 -v ./internal/reader/

build:
	go build -o bin/ingestion ./cmd/ingestion

lint:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed on:"; gofmt -l .; exit 1; }
	go vet ./...
	go vet -tags integration ./...
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run
