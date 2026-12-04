# Video Ingestion Pipeline
# Written for GNU Make 3.81 (the macOS default) and newer.

MODULE  := github.com/phantomsk/video-ingestion-pipeline
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null)
LDFLAGS := -s -w \
	-X $(MODULE)/internal/buildinfo.Version=$(VERSION) \
	-X $(MODULE)/internal/buildinfo.Commit=$(COMMIT)

CMDS := $(notdir $(wildcard cmd/*))

COMPOSE := VERSION=$(VERSION) COMMIT=$(COMMIT) docker compose -f deploy/compose.yaml
N ?= 10

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Compile all packages and build binaries into bin/
	go build ./...
	@for c in $(CMDS); do \
		echo "go build -o bin/$$c ./cmd/$$c"; \
		go build -ldflags "$(LDFLAGS)" -o bin/$$c ./cmd/$$c || exit 1; \
	done

.PHONY: test
test: ## Run unit tests with the race detector
	go test -race -count=1 ./...

.PHONY: itest
itest: ## Run integration tests (needs a running Docker daemon)
	go test -race -count=1 -tags integration ./...

.PHONY: crashtest
crashtest: ## Kill -9 an agent 50 times, then verify nothing was lost (needs Docker)
	go test -count=1 -tags integration -run TestAgentSurvivesKill9 -v ./internal/integration/

.PHONY: cover
cover: ## Run unit tests and open a coverage report
	go test -race -count=1 -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...

.PHONY: fmt
fmt: ## Format code (gofmt + goimports)
	golangci-lint fmt ./...

.PHONY: vet
vet: ## Run go vet, including tagged files
	go vet -tags integration,chaos,failpoint ./...

.PHONY: proto
proto: ## Lint protobuf files and regenerate Go code into gen/
	buf lint
	buf generate

.PHONY: tidy
tidy: ## Tidy go.mod and go.sum
	go mod tidy

.PHONY: check
check: vet lint test ## Everything CI runs on every push

.PHONY: testvideo
testvideo: ## Generate the synthetic test video in testdata/
	./scripts/gen-testvideo.sh

.PHONY: testsegments
testsegments: testvideo ## Cut the test video into 4 s segments for synthetic cameras
	./scripts/cut-segments.sh

.PHONY: up
up: testsegments ## Build images and start the stack; waits until it is healthy
	$(COMPOSE) up -d --build --wait
	@echo "Grafana http://localhost:3000  Prometheus http://localhost:9090  SeaweedFS http://localhost:9333"

.PHONY: fleet
fleet: testsegments ## Run N synthetic cameras (default 10): make fleet N=50
	CAMERAS=$(N) $(COMPOSE) up -d --build --wait agent

.PHONY: verify
verify: ## Check every recorded segment is stored: make verify [ARGS=-deep]
	$(COMPOSE) run --rm verifier verifier -state /var/lib/vip-agent $(ARGS)

.PHONY: down
down: ## Stop the stack, keeping stored data
	$(COMPOSE) down

.PHONY: reset
reset: ## Stop the stack and DELETE stored segments, agent queues, and metrics
	$(COMPOSE) down -v

.PHONY: ps
ps: ## Show stack status
	$(COMPOSE) ps

.PHONY: logs
logs: ## Follow gateway and agent logs
	$(COMPOSE) logs -f gateway agent

.PHONY: psql
psql: ## Open psql on the stack's database
	$(COMPOSE) exec postgres psql -U vip -d vip

.PHONY: clean
clean: ## Remove build output and generated test media
	rm -rf bin/ coverage.out testdata/*.ts testdata/segments/
