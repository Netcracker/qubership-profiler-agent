# profiler CLI Makefile
# A command-line client for agents and people; it ships as a binary, not an image.

.PHONY: help build clean test install docker-build archive e2e

BUILD_DIR := build
BINARY_NAME := profiler
# Where `go install` would put the binary: GOBIN, or GOPATH/bin when GOBIN is unset.
GOBIN ?= $(shell go env GOBIN)
ifeq ($(strip $(GOBIN)),)
GOBIN := $(shell go env GOPATH)/bin
endif

help:
	@echo "Available targets:"
	@echo "  build         - Build the profiler binary for this machine into $(BUILD_DIR)/"
	@echo "  install       - Install the profiler binary into GOBIN (default GOPATH/bin)"
	@echo "  clean         - Clean build artifacts"
	@echo "  test          - Run tests"
	@echo "  e2e           - Start a separate copy of the dev stack, seed it with ui-seed, run the CLI end to end, remove it"
	@echo "  docker-build  - No-op: the CLI has no image"
	@echo "  archive       - No-op: the CLI has no deployment archive"

clean:
	@echo "==> Removing old artifacts"
	rm -rf $(BUILD_DIR)

build: clean
	@echo "==> Building $(BINARY_NAME)..."
	CGO_ENABLED=0 go build -o $(BUILD_DIR)/$(BINARY_NAME) .

install:
	@echo "==> Installing $(BINARY_NAME)..."
	CGO_ENABLED=0 go build -o $(GOBIN)/$(BINARY_NAME) .

test:
	@echo "==> Running tests..."
	go test ./...

docker-build:
	@echo "==> profiler-cli has no Docker image; skipping"

archive:
	@echo "==> profiler-cli has no deployment archive; skipping"

# The request-investigation scenario against the docker compose dev stack
# (agent-access plan task 1.7). The stack is rebuilt from this checkout.
# Every compose call names a test-owned project and image tag, so `down -v`
# never removes a developer's dev stack or its volumes, and the build never
# retags the dev stack's profiler-backend:dev image. With the dev stack up,
# the ports clash and `up` fails without touching the dev project.
REPO_ROOT := ../..
E2E_PROJECT := profiler-cli-e2e
COMPOSE := PROFILER_BACKEND_IMAGE=profiler-backend:$(E2E_PROJECT) docker compose -p $(E2E_PROJECT)
COMPOSE_DOWN := cd $(REPO_ROOT) && $(COMPOSE) down -v --remove-orphans
# The readiness probes the smoke tests poll. The collector opens its agent
# listener only after S3 setup and hot-store recovery, and ui-seed dials it
# once, so seeding waits for READY.
COLLECTOR_READY_URL := http://localhost:8081/internal/v1/health/ready
QUERY_READY_URL := http://localhost:8080/api/v1/health/ready
READY_TIMEOUT_SECONDS := 120

# One shell runs the whole lifecycle: the EXIT trap stops the stack whether
# startup, seeding, or the test fails, and the shell keeps the failing status.
# A readiness timeout prints the probe's last answer and the stack's logs
# first, because the trap removes the containers that hold them.
e2e:
	$(COMPOSE_DOWN)
	@trap '$(COMPOSE_DOWN)' EXIT; set -e; \
	(cd $(REPO_ROOT) && $(COMPOSE) up --build -d); \
	for url in $(COLLECTOR_READY_URL) $(QUERY_READY_URL); do \
		echo "==> Waiting for $$url"; \
		deadline=$$(($$(date +%s) + $(READY_TIMEOUT_SECONDS))); \
		until curl -fs --max-time 5 -o /dev/null "$$url"; do \
			if [ "$$(date +%s)" -ge "$$deadline" ]; then \
				echo "$$url is not READY after $(READY_TIMEOUT_SECONDS)s; its last answer:" >&2; \
				curl -s --max-time 5 "$$url" >&2 || true; echo >&2; \
				(cd $(REPO_ROOT) && $(COMPOSE) logs --tail 100) >&2 || true; \
				exit 1; \
			fi; \
			sleep 1; \
		done; \
	done; \
	(cd $(REPO_ROOT) && go run ./tools/ui-seed); \
	PROFILER_URL=http://localhost:8080 go test -tags e2e -count=1 -run E2E -v ./cmd/
