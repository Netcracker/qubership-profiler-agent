# Cloud Profiler Root Makefile
# Orchestrates builds for all applications and deployment components

.PHONY: help build-all clean-all test-all docker-build-all archive-all \
	apps tools charts examples delivery agent \
	agent-build agent-test agent-clean \
	apps-build apps-clean apps-test apps-docker apps-archive \
	tools-build tools-clean tools-test tools-docker tools-archive \
	charts-build charts-clean \
	examples-build examples-clean \
	delivery-build delivery-clean \
	ui-dev ui-dev-mock ui-test ui-typecheck ui-build

# Variables
APPS_DIR := apps
TOOLS_DIR := tools
CHARTS_DIR := deploy/charts
EXAMPLES_DIR := apps/examples
# The examples that build; the others fail in Maven on dependencies that later versions dropped
EXAMPLES ?= quarkus-3-vertx-resteasy spring-boot-3-undertow spring-boot-4-tomcat
DELIVERY_DIR := delivery
GRADLEW ?= ./gradlew

# Application names (production components)
APPS := dumps-collector profiler-backend

# Tool names (development/support tools)
TOOLS := load-generator migration profiler-cli

# Default target
help:
	@echo "Cloud Profiler - Complete Build System"
	@echo "======================================"
	@echo ""
	@echo "Main targets:"
	@echo "  build-all        - Build everything (agent, apps, tools, charts, examples, delivery)"
	@echo "  clean-all        - Clean all build artifacts"
	@echo "  test-all         - Run all tests"
	@echo "  docker-build-all - Build all Docker images"
	@echo "  archive-all      - Create all deployment archives"
	@echo ""
	@echo "Component targets:"
	@echo "  agent            - Build the Java agent (Gradle)"
	@echo "  apps             - Build all applications"
	@echo "  tools            - Build all tools"
	@echo "  charts           - Build/validate Helm charts"
	@echo "  examples         - Build example applications"
	@echo "  delivery         - Build delivery package"
	@echo ""
	@echo "Java agent targets:"
	@echo "  agent-build      - Assemble every Gradle project"
	@echo "  agent-test       - Run Gradle checks (tests and static analysis)"
	@echo "  agent-clean      - Clean Gradle build outputs"
	@echo ""
	@echo "Individual app targets:"
	@for app in $(APPS); do \
		echo "  $$app-build        - Build $$app application"; \
		echo "  $$app-clean        - Clean $$app build artifacts"; \
		echo "  $$app-test         - Run $$app tests"; \
		echo "  $$app-docker       - Build $$app Docker image"; \
		echo "  $$app-archive      - Create $$app deployment archive"; \
	done
	@echo ""
	@echo "Individual tool targets:"
	@for tool in $(TOOLS); do \
		echo "  $$tool-build        - Build $$tool"; \
		echo "  $$tool-clean        - Clean $$tool build artifacts"; \
		echo "  $$tool-test         - Run $$tool tests"; \
		echo "  $$tool-docker       - Build $$tool Docker image"; \
		echo "  $$tool-archive      - Create $$tool deployment archive"; \
	done
	@echo ""
	@echo "UI targets (apps/ui; see make -C apps/ui help):"
	@echo "  ui-dev-mock      - Run the UI locally against the MSW mock, no backend needed"
	@echo "  ui-dev           - Run the UI locally against a query at VITE_QUERY_URL (default :8080)"
	@echo "  ui-test          - Run the UI tests"
	@echo "  ui-typecheck     - Type-check the UI"
	@echo "  ui-build         - Build the UI bundle the query binary embeds"
	@echo ""
	@echo "Utility targets:"
	@echo "  help-apps         - Show help for apps build system"
	@echo "  help-tools        - Show help for tools build system"
	@echo "  help-<app>        - Show help for specific app (e.g., help-profiler-backend)"
	@echo "  help-<tool>       - Show help for specific tool (e.g., help-migration)"

# Build everything
build-all: agent-build apps-build tools-build charts-build examples-build delivery-build
	@echo "==> All components built successfully!"

# Clean everything
clean-all: agent-clean apps-clean tools-clean charts-clean examples-clean delivery-clean
	@echo "==> All build artifacts cleaned!"

# Run all tests
test-all: agent-test apps-test tools-test
	@echo "==> All tests completed!"

# Build all Docker images
docker-build-all: apps-docker tools-docker
	@echo "==> All Docker images built successfully!"

# Create all deployment archives
archive-all: apps-archive tools-archive
	@echo "==> All deployment archives created successfully!"

# =============================================================================
# JAVA AGENT TARGETS
# =============================================================================

# The Gradle build at the repository root owns everything under apps/agent/.
# These targets only dispatch to it.
agent: agent-build

agent-build:
	@echo "==> Building the Java agent..."
	$(GRADLEW) assemble

agent-test:
	@echo "==> Running Java agent checks..."
	$(GRADLEW) check

agent-clean:
	@echo "==> Cleaning Java agent build outputs..."
	$(GRADLEW) clean

# =============================================================================
# APPS TARGETS
# =============================================================================

# Build all applications
apps: apps-build

apps-build:
	@echo "==> Building all applications..."
	$(MAKE) -C $(APPS_DIR) build-all

apps-clean:
	@echo "==> Cleaning all application build artifacts..."
	$(MAKE) -C $(APPS_DIR) clean-all

apps-test:
	@echo "==> Running all application tests..."
	$(MAKE) -C $(APPS_DIR) test-all

apps-docker:
	@echo "==> Building all application Docker images..."
	$(MAKE) -C $(APPS_DIR) docker-build-all

apps-archive:
	@echo "==> Creating all application deployment archives..."
	$(MAKE) -C $(APPS_DIR) archive-all

# =============================================================================
# TOOLS TARGETS
# =============================================================================

# Build all tools
tools: tools-build

tools-build:
	@echo "==> Building all tools..."
	$(MAKE) -C $(TOOLS_DIR) build-all

tools-clean:
	@echo "==> Cleaning all tool build artifacts..."
	$(MAKE) -C $(TOOLS_DIR) clean-all

tools-test:
	@echo "==> Running all tool tests..."
	$(MAKE) -C $(TOOLS_DIR) test-all

tools-docker:
	@echo "==> Building all tool Docker images..."
	$(MAKE) -C $(TOOLS_DIR) docker-build-all

tools-archive:
	@echo "==> Creating all tool deployment archives..."
	$(MAKE) -C $(TOOLS_DIR) archive-all

# =============================================================================
# INDIVIDUAL COMPONENT TARGETS
# =============================================================================

# Individual app targets
dumps-collector-build:
	@echo "==> Building dumps-collector..."
	$(MAKE) -C $(APPS_DIR)/dumps-collector build

load-generator-build:
	@echo "==> Building load-generator..."
	$(MAKE) -C $(TOOLS_DIR)/load-generator build

migration-build:
	@echo "==> Building migration..."
	$(MAKE) -C $(TOOLS_DIR)/migration build

profiler-cli-build:
	@echo "==> Building profiler-cli..."
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli build

profiler-backend-build:
	@echo "==> Building profiler-backend..."
	$(MAKE) -C $(APPS_DIR)/profiler-backend build

dumps-collector-clean:
	@echo "==> Cleaning dumps-collector..."
	$(MAKE) -C $(APPS_DIR)/dumps-collector clean

load-generator-clean:
	@echo "==> Cleaning load-generator..."
	$(MAKE) -C $(TOOLS_DIR)/load-generator clean

migration-clean:
	@echo "==> Cleaning migration..."
	$(MAKE) -C $(TOOLS_DIR)/migration clean

profiler-cli-clean:
	@echo "==> Cleaning profiler-cli..."
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli clean

profiler-backend-clean:
	@echo "==> Cleaning profiler-backend..."
	$(MAKE) -C $(APPS_DIR)/profiler-backend clean

dumps-collector-test:
	@echo "==> Testing dumps-collector..."
	$(MAKE) -C $(APPS_DIR)/dumps-collector test

load-generator-test:
	@echo "==> Testing load-generator..."
	$(MAKE) -C $(TOOLS_DIR)/load-generator test

migration-test:
	@echo "==> Testing migration..."
	$(MAKE) -C $(TOOLS_DIR)/migration test

profiler-cli-test:
	@echo "==> Testing profiler-cli..."
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli test

profiler-backend-test:
	@echo "==> Testing profiler-backend..."
	$(MAKE) -C $(APPS_DIR)/profiler-backend test

dumps-collector-docker:
	@echo "==> Building Docker image for dumps-collector..."
	$(MAKE) -C $(APPS_DIR)/dumps-collector docker-build

load-generator-docker:
	@echo "==> Building Docker image for load-generator..."
	$(MAKE) -C $(TOOLS_DIR)/load-generator docker-build

migration-docker:
	@echo "==> Building Docker image for migration..."
	$(MAKE) -C $(TOOLS_DIR)/migration docker-build

profiler-cli-docker:
	@echo "==> Building Docker image for profiler-cli..."
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli docker-build

profiler-backend-docker:
	@echo "==> Building Docker image for profiler-backend..."
	$(MAKE) -C $(APPS_DIR)/profiler-backend docker-build

dumps-collector-archive:
	@echo "==> Creating archive for dumps-collector..."
	$(MAKE) -C $(APPS_DIR)/dumps-collector archive

load-generator-archive:
	@echo "==> Creating archive for load-generator..."
	$(MAKE) -C $(TOOLS_DIR)/load-generator archive

migration-archive:
	@echo "==> Creating archive for migration..."
	$(MAKE) -C $(TOOLS_DIR)/migration archive

profiler-cli-archive:
	@echo "==> Creating archive for profiler-cli..."
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli archive

profiler-backend-archive:
	@echo "==> Creating archive for profiler-backend..."
	$(MAKE) -C $(APPS_DIR)/profiler-backend archive


# =============================================================================
# UI TARGETS
# =============================================================================

UI_DIR := $(APPS_DIR)/ui

ui-dev-mock:
	$(MAKE) -C $(UI_DIR) dev-mock

ui-dev:
	$(MAKE) -C $(UI_DIR) dev

ui-test:
	$(MAKE) -C $(UI_DIR) test

ui-typecheck:
	$(MAKE) -C $(UI_DIR) typecheck

ui-build:
	$(MAKE) -C $(UI_DIR) build

# =============================================================================
# SMOKE TEST (docker-compose stack: collector + query + SeaweedFS)
# =============================================================================

.PHONY: smoke
smoke:
	@echo "==> Starting the dev stack..."
	docker compose down -v --remove-orphans
	docker compose up --build -d
	@echo "==> Running the end-to-end smoke test..."
	@status=0; go test -tags smoke -count=1 -timeout 20m -v ./libs/tests/smoke/... || status=$$?; \
	docker compose down -v --remove-orphans; \
	exit $$status

# Real-agent E2E: drives the ACTUAL Java profiler agent (built from this repo,
# needs a JDK + Gradle) against the same dev stack and asserts the adversarial
# method/param strings round-trip byte-exact. This is the acceptance gate for
# the decoder fixes and now PASSES: it verifies a real agent's Unicode strings
# (CJK/Hangul code units and a non-BMP emoji surrogate pair) round-trip
# byte-exact through dictionary words and inline param values, and that
# dictionary ids — including one assigned to an empty word — stay aligned
# with what the agent sent; see libs/tests/smoke_realagent and
# scripts/e2e-realagent/README.md.
.PHONY: smoke-realagent
smoke-realagent: smoke-realagent-build
	@echo "==> Starting the dev stack..."
	docker compose down -v --remove-orphans
	docker compose up --build -d
	@echo "==> Running the real-agent E2E test..."
	@status=0; SKIP_BUILD=1 go test -tags smoke_realagent -count=1 -timeout 20m -v ./libs/tests/smoke_realagent/... || status=$$?; \
	docker compose down -v --remove-orphans; \
	exit $$status

# The artifacts smoke-realagent runs: the installer unpacked into
# apps/agent/installer-zip-test/build/profiler-home (the lib/ + config/ layout of
# a deployed agent) and the adversarial test-app jar.
.PHONY: smoke-realagent-build
smoke-realagent-build:
	@echo "==> Building the Java agent and the test-app jar..."
	$(GRADLEW) --quiet :installer-zip-test:extractInstaller :test-app:jar

# Real-agent v3.1.3 E2E: the regression gate for the "gc" stream compatibility
# fix. Downloads the ACTUAL v3.1.3 Java agent release from Maven Central
# (v3.1.4 removed the "gc" stream this test exercises, so HEAD can't
# reproduce it) against the same dev stack and asserts its calls land in
# /api/v1/calls; see libs/tests/smoke_realagent/realagent_v313_test.go and
# ../scripts/e2e-realagent/README.md. Kept separate from smoke-realagent: it
# fetches a released old version instead of building HEAD.
.PHONY: smoke-realagent-v313
smoke-realagent-v313:
	@echo "==> Starting the dev stack..."
	docker compose down -v --remove-orphans
	docker compose up --build -d
	@echo "==> Running the real-agent v3.1.3 E2E test (fetches the v3.1.3 Java agent from Maven Central)..."
	@status=0; go test -tags smoke_realagent_v313 -count=1 -timeout 20m -v ./libs/tests/smoke_realagent/... || status=$$?; \
	docker compose down -v --remove-orphans; \
	exit $$status

# Pure-Go adversarial decoder gate: the no-JDK, no-docker counterpart of
# smoke-realagent. The wire helpers now emit faithful UTF-16, so they exercise
# the same round-trip of Unicode strings and dictionary id alignment as
# smoke-realagent, without building the Java agent or bringing the stack up.
# Like smoke-realagent it now PASSES.
.PHONY: adversarial
adversarial:
	@echo "==> Running the pure-Go adversarial decoder gate..."
	go test -tags adversarial -count=1 -v ./libs/tests/adversarial/...

# Collector smoke for the gateway (libs/tests/gateway): the test Collector
# image with both extensions, the dumps-collector image, and the diagtools
# binary, then the smoke test against them. Needs Docker, Helm, and cgo for
# diagtools. The image build needs the agent installer, which the smoke never
# downloads, so an empty file stands in when Gradle has not built it. The
# target removes that file when the build ends or is interrupted, unless
# Gradle has written the real installer over it in the meantime.
GATEWAY_SMOKE_DUMPS_IMAGE ?= gateway-smoke/dumps-collector:dev
GATEWAY_SMOKE_DIAGTOOLS ?= /tmp/gateway-smoke/diagtools
INSTALLER_ZIP := apps/agent/installer/build/docker/installer.zip

.PHONY: smoke-gateway smoke-gateway-build load-gateway
smoke-gateway-build:
	$(MAKE) -C apps/gateway otelcol-gateway-image
	cd apps/agent/diagtools && go build -o $(GATEWAY_SMOKE_DIAGTOOLS) .
	stub=; if [ ! -e $(INSTALLER_ZIP) ]; then \
		mkdir -p $(dir $(INSTALLER_ZIP)) && : > $(INSTALLER_ZIP) && stub=1; \
	fi; \
	trap 'if [ -n "$$stub" ] && [ ! -s $(INSTALLER_ZIP) ]; then rm -f $(INSTALLER_ZIP); fi' EXIT; \
	trap 'exit 130' INT TERM; \
	docker build -f apps/dumps-collector/Dockerfile -t $(GATEWAY_SMOKE_DUMPS_IMAGE) .

smoke-gateway: smoke-gateway-build
	GATEWAY_SMOKE_DUMPS_IMAGE=$(GATEWAY_SMOKE_DUMPS_IMAGE) GATEWAY_SMOKE_DIAGTOOLS=$(GATEWAY_SMOKE_DIAGTOOLS) \
		go test -tags smoke_gateway -count=1 -timeout 20m -v ./libs/tests/gateway/...

# The 10 GB upload test of the gateway, a release check (plan §14.5), after
# the in-process per-upload memory test, run without -race.
load-gateway:
	cd apps/gateway && go test -count=1 -run TestConcurrentUploadsCostLessThan128KiBEach ./internal/dumps/
	$(MAKE) -C apps/gateway otelcol-gateway-image
	go test -tags load -count=1 -timeout 60m -v ./libs/tests/gateway/...

# In-cluster smoke on kind (CI target). For OrbStack localdev:
#   make kind-smoke KIND_CONTEXT=orbstack KIND_SKIP_LOAD=1
.PHONY: kind-smoke
kind-smoke:
	deploy/kind/kind-smoke.sh

# Render the backend chart with monitoring and MCP enabled, and the gateway
# and load-generator charts with both default and optional features. Validate the manifests with
# kubeconform using a local binary or Docker and CRD schemas from Datree.
.PHONY: helm-lint
helm-lint:
	@echo "==> helm lint deploy/charts/profiler-backend..."
	helm dependency update deploy/charts/profiler-backend
	helm lint deploy/charts/profiler-backend
	@echo "==> Rendering with monitoring enabled and validating with kubeconform..."
	@rm -rf .helm-render
	helm template profiler-backend deploy/charts/profiler-backend \
		-f deploy/kind/values-kind.yaml \
		--set metrics.serviceMonitor.enabled=true \
		--set metrics.prometheusRule.enabled=true \
		--set mcp.enabled=true \
		--output-dir .helm-render
	@echo "==> helm lint deploy/charts/gateway..."
	helm lint deploy/charts/gateway --set image.tag=lint
	helm template gateway deploy/charts/gateway --set image.tag=lint \
		--output-dir .helm-render/gateway-default
	helm template gateway deploy/charts/gateway --set image.tag=lint \
		--set metrics.serviceMonitor.enabled=true \
		--set dumps.enabled=true \
		--set tcp.enabled=true \
		--output-dir .helm-render/gateway-all
	@echo "==> helm lint tools/load-generator/charts/cdt-load-generator..."
	@# The chart has no default image (deployment.image is required), so
	@# every render below supplies one; the feature settings are the defaults
	@# unless set. helm unittest in the chart's tests/ checks what each
	@# combination renders.
	helm lint tools/load-generator/charts/cdt-load-generator --set deployment.image=lint
	helm template cdt-load-generator tools/load-generator/charts/cdt-load-generator \
		--set deployment.image=lint \
		--output-dir .helm-render/load-generator-default
	helm template cdt-load-generator tools/load-generator/charts/cdt-load-generator \
		--set mode=constant --set workload.profile=baseline \
		--output-dir .helm-render/load-generator-constant
	@# The stand's shape: remote write by endpoint, a ServiceMonitor because the
	@# cluster serves the CRD, no Ingress.
	helm template cdt-load-generator tools/load-generator/charts/cdt-load-generator \
		--set deployment.image=lint \
		--set deployment.envRW.K6_PROMETHEUS_RW_SERVER_URL=http://vmsingle:8429/api/v1/write \
		--api-versions monitoring.coreos.com/v1/ServiceMonitor \
		--output-dir .helm-render/load-generator-stand
	helm template cdt-load-generator tools/load-generator/charts/cdt-load-generator \
		--set deployment.image=lint \
		--set global.prometheusRW=true \
		--set deployment.envRW.K6_PROMETHEUS_RW_SERVER_URL=http://vmsingle:8429/api/v1/write \
		--set deployment.secretEnvRW.K6_PROMETHEUS_RW_USERNAME=lint \
		--set deployment.secretEnvRW.K6_PROMETHEUS_RW_PASSWORD=lint \
		--set serviceMonitor.enabled=true \
		--set ingress.enabled=true --set ingress.host=lint.example.com \
		--output-dir .helm-render/load-generator-all
	@if command -v kubeconform >/dev/null 2>&1; then \
		kubeconform -strict -summary \
			-schema-location default \
			-schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
			.helm-render; \
	else \
		docker run --rm -v "$(CURDIR)/.helm-render:/manifests:ro" ghcr.io/yannh/kubeconform:latest \
			-strict -summary \
			-schema-location default \
			-schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
			/manifests; \
	fi
	@rm -rf .helm-render

# promtool unit tests over the alert rules the PrometheusRule ships.
.PHONY: rules-test
rules-test:
	@if command -v promtool >/dev/null 2>&1; then \
		promtool test rules deploy/charts/profiler-backend/tests/prometheus/rules_test.yaml; \
	else \
		docker run --rm -v "$(CURDIR)/deploy/charts/profiler-backend:/chart:ro" \
			--entrypoint promtool prom/prometheus:latest \
			test rules /chart/tests/prometheus/rules_test.yaml; \
	fi

# =============================================================================
# CHARTS TARGETS
# =============================================================================

# Build/validate Helm charts
charts: charts-build

charts-build:
	@echo "==> Validating Helm charts..."
	@if command -v helm >/dev/null 2>&1; then \
		for chart in $(CHARTS_DIR)/*; do \
			if [ -d "$$chart" ] && [ -f "$$chart/Chart.yaml" ]; then \
				echo "Validating chart: $$(basename $$chart)"; \
				helm dependency update "$$chart" || exit 1; \
				helm lint "$$chart" || exit 1; \
			fi; \
		done; \
		echo "==> All Helm charts validated successfully!"; \
	else \
		echo "Warning: Helm not found, skipping chart validation"; \
	fi

charts-clean:
	@echo "==> Cleaning Helm chart artifacts..."
	@find $(CHARTS_DIR) -name "*.tgz" -delete || true
	@echo "==> Helm chart artifacts cleaned!"

# =============================================================================
# EXAMPLES TARGETS
# =============================================================================

# Build example applications with Maven. Their images need the agent installer in
# apps/examples/target and base images from a private registry, so run
# apps/examples/build.sh to build those.
examples: examples-build

examples-build:
	@echo "==> Building example applications..."
	@if [ -f "$(EXAMPLES_DIR)/build.sh" ]; then \
		chmod +x $(EXAMPLES_DIR)/build.sh; \
		DOCKER_BUILD=false $(EXAMPLES_DIR)/build.sh $(EXAMPLES); \
	else \
		echo "No build script found for examples"; \
	fi
	@echo "==> Example applications built successfully!"

examples-clean:
	@echo "==> Cleaning example build artifacts..."
	@rm -rf $(EXAMPLES_DIR)/target || true
	@echo "==> Example build artifacts cleaned!"

# =============================================================================
# DELIVERY TARGETS
# =============================================================================

# Build delivery package
delivery: delivery-build

delivery-build:
	@echo "==> Building delivery package..."
	@if [ -f "$(DELIVERY_DIR)/build.sh" ]; then \
		chmod +x $(DELIVERY_DIR)/build.sh; \
		$(DELIVERY_DIR)/build.sh; \
	else \
		echo "No build script found for delivery"; \
	fi
	@echo "==> Delivery package built successfully!"

delivery-clean:
	@echo "==> Cleaning delivery artifacts..."
	@rm -rf $(DELIVERY_DIR)/helm || true
	@echo "==> Delivery artifacts cleaned!"

# =============================================================================
# HELP TARGETS
# =============================================================================

# Show help for apps
help-apps:
	@echo "Apps build system help:"
	$(MAKE) -C $(APPS_DIR) help

# Show help for tools
help-tools:
	@echo "Tools build system help:"
	$(MAKE) -C $(TOOLS_DIR) help

# Show help for individual apps
help-dumps-collector:
	@echo "Help for dumps-collector application:"
	$(MAKE) -C $(APPS_DIR)/dumps-collector help

help-load-generator:
	@echo "Help for load-generator tool:"
	$(MAKE) -C $(TOOLS_DIR)/load-generator help

help-migration:
	@echo "Help for migration tool:"
	$(MAKE) -C $(TOOLS_DIR)/migration help

help-profiler-cli:
	@echo "Help for profiler-cli tool:"
	$(MAKE) -C $(TOOLS_DIR)/profiler-cli help

help-profiler-backend:
	@echo "Help for profiler-backend application:"
	$(MAKE) -C $(APPS_DIR)/profiler-backend help


# =============================================================================
# GO MODULES
# =============================================================================

# Every Go module in the repository except apps/agent/diagtools, which Gradle
# builds. CI and go-modules-check read this list; a new go.mod is added here.
GO_MODULES := . libs/wire apps/gateway
# Build tags of the root module's tests under libs/tests. Vetting with them
# keeps those tests compiling.
GO_VET_TAGS := smoke,smoke_realagent,smoke_realagent_v313,adversarial,integration,smoke_gateway,load

.PHONY: test-go test-go-race vet-go go-modules-check
test-go:
	@set -e; for m in $(GO_MODULES); do echo "==> go test $$m"; (cd $$m && go test ./...); done

# The local equivalent of the CI race runs. -race needs cgo, which a local
# build may lack.
test-go-race:
	@set -e; for m in $(GO_MODULES); do echo "==> go test -race $$m"; (cd $$m && go test -race ./...); done

vet-go:
	go vet -tags $(GO_VET_TAGS) ./...
	@set -e; for m in $(filter-out .,$(GO_MODULES)); do echo "==> go vet $$m"; (cd $$m && go vet ./...); done

go-modules-check:
	scripts/go-modules-check.sh $(GO_MODULES)
