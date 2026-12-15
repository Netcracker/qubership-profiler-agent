# Build targets for the k6-based load generator. The k6 binary embeds the
# k6/x/cdt module (pkg/cdt) and the go-prometheus-exporter module (go-metrics)
# via tools/load-generator/k6runner; the run orchestrator, the invariant
# checker, and the feeder are plain Go commands. The deliverable is the Docker
# image, so treat the local binaries as a development convenience only.

# The Docker host's platform, so a locally built image runs on the local
# cluster (kind, OrbStack). Override for another stand, e.g.
#   make image PLATFORM=linux/amd64
PLATFORM ?= $(shell docker version -f '{{.Server.Os}}/{{.Server.Arch}}' 2>/dev/null || echo linux/amd64)
# Platforms of a pushed image; CI builds the same pair
# (.qubership/docker-build-config.cfg).
PUSH_PLATFORMS ?= linux/amd64,linux/arm64
IMAGE ?= qubership-profiler-load-generator:dev

# Build from the module root (the repository root): the Dockerfile needs go.mod and the
# libs/ packages the k6 module imports.
image:
	docker buildx build --platform $(PLATFORM) --load -t $(IMAGE) \
		-f Dockerfile ../..

# A multi-arch image cannot be loaded into the local Docker daemon, so it goes
# straight to the registry named in IMAGE.
push:
	docker buildx build --platform $(PUSH_PLATFORMS) --push -t $(IMAGE) \
		-f Dockerfile ../..

# The name the root and tools/ Makefiles call for every tool.
docker-build: image

build:
	@mkdir -p bin
	go build -o ./bin/k6 ./k6runner
	go build -o ./bin/ ./runner ./checker ./feeder

test:
	go test ./... ../../libs/emulator/...
	cd ../../libs/wire && go test ./emulator/...

clean:
	rm -rf ./bin

# The image is the deliverable; there is no deployment archive.
archive:
	@echo "load-generator: no archive; build the image with 'make image'"

# Test data for a running profiler: a constant-mode Job of the chart in
# NAMESPACE sends VUS fleets of PROFILE for DURATION, then completes. The
# Job is immutable, so an earlier run of the release is removed first; a
# release of another chart under that name stops the target. With FOLLOW=1
# the target streams the logs and fails when the Job fails.
#   make gen-data NAMESPACE=profiler VUS=50 DURATION=30m
# A knob of the profile given on the command line overrides the profile:
#   make gen-data NAMESPACE=profiler PODS_PER_VU=10 CALLS_PER_SEC=3
# The image is the one CI publishes. GEN_REGISTRY replaces its registry (a
# mirror, e.g. registry.example.com/netcracker), GEN_TAG its tag (CI tags a
# branch build <branch>-<timestamp>-<run>), and GEN_IMAGE the whole
# reference, e.g. GEN_IMAGE=$(IMAGE) after loading a local build.
NAMESPACE      ?= profiler
GEN_RELEASE    ?= load-data
VUS            ?= 5
DURATION       ?= 30m
PROFILE        ?= baseline
COLLECTOR_HOST ?=
GEN_REGISTRY   ?=
GEN_TAG        ?=
GEN_IMAGE      ?=
FOLLOW         ?= 1

# The knobs PROFILE sets; only a command-line value overrides one, so a
# variable that happens to be in the environment does not.
comma := ,
GEN_KNOBS = $(shell sed -n 's/^\([A-Z][A-Z0-9_]*\)=.*/\1/p' profiles/$(PROFILE).env 2>/dev/null)
GEN_KNOB_FLAGS = $(foreach k,$(GEN_KNOBS),$(if $(filter command line,$(origin $(k))),\
	--set-string 'deployment.env.$(k)=$(subst $(comma),\$(comma),$($(k)))'))

gen-data:
	@chart=$$(helm list --namespace $(NAMESPACE) --filter '^$(GEN_RELEASE)$$' --output json | jq -r '.[0].chart // ""'); \
	case "$$chart" in \
	"") ;; \
	cdt-load-generator-*) helm uninstall $(GEN_RELEASE) --namespace $(NAMESPACE) --wait ;; \
	*) echo "release $(GEN_RELEASE) in $(NAMESPACE) is $$chart, not cdt-load-generator; set GEN_RELEASE" >&2; exit 1 ;; \
	esac
	helm install $(GEN_RELEASE) charts/cdt-load-generator --namespace $(NAMESPACE) \
		--set mode=constant \
		--set global.name=$(GEN_RELEASE) \
		--set constant.vus=$(VUS) \
		--set-string deployment.env.DURATION=$(DURATION) \
		--set-string deployment.env.TESTID=$(GEN_RELEASE) \
		--set workload.profile=$(PROFILE) \
		$(GEN_KNOB_FLAGS) \
		$(if $(COLLECTOR_HOST),--set-string deployment.env.COLLECTOR_HOST=$(COLLECTOR_HOST)) \
		$(if $(GEN_REGISTRY),--set-string image.repository=$(GEN_REGISTRY)/qubership-profiler-load-generator) \
		$(if $(GEN_TAG),--set-string image.tag=$(GEN_TAG)) \
		$(if $(GEN_IMAGE),--set-string deployment.image=$(GEN_IMAGE))
ifeq ($(FOLLOW),1)
	sh scripts/follow-job.sh $(NAMESPACE) $(GEN_RELEASE)-job
endif

# A stand on the current kube context: the image built for the host, loaded
# into kind when the context is a kind cluster, and the helmfile releases.
#   make stand-up ENV=local
ENV             ?= local
STAND_NAMESPACE ?= profiler-load

stand-up: image
	@ctx=$$(kubectl config current-context); case "$$ctx" in \
		kind-*) kind load docker-image $(IMAGE) --name "$${ctx#kind-}" ;; \
		*) echo "context $$ctx is not kind: the stand pulls $(IMAGE) from its registry" ;; \
	esac
	cd deploy && helmfile -e $(ENV) apply

# One SVT run in the cluster (docs/design/load-generator-deployment.md §8):
# helmfile applies the stand with the spec's workload and a fresh test ID,
# then a Job of charts/load-run runs the runner and the log follows it.
#   make svt-run SPEC=specs/t2-bytes.yaml ENV=local
# RUN_IMAGE overrides the runner image, e.g. RUN_IMAGE=$(IMAGE) on kind.
SPEC      ?=
RUN_IMAGE ?=
SVT_TESTID := $(or $(TESTID),$(basename $(notdir $(SPEC)))-$(shell date -u +%Y%m%dt%H%M%Sz))

svt-run:
	@test -n "$(SPEC)" || { echo "SPEC=specs/<name>.yaml is required" >&2; exit 2; }
	@echo "svt-run: test ID $(SVT_TESTID)"
	cd deploy && helmfile -e $(ENV) apply \
		--state-values-set spec=$(abspath $(SPEC)),testid=$(SVT_TESTID)
	helm install load-run-$(SVT_TESTID) charts/load-run --namespace $(STAND_NAMESPACE) \
		--set testid=$(SVT_TESTID) --set-file spec=$(SPEC) \
		$(if $(RUN_IMAGE),--set-string image.ref=$(RUN_IMAGE))
	kubectl --namespace $(STAND_NAMESPACE) wait --for=condition=Ready pod \
		-l load-generator/testid=$(SVT_TESTID) --timeout=5m
	kubectl --namespace $(STAND_NAMESPACE) logs -f job/load-run-$(SVT_TESTID)

# Copies a run's artifacts from the stand's object store into runs/,
# through a port-forward to MinIO and the backend's S3 Secret.
#   make fetch-run TESTID=t2-bytes-20261215t120000z
S3_SECRET  ?= profiler-backend-s3
FETCH_PORT ?= 19000

fetch-run:
	@test -n "$(TESTID)" || { echo "TESTID=<test ID> is required" >&2; exit 2; }
	@set -e; \
	kubectl --namespace $(STAND_NAMESPACE) port-forward svc/minio $(FETCH_PORT):9000 >/dev/null & pf=$$!; \
	trap 'kill $$pf' EXIT; sleep 2; \
	secret() { kubectl --namespace $(STAND_NAMESPACE) get secret $(S3_SECRET) -o "jsonpath={.data.$$1}" | base64 -d; }; \
	S3_ENDPOINT=http://127.0.0.1:$(FETCH_PORT) S3_BUCKET=load-runs \
	S3_ACCESS_KEY="$$(secret access-key)" S3_SECRET_KEY="$$(secret secret-key)" \
		go run ./runner fetch -testid $(TESTID) -outputs runs

.PHONY: image push docker-build build test clean archive gen-data stand-up svt-run fetch-run
