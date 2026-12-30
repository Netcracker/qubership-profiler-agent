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

# A stand on the current kube context: the images built for the host, loaded
# into kind when the context is a kind cluster, and the helmfile releases. The
# local environments also build the backend under test; the cluster
# environment pulls it from the registry its values name.
#   make stand-up ENV=local
ENV           ?= local
BACKEND_IMAGE ?= profiler-backend:dev
STAND_IMAGES   = $(IMAGE) $(if $(filter local%,$(ENV)),$(BACKEND_IMAGE))

# The helmfile environments, local-faults.yaml, and specs/*.yaml fix the stand
# namespace and backend release name. Refuse overrides instead of splitting the
# Lease check, helmfile apply, and Job across two names.
ifneq ($(filter command line environment override,$(origin STAND_NAMESPACE) $(origin STAND_NS)),)
$(error STAND_NAMESPACE/STAND_NS is fixed to profiler-load by deploy/helmfile.yaml.gotmpl and specs/*.yaml)
endif
ifneq ($(filter command line environment override,$(origin BACKEND_RELEASE) $(origin BACKEND_REL)),)
$(error BACKEND_RELEASE/BACKEND_REL is fixed to profiler-backend by deploy/helmfile.yaml.gotmpl)
endif
override STAND_NS    := profiler-load
override BACKEND_REL := profiler-backend

stand-up: image
	go run ./runner stand-free -namespace $(STAND_NS)
ifneq ($(filter local%,$(ENV)),)
	$(MAKE) -C ../../apps/profiler-backend docker-build DOCKER_IMAGE=$(BACKEND_IMAGE)
endif
	@ctx=$$(kubectl config current-context); case "$$ctx" in \
		kind-*) kind load docker-image $(STAND_IMAGES) --name "$${ctx#kind-}" ;; \
		*) echo "context $$ctx is not kind: the stand takes $(STAND_IMAGES) from the host or its registry" ;; \
	esac
	cd deploy && helmfile -e $(ENV) apply

# One SVT run in the cluster (docs/design/load-generator-deployment.md §8):
# helmfile applies the stand with the spec's workload and a fresh test ID,
# then a Job of charts/load-run runs the runner and the log follows it.
#   make svt-run SPEC=specs/t2-bytes.yaml ENV=local
# RUN_IMAGE overrides the runner image, e.g. RUN_IMAGE=$(IMAGE) on kind.
# STAND_SET adds stand values the run needs, as for helmfile
# --state-values-set, e.g. STAND_SET=profiler.collector.replicas=1.
# RUN_VALUES passes a values file (-f) and RUN_SET passes --set overrides to
# charts/load-run (for checkerEnv, checkerS3, or endpoints).
# SVT_HOURS bounds the run: the k6 fleet's DURATION and the Job deadline. The
# runner stops itself earlier, at the bound its spec implies; raise SVT_HOURS
# for a soak longer than a day.
SPEC       ?=
RUN_IMAGE  ?=
RUN_VALUES ?=
RUN_SET    ?=
STAND_SET  ?=
SVT_HOURS  ?= 30
# The test ID names Kubernetes objects, so it is a lowercase DNS label.
SVT_TESTID := $(or $(TESTID),$(shell printf '%s' '$(basename $(notdir $(SPEC)))' | tr 'A-Z_.' 'a-z--')-$(shell date -u +%Y%m%dt%H%M%Sz))

svt-run:
	@test -n "$(SPEC)" || { echo "SPEC=specs/<name>.yaml is required" >&2; exit 2; }
	@echo '$(SVT_TESTID)' | grep -Eq '^[a-z0-9]([-a-z0-9]{0,42}[a-z0-9])?$$' || { \
		echo "test ID '$(SVT_TESTID)' must be a DNS label of at most 44 characters" \
			"(the release is load-run-<test ID>); set TESTID=..." >&2; exit 2; }
	@echo "svt-run: test ID $(SVT_TESTID)"
	go run ./runner stand-free -namespace $(STAND_NS)
	@cd deploy && helmfile -e $(ENV) apply \
		--state-values-set 'spec=$(abspath $(SPEC)),k6.duration=$(SVT_HOURS)h' \
		--state-values-set-string 'testid=$(SVT_TESTID)' \
		$(if $(STAND_SET),--state-values-set '$(STAND_SET)') \
		--state-values-set 'stand.namespace=$(STAND_NS)'
	@set -e; raw=$$(mktemp "$${TMPDIR:-/tmp}/values-raw-XXXXXX"); snap=$$(mktemp "$${TMPDIR:-/tmp}/values-snapshot-XXXXXX"); trap 'rm -f "$$raw" "$$snap"' EXIT; \
	helm get values $(BACKEND_REL) --all --namespace $(STAND_NS) -o yaml > "$$raw"; \
	go run ./runner sanitize-values < "$$raw" > "$$snap"; rm -f "$$raw"; \
	helm install load-run-$(SVT_TESTID) charts/load-run --namespace $(STAND_NS) \
		$(if $(RUN_VALUES),-f '$(RUN_VALUES)') \
		$(if $(RUN_SET),--set '$(RUN_SET)') \
		--set-string testid=$(SVT_TESTID) --set-file spec=$(SPEC) --set-file valuesSnapshot="$$snap" \
		--set activeDeadlineSeconds=$$(( $(SVT_HOURS) * 3600 )) \
		$(if $(RUN_IMAGE),--set-string image.ref=$(RUN_IMAGE))
	sh scripts/follow-job.sh $(STAND_NS) load-run-$(SVT_TESTID)

# Copies a run's artifacts from the stand's object store into runs/,
# through a port-forward to MinIO and the backend's S3 Secret.
#   make fetch-run TESTID=t2-bytes-20261215t120000z
# After the copy, helm uninstall load-run-<test ID> removes the run's release.
# Set ARTIFACTS_BUCKET to match artifacts.bucket if overridden in charts/load-run.
S3_SECRET        ?= profiler-backend-s3
FETCH_PORT       ?= 19000
ARTIFACTS_BUCKET ?= load-runs

fetch-run:
	@test -n "$(TESTID)" || { echo "TESTID=<test ID> is required" >&2; exit 2; }
	@set -e; pflog=$$(mktemp); \
	kubectl --namespace $(STAND_NS) port-forward svc/minio $(FETCH_PORT):9000 >"$$pflog" 2>&1 & pf=$$!; \
	trap 'kill $$pf 2>/dev/null || true; rm -f "$$pflog"' EXIT; \
	tries=0; until grep -q '^Forwarding from 127\.0\.0\.1:' "$$pflog"; do \
		if ! kill -0 $$pf 2>/dev/null; then cat "$$pflog" >&2; echo "port-forward to svc/minio exited" >&2; exit 1; fi; \
		tries=$$((tries + 1)); \
		if [ $$tries -gt 60 ]; then echo "port-forward to svc/minio did not bind in 30 s" >&2; exit 1; fi; \
		sleep 0.5; \
	done; \
	secret() { kubectl --namespace $(STAND_NS) get secret $(S3_SECRET) -o "jsonpath={.data.$$1}" | base64 -d; }; \
	ARTIFACTS_S3_ENDPOINT=http://127.0.0.1:$(FETCH_PORT) ARTIFACTS_S3_BUCKET=$(ARTIFACTS_BUCKET) \
	ARTIFACTS_S3_ACCESS_KEY="$$(secret access-key)" ARTIFACTS_S3_SECRET_KEY="$$(secret secret-key)" \
		go run ./runner fetch -testid $(TESTID) -outputs runs

.PHONY: image push docker-build build test clean archive gen-data stand-up svt-run fetch-run
