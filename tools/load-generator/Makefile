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
IMAGE ?= cdt-load-generator:dev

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

.PHONY: image push docker-build build test clean archive
