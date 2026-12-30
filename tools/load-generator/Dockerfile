# Build context: the repository root (the Go module root)
# Usage: make -C tools/load-generator image
#    or: docker buildx build --platform linux/amd64 --load \
#            -t qubership-profiler-load-generator:dev -f tools/load-generator/Dockerfile .
#
# The k6 binary is linked by k6runner with a plain `go build` (no xk6 CLI):
# the k6/x/cdt module and the go-prometheus-exporter live in this module, and
# the traffic is fully synthetic — no captured dumps enter the image. The
# run orchestrator (runner), the invariant checker, and the feeder ship next
# to it, so an in-cluster run needs no second image.

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine3.25@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder

ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /workspace

COPY go.mod go.sum ./
COPY libs/ libs/
# The checker reads the stand's settings through the backend's env parser.
COPY apps/profiler-backend/pkg/envconfig/ apps/profiler-backend/pkg/envconfig/
COPY tools/load-generator/ tools/load-generator/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-w -s" -o /workspace/k6 ./tools/load-generator/k6runner && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-w -s" -o /workspace/bin/ \
        ./tools/load-generator/runner ./tools/load-generator/checker ./tools/load-generator/feeder

FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS release

COPY --from=builder /workspace/k6 /xk6/k6
COPY --from=builder /workspace/bin/ /usr/local/bin/
COPY tools/load-generator/scripts /xk6/scripts
COPY tools/load-generator/profiles/*.env /xk6/profiles/
RUN chmod +x /xk6/k6 /xk6/scripts/start.sh

# 5656: the runner's own Go runtime metrics (go-prometheus-exporter).
# 6565: the k6 REST API the run orchestrator drives.
EXPOSE 5656
EXPOSE 6565

WORKDIR /xk6
USER 10001

ENTRYPOINT ["/xk6/scripts/start.sh"]
