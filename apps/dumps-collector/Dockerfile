# Build context: repository root
# Usage: make -C apps/dumps-collector docker-build

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine3.25@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS builder

# Multi-arch build support
ARG TARGETOS=linux
ARG TARGETARCH

# Use repository root structure to match Go module paths
WORKDIR /workspace
RUN mkdir -p tools

# Copy go modules and sources preserving the module structure
COPY go.mod go.sum ./
COPY apps/dumps-collector/ apps/dumps-collector/
COPY libs/ libs/

# Build from the app directory
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    cd apps/dumps-collector && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /workspace/tools/prf_dump_writer main.go

FROM nginx:1.31.10-alpine3.24@sha256:7fc0fb4af7bf006aeb31aea88069976060f8f0a0a86b667126742cc17f4e31ae

USER root

RUN apk --no-cache add \
        zip \
        unzip \
        coreutils \
    && rm -rf /var/cache/apk/*

ENV USER_UID=10001 \
    DOCROOT=/usr/share/docroot
ENV DIAGNOSTIC_TOOLS_LOCATION=${DOCROOT}/api/v1/diagnostic/tools/

COPY --from=builder --chown=${USER_UID} /workspace/tools ${DIAGNOSTIC_TOOLS_LOCATION}

COPY --chown=${USER_UID} apps/agent/installer/build/docker/installer.zip ${DOCROOT}/api/v1/diagnostic/agent/installer.zip
COPY --chown=${USER_UID} apps/agent/diagtools/scripts/diag-bootstrap.sh ${DIAGNOSTIC_TOOLS_LOCATION}/diag-bootstrap.sh

COPY apps/dumps-collector/static/index.html ${DIAGNOSTIC_TOOLS_LOCATION}/index.html

COPY apps/dumps-collector/src/nginx/nginx.conf /scripts/nginx/
COPY apps/dumps-collector/src/nginx/nginx-https.conf /scripts/nginx/

COPY apps/dumps-collector/src/nginx/entrypoint.sh /scripts/

RUN chown -R ${USER_UID} /scripts/ \
    && chmod -R a+rx /scripts/ \
    && mkdir -p \
        /diag \
        /var/www/tmp \
        /var/www/cache \
        /var/www/data \
    && chmod -R 777 \
        ${DOCROOT} \
        /diag \
        /var/log/nginx \
        /var/cache/nginx \
        /var/run \
        /usr/share/nginx/html \
        /etc/nginx \
        /var/www/tmp \
        /var/www/cache

USER ${USER_UID}

CMD ["/scripts/entrypoint.sh"]
