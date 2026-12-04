# Image of the test Collector for the gateway smoke test and the kind smoke.
# The build context is the builder's output directory:
#   docker build -f apps/gateway/test/Dockerfile -t gateway-smoke/otelcol:dev /tmp/otelcol-gateway
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY otelcol-gateway /otelcol
ENTRYPOINT ["/otelcol"]
