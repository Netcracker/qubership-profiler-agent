# The qubership-otec ref whose builder-config.yaml is the version baseline of
# the gateway: a tag, or a commit of its main while the release the gateway
# needs is not tagged. A bump updates the gateway's requirements in the same
# change. 8cf0ab26 is main with the gateway components (#254) and
# golang.org/x/sys v0.50.0; v1.4.0 pins v0.41.0, below the security update
# libs/wire takes. Move to the next tag once it is released.
OTEC_REF := 8cf0ab26ada8cbfcd2d0d39cc53fc5afab142e64

.PHONY: gateway-version-check
gateway-version-check:
	bash test/version-check.sh $(OTEC_REF)

.PHONY: gateway-version-check-test
gateway-version-check-test:
	bash test/version-check-test.sh

# The test Collector of test/otelcol-builder.yaml, built natively into
# $(OTELCOL_DIR) for `otelcol validate` on the host, and its image. The image
# gets its own Linux build for the Docker daemon's architecture in
# $(OTELCOL_IMAGE_DIR), because on macOS the native build is a Darwin binary
# that a Linux container cannot run; ocb passes GOOS and GOARCH to `go build`.
# OCB_VERSION matches the Collector components in the manifest.
OCB_VERSION := v0.163.0
OTELCOL_DIR := /tmp/otelcol-gateway
OTELCOL_IMAGE_DIR := /tmp/otelcol-gateway-image
OTELCOL_IMAGE := gateway-smoke/otelcol:dev
OCB := $(OTELCOL_DIR)-bin/builder
# Prints the manifest with absolute replace paths and output_path set to $(1).
OCB_CONFIG = sed -e 's|=> \./|=> $(abspath ../..)/|' -e 's|^\(  output_path:\).*|\1 $(1)|' test/otelcol-builder.yaml

.PHONY: ocb otelcol-gateway otelcol-gateway-image
ocb:
	GOBIN=$(OTELCOL_DIR)-bin go install go.opentelemetry.io/collector/cmd/builder@$(OCB_VERSION)

otelcol-gateway: ocb
	$(call OCB_CONFIG,$(OTELCOL_DIR)) > $(OTELCOL_DIR)-builder.yaml
	$(OCB) --config=$(OTELCOL_DIR)-builder.yaml

otelcol-gateway-image: ocb
	$(call OCB_CONFIG,$(OTELCOL_IMAGE_DIR)) > $(OTELCOL_IMAGE_DIR)-builder.yaml
	GOOS=linux GOARCH=$$(docker version -f '{{.Server.Arch}}') $(OCB) --config=$(OTELCOL_IMAGE_DIR)-builder.yaml
	docker build -f test/Dockerfile -t $(OTELCOL_IMAGE) $(OTELCOL_IMAGE_DIR)
