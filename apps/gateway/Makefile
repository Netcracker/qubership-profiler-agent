# The qubership-otec tag whose builder-config.yaml is the version baseline of
# the gateway. A bump updates the gateway's requirements in the same change.
OTEC_REF := v1.4.0

.PHONY: gateway-version-check
gateway-version-check:
	bash test/version-check.sh $(OTEC_REF)

# The test Collector of test/otelcol-builder.yaml, built into $(OTELCOL_DIR),
# and its image. OCB_VERSION matches the Collector components in the manifest.
OCB_VERSION := v0.163.0
OTELCOL_DIR := /tmp/otelcol-gateway
OTELCOL_IMAGE := gateway-smoke/otelcol:dev

.PHONY: otelcol-gateway otelcol-gateway-image
otelcol-gateway:
	GOBIN=$(OTELCOL_DIR)-bin go install go.opentelemetry.io/collector/cmd/builder@$(OCB_VERSION)
	sed 's#=> \./#=> $(abspath ../..)/#' test/otelcol-builder.yaml > $(OTELCOL_DIR)-builder.yaml
	$(OTELCOL_DIR)-bin/builder --config=$(OTELCOL_DIR)-builder.yaml

otelcol-gateway-image: otelcol-gateway
	docker build -f test/Dockerfile -t $(OTELCOL_IMAGE) $(OTELCOL_DIR)
