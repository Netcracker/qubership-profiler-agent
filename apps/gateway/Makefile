# The qubership-otec tag whose builder-config.yaml is the version baseline of
# the gateway. A bump updates the gateway's requirements in the same change.
OTEC_REF := v1.4.0

.PHONY: gateway-version-check
gateway-version-check:
	bash test/version-check.sh $(OTEC_REF)
