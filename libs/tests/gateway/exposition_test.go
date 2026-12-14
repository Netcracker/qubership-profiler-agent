//go:build smoke_gateway

package gateway

import (
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

var (
	surfaces = []string{"dumps", "tcp"}
	modes    = []string{"passthrough", "discard"}
)

// exposedMetrics is the metrics table of apps/gateway/README.md as the
// Collector's Prometheus endpoint must show it: the instrument name with no
// suffix added, counters as counter and up-down counters as gauge, and
// exactly the listed labels.
var exposedMetrics = []struct {
	name, typ string
	labels    map[string][]string
}{
	{"profiler_gateway_bytes_forwarded_total", "COUNTER", map[string][]string{"surface": surfaces}},
	{"profiler_gateway_bytes_discarded_total", "COUNTER", map[string][]string{"surface": surfaces}},
	{"profiler_gateway_upstream_errors_total", "COUNTER", map[string][]string{"surface": surfaces}},
	{"profiler_gateway_rules_reload_total", "COUNTER", map[string][]string{
		"surface": surfaces, "result": {"success", "failure"}}},
	{"profiler_gateway_passthrough_without_upstream_total", "COUNTER", map[string][]string{"surface": surfaces}},
	{"profiler_gateway_uploads_in_flight", "GAUGE", map[string][]string{}},
	{"profiler_gateway_upload_bytes_total", "COUNTER", map[string][]string{
		"dump_type": {"hprof", "td", "gc", "other"},
		"outcome": {"forwarded", "upstream_rejected", "upstream_error", "discarded", "over_cap",
			"over_concurrency", "client_aborted"}}},
	{"profiler_gateway_connections_active", "GAUGE", map[string][]string{"mode": modes}},
	{"profiler_gateway_connections_total", "COUNTER", map[string][]string{"mode": modes}},
	{"profiler_gateway_connections_closed_total", "COUNTER", map[string][]string{
		"reason": {"refused", "bad_handshake", "expired", "dial_failed", "upstream_closed", "upstream_error",
			"agent_silent", "agent_error", "agent_closed", "reload", "shutdown", "discard_ended"},
		"state": {"admission", "handshake", "dial", "upstream_reply", "relay", "half_close", "discard"}}},
}

// checkExposition checks every gateway metric family across the scrapes of
// both gateways: each name appears in at least one, with its type, and every
// series carries exactly the listed labels with listed values. No other
// profiler_gateway family may appear, which catches a suffix the endpoint adds.
// The Collector v0.163.0 endpoint adds no otel_scope_* labels to any series,
// so the exact label sets also check that it still adds none. target_info
// carries the Collector's resource.
func checkExposition(t *testing.T, scrapes ...metrics) {
	known := map[string]bool{}
	for _, want := range exposedMetrics {
		known[want.name] = true
		seen := false
		for _, m := range scrapes {
			f, ok := m[want.name]
			if !ok {
				continue
			}
			seen = true
			assert.Equal(t, want.typ, f.typ, want.name)
			for _, s := range f.series {
				assert.Equal(t, sortedKeys(want.labels), sortedKeys(s.labels), "labels of %s", want.name)
				for k, v := range s.labels {
					assert.Contains(t, want.labels[k], v, "%s{%s}", want.name, k)
				}
			}
		}
		assert.True(t, seen, "%s is missing from the exposition", want.name)
	}
	for _, m := range scrapes {
		for name := range m {
			if strings.HasPrefix(name, "profiler_gateway") {
				assert.True(t, known[name], "unexpected family %s", name)
			}
		}
		target, ok := m["target_info"]
		if assert.True(t, ok, "target_info is missing") && assert.Len(t, target.series, 1) {
			assert.Equal(t, "otelcol-gateway", target.series[0].labels["service_name"])
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
