package telemetry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
)

func TestInstrumentsHaveTheDocumentedNamesHelpAndNoUnit(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	s, err := New(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "example.com/scope", "tcp")
	require.NoError(t, err)
	ctx := t.Context()
	s.Forwarded(ctx, 10)
	s.Discarded(ctx, 20)
	s.UpstreamError(ctx)
	s.RulesReload(ctx, true)
	s.RulesReload(ctx, false)
	s.PassthroughWithoutUpstream(ctx)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	require.Len(t, rm.ScopeMetrics, 1)
	assert.Equal(t, "example.com/scope", rm.ScopeMetrics[0].Scope.Name)
	got := map[string]string{}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		assert.Empty(t, m.Unit, m.Name)
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok, m.Name)
		assert.True(t, sum.IsMonotonic, m.Name)
		got[m.Name] = m.Description
	}
	assert.Equal(t, map[string]string{
		"profiler_gateway_bytes_forwarded_total": "Bytes handed to the upstream: request bodies on dumps, " +
			"agent-to-collector bytes on tcp.",
		"profiler_gateway_bytes_discarded_total": "Bytes received and not handed to the upstream: discarded by " +
			"mode or rule, over the size cap, over the concurrency cap, or drained after an upstream fault or an " +
			"early answer.",
		"profiler_gateway_upstream_errors_total": "Upstream failures: dial, TLS, timeouts, transport errors, an " +
			"early 2xx on dumps, and an upstream that ends an agent session on tcp.",
		"profiler_gateway_rules_reload_total": "Rules file loads, by result.",
		"profiler_gateway_passthrough_without_upstream_total": "Requests or sessions a passthrough rule selected " +
			"and the gateway discarded because the surface has no upstream.",
	}, got)

	surface := map[string]string{"surface": "tcp"}
	testkit.RequireMetric(t, reader, BytesForwarded, surface, 10)
	testkit.RequireMetric(t, reader, BytesDiscarded, surface, 20)
	testkit.RequireMetric(t, reader, UpstreamErrors, surface, 1)
	testkit.RequireMetric(t, reader, PassthroughWithoutUpstream, surface, 1)
	testkit.RequireMetric(t, reader, RulesReload, map[string]string{"surface": "tcp", "result": "success"}, 1)
	testkit.RequireMetric(t, reader, RulesReload, map[string]string{"surface": "tcp", "result": "failure"}, 1)
}
