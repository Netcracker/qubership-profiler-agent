package telemetry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
)

// The help texts are checked against the README by internal/doccheck.
func TestInstrumentsHaveTheDocumentedNamesAndNoUnit(t *testing.T) {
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
	var got []string
	for _, m := range rm.ScopeMetrics[0].Metrics {
		assert.Empty(t, m.Unit, m.Name)
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok, m.Name)
		assert.True(t, sum.IsMonotonic, m.Name)
		got = append(got, m.Name)
	}
	assert.ElementsMatch(t, []string{
		"profiler_gateway_bytes_forwarded_total",
		"profiler_gateway_bytes_discarded_total",
		"profiler_gateway_upstream_errors_total",
		"profiler_gateway_rules_reload_total",
		"profiler_gateway_passthrough_without_upstream_total",
	}, got)

	surface := map[string]string{"surface": "tcp"}
	testkit.RequireMetric(t, reader, BytesForwarded, surface, 10)
	testkit.RequireMetric(t, reader, BytesDiscarded, surface, 20)
	testkit.RequireMetric(t, reader, UpstreamErrors, surface, 1)
	testkit.RequireMetric(t, reader, PassthroughWithoutUpstream, surface, 1)
	testkit.RequireMetric(t, reader, RulesReload, map[string]string{"surface": "tcp", "result": "success"}, 1)
	testkit.RequireMetric(t, reader, RulesReload, map[string]string{"surface": "tcp", "result": "failure"}, 1)
}
