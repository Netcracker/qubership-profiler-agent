// Package telemetry creates the metric families that both profiler surfaces
// report, so each family has one name, one help text, and one label set.
package telemetry

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metric names. Counters carry _total in the name and set no unit, because
// the Collector's Prometheus endpoint adds no suffix.
const (
	BytesForwarded             = "profiler_gateway_bytes_forwarded_total"
	BytesDiscarded             = "profiler_gateway_bytes_discarded_total"
	UpstreamErrors             = "profiler_gateway_upstream_errors_total"
	RulesReload                = "profiler_gateway_rules_reload_total"
	PassthroughWithoutUpstream = "profiler_gateway_passthrough_without_upstream_total"
)

// Shared records the families both surfaces report. Every measurement carries
// the surface label given to New.
type Shared struct {
	bytesForwarded, bytesDiscarded, upstreamErrors, rulesReload, passthroughWithoutUpstream metric.Int64Counter

	// The attribute sets are built once, because metric.WithAttributes sorts
	// a new set on every call and the byte counters run on every write.
	surface, success, failure metric.MeasurementOption
}

// New creates the shared instruments on a meter from mp. scope is the import
// path of the extension; surface is "dumps" or "tcp".
func New(mp metric.MeterProvider, scope, surface string) (*Shared, error) {
	m := mp.Meter(scope)
	s := attribute.String("surface", surface)
	sh := &Shared{
		surface: metric.WithAttributeSet(attribute.NewSet(s)),
		success: metric.WithAttributeSet(attribute.NewSet(s, attribute.String("result", "success"))),
		failure: metric.WithAttributeSet(attribute.NewSet(s, attribute.String("result", "failure"))),
	}
	var errs [5]error
	sh.bytesForwarded, errs[0] = m.Int64Counter(BytesForwarded, metric.WithDescription(
		"Bytes handed to the upstream: request bodies on dumps, agent-to-collector bytes on tcp."))
	sh.bytesDiscarded, errs[1] = m.Int64Counter(BytesDiscarded, metric.WithDescription(
		"Bytes received and not handed to the upstream: discarded by mode or rule, over the size cap, over the "+
			"concurrency cap, or drained after an upstream fault or an early answer."))
	sh.upstreamErrors, errs[2] = m.Int64Counter(UpstreamErrors, metric.WithDescription(
		"Upstream failures: dial, TLS, timeouts, transport errors, an early 2xx on dumps, and an upstream that "+
			"ends an agent session on tcp."))
	sh.rulesReload, errs[3] = m.Int64Counter(RulesReload, metric.WithDescription(
		"Rules file loads, by result."))
	sh.passthroughWithoutUpstream, errs[4] = m.Int64Counter(PassthroughWithoutUpstream, metric.WithDescription(
		"Requests or sessions a passthrough rule selected and the gateway discarded because the surface has no "+
			"upstream."))
	return sh, errors.Join(errs[:]...)
}

// Forwarded adds n bytes handed to the upstream.
func (s *Shared) Forwarded(ctx context.Context, n int64) { s.bytesForwarded.Add(ctx, n, s.surface) }

// Discarded adds n bytes received and not handed to the upstream.
func (s *Shared) Discarded(ctx context.Context, n int64) { s.bytesDiscarded.Add(ctx, n, s.surface) }

// UpstreamError adds one upstream failure.
func (s *Shared) UpstreamError(ctx context.Context) { s.upstreamErrors.Add(ctx, 1, s.surface) }

// RulesReload adds one rules file load with result "success" when ok is true
// and "failure" otherwise.
func (s *Shared) RulesReload(ctx context.Context, ok bool) {
	if ok {
		s.rulesReload.Add(ctx, 1, s.success)
	} else {
		s.rulesReload.Add(ctx, 1, s.failure)
	}
}

// PassthroughWithoutUpstream adds one request or session that a passthrough
// rule selected and the gateway discarded because the surface has no upstream.
func (s *Shared) PassthroughWithoutUpstream(ctx context.Context) {
	s.passthroughWithoutUpstream.Add(ctx, 1, s.surface)
}
