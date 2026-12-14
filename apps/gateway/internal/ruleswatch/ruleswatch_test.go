package ruleswatch

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
)

// statusHost is a component.Host that records the statuses reported to it.
type statusHost struct{ events chan *componentstatus.Event }

func (statusHost) GetExtensions() map[component.ID]component.Component { return nil }

func (h statusHost) Report(e *componentstatus.Event) { h.events <- e }

func (h statusHost) next(t *testing.T) *componentstatus.Event {
	t.Helper()
	select {
	case e := <-h.events:
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("no status reported")
		return nil
	}
}

type fixture struct {
	path   string
	host   statusHost
	reader *sdkmetric.ManualReader
	logs   *observer.ObservedLogs
	policy *rules.Policy
	w      *rules.Watcher
}

func start(t *testing.T, file string, policy *rules.Policy) *fixture {
	t.Helper()
	f := &fixture{
		path:   filepath.Join(t.TempDir(), "rules.yaml"),
		host:   statusHost{events: make(chan *componentstatus.Event, 10)},
		reader: sdkmetric.NewManualReader(),
		policy: policy,
	}
	require.NoError(t, os.WriteFile(f.path, []byte(file), 0o644))
	sh, err := telemetry.New(sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader)), "test", "tcp")
	require.NoError(t, err)
	logger, logs := testkit.NewLogger(zapcore.DebugLevel)
	f.logs = logs
	f.w, err = Start(Options{Path: f.path, Surface: rules.TCP, Policy: policy, Host: f.host, Logger: logger, Metrics: sh})
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.w.Close() })
	return f
}

func (f *fixture) reloads(t *testing.T, success, failure int64) {
	t.Helper()
	if success > 0 {
		testkit.RequireMetric(t, f.reader, telemetry.RulesReload, map[string]string{"surface": "tcp", "result": "success"}, success)
	}
	if failure > 0 {
		testkit.RequireMetric(t, f.reader, telemetry.RulesReload, map[string]string{"surface": "tcp", "result": "failure"}, failure)
	}
}

func id(namespace string) rules.Identity {
	return rules.Identity{Namespace: rules.Some(namespace), Service: rules.Some("svc"), Pod: rules.Some("pod")}
}

func TestFirstLoadAppliesTheFileBeforeStartReturns(t *testing.T) {
	p := rules.NewPolicy(rules.Passthrough, nil, true, nil)
	f := start(t, "rules: [{match: {namespace: billing}, mode: discard}]", p)

	assert.Equal(t, rules.Discard, p.Eval(id("billing")))
	f.reloads(t, 1, 0)
	entries := f.logs.FilterMessage("Loaded the rules file").All()
	require.Len(t, entries, 1)
	assert.Equal(t, map[string]any{"surface": "tcp", "path": f.path, "kept": int64(1), "skipped": int64(0),
		"passthrough_without_upstream": int64(0)}, entries[0].ContextMap())
	select {
	case e := <-f.host.events:
		t.Fatalf("a successful first load reported %v", e.Status())
	default:
	}
}

func TestBrokenFirstFileRoutesByInlineRulesAndRecovers(t *testing.T) {
	inline, err := rules.Inline([]rules.Rule{{Match: rules.Match{Namespace: ptr("billing")}, Mode: rules.Discard}}, rules.TCP)
	require.NoError(t, err)
	p := rules.NewPolicy(rules.Passthrough, inline, true, nil)
	f := start(t, "rules: [{match: {namespace: orders}, mode: drop}]", p)

	e := f.host.next(t)
	assert.Equal(t, componentstatus.StatusRecoverableError, e.Status())
	assert.ErrorContains(t, e.Err(), `rule 1: mode is "drop"`)
	assert.Equal(t, rules.Discard, p.Eval(id("billing")), "the inline rule applies")
	assert.Equal(t, rules.Passthrough, p.Eval(id("orders")), "the default mode applies")
	f.reloads(t, 0, 1)
	warn := f.logs.FilterMessage("Kept the previous rules: the rules file failed to load").All()
	require.Len(t, warn, 1)
	assert.Equal(t, zapcore.WarnLevel, warn[0].Level)

	require.NoError(t, os.WriteFile(f.path, []byte("rules: [{match: {namespace: orders}, mode: discard}]"), 0o644))
	assert.Equal(t, componentstatus.StatusOK, f.host.next(t).Status())
	// The rules are applied before the status is reported.
	assert.Equal(t, rules.Discard, p.Eval(id("orders")))
	f.reloads(t, 1, 1)
}

func TestRejectedReloadKeepsTheActiveFileRules(t *testing.T) {
	p := rules.NewPolicy(rules.Passthrough, nil, true, nil)
	f := start(t, "rules: [{match: {namespace: billing}, mode: discard}]", p)
	require.Equal(t, rules.Discard, p.Eval(id("billing")))

	require.NoError(t, os.WriteFile(f.path, []byte("rules: [{match: {namespace: billing}, mode: drop}]"), 0o644))
	e := f.host.next(t)
	assert.Equal(t, componentstatus.StatusRecoverableError, e.Status())
	assert.ErrorContains(t, e.Err(), `rule 1: mode is "drop"`)
	assert.Equal(t, rules.Discard, p.Eval(id("billing")), "the rejected file replaced the active rules")
	f.reloads(t, 1, 1)

	require.NoError(t, os.WriteFile(f.path, []byte("rules: [{match: {namespace: orders}, mode: discard}]"), 0o644))
	assert.Equal(t, componentstatus.StatusOK, f.host.next(t).Status())
	assert.Equal(t, rules.Discard, p.Eval(id("orders")))
	assert.Equal(t, rules.Passthrough, p.Eval(id("billing")))
}

func TestPassthroughRulesWithoutUpstreamAreLogged(t *testing.T) {
	p := rules.NewPolicy(rules.Discard, nil, false, func() {})
	f := start(t, `rules:
  - {match: {namespace: a}, mode: discard}
  - {match: {namespace: b}, mode: passthrough}
  - {match: {dump_type: [td]}, mode: passthrough}
  - {match: {namespace: c}, mode: passthrough}
`, p)

	info := f.logs.FilterMessage("Loaded the rules file").All()
	require.Len(t, info, 1)
	assert.Equal(t, int64(2), info[0].ContextMap()["passthrough_without_upstream"])
	assert.Equal(t, int64(1), info[0].ContextMap()["skipped"])
	warn := f.logs.FilterMessage("The surface has no upstream, so these passthrough rules discard").All()
	require.Len(t, warn, 1)
	assert.Equal(t, []any{2, 4}, warn[0].ContextMap()["rules"])
}

func ptr(s string) *string { return &s }
