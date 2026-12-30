package profilerdumps

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/extension/extensiontest"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
)

// long bounds every wait in these tests.
const long = 10 * time.Second

const (
	billingDump = "/diagnostic/billing/2026/11/30/10/00/00/api-1_1732960800000/api.td.txt"
	ordersDump  = "/diagnostic/orders/2026/11/30/10/00/00/api-1_1732960800000/api.td.txt"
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
	case <-time.After(long):
		t.Fatal("no status reported")
		return nil
	}
}

type gateway struct {
	ext    *dumpsExtension
	addr   string
	host   statusHost
	logs   *observer.ObservedLogs
	reader *sdkmetric.ManualReader
}

// testConfig returns a valid config that listens on 127.0.0.1:0 and forwards
// to upstream, or discards when upstream is empty.
func testConfig(upstream string) *Config {
	cfg := createDefaultConfig()
	cfg.Endpoint = "127.0.0.1:0"
	cfg.Upstream = upstream
	if upstream == "" {
		cfg.Mode = rules.Discard
	}
	return cfg
}

// start creates the extension through its factory and starts it. Cleanup
// shuts it down.
func start(t *testing.T, cfg *Config) *gateway {
	t.Helper()
	require.NoError(t, cfg.Validate())
	g := &gateway{host: statusHost{events: make(chan *componentstatus.Event, 16)}, reader: sdkmetric.NewManualReader()}
	f := NewFactory()
	set := extensiontest.NewNopSettings(f.Type())
	set.Logger, g.logs = testkit.NewLogger(zapcore.DebugLevel)
	set.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(g.reader))
	ext, err := f.Create(context.Background(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, ext.Start(context.Background(), g.host))
	t.Cleanup(func() { _ = ext.Shutdown(context.Background()) })
	g.ext = ext.(*dumpsExtension)
	g.addr = g.ext.ln.Addr().String()
	return g
}

// upload sends a complete PUT of path and returns the status of its answer.
func upload(t *testing.T, addr, path string) int {
	t.Helper()
	c := httpfixture.Dial(t, addr)
	require.NoError(t, c.Send(http.MethodPut, path, nil, []byte("dump"), false))
	resp, _, err := c.Response(long)
	require.NoError(t, err)
	return resp.StatusCode
}

func writeRules(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func rulesPath(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, p, content)
	return p
}

func TestExtensionStartsServesAndStops(t *testing.T) {
	f := NewFactory()
	assert.Equal(t, "profiler_dumps", f.Type().String())
	assert.Equal(t, component.StabilityLevelDevelopment, f.Stability())

	g := start(t, testConfig(""))
	assert.Equal(t, http.StatusNoContent, upload(t, g.addr, billingDump))
	require.NoError(t, g.ext.Shutdown(context.Background()))

	_, err := net.Dial("tcp", g.addr)
	assert.Error(t, err, "the listener is closed after Shutdown")
	serving := g.logs.FilterMessage("Serving").All()
	require.Len(t, serving, 1)
	assert.Equal(t, map[string]any{"endpoint": g.addr, "mode": "discard", "upstream": "", "rules_file": ""},
		serving[0].ContextMap())
}

func TestBindFailureFailsStart(t *testing.T) {
	g := start(t, testConfig(""))
	cfg := testConfig("")
	cfg.Endpoint = g.addr
	f := NewFactory()
	ext, err := f.Create(context.Background(), extensiontest.NewNopSettings(f.Type()), cfg)
	require.NoError(t, err)
	assert.ErrorContains(t, ext.Start(context.Background(), g.host), "address already in use")
	assert.NoError(t, ext.Shutdown(context.Background()))
}

func TestFileRuleAppliesToTheFirstRequest(t *testing.T) {
	u := httpfixture.StartUpstream(t, httpfixture.Answer(http.StatusCreated, ""))
	cfg := testConfig(u.URL.String())
	cfg.RulesFile = rulesPath(t, "rules: [{match: {namespace: billing}, mode: discard}]")
	g := start(t, cfg)

	assert.Equal(t, http.StatusNoContent, upload(t, g.addr, billingDump))
	assert.Equal(t, int64(0), u.Conns(), "the discarded upload reached the upstream")
	assert.Equal(t, http.StatusCreated, upload(t, g.addr, ordersDump))
}

func TestRulesFileEditChangesTheModeOfTheNextRequest(t *testing.T) {
	u := httpfixture.StartUpstream(t, httpfixture.Answer(http.StatusCreated, ""))
	cfg := testConfig(u.URL.String())
	cfg.RulesFile = rulesPath(t, "rules: [{match: {namespace: orders}, mode: discard}]")
	g := start(t, cfg)
	assert.Equal(t, http.StatusCreated, upload(t, g.addr, billingDump))

	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: billing}, mode: discard}]")
	require.Eventually(t, func() bool { return g.logs.FilterMessage("Loaded the rules file").Len() == 2 },
		long, 10*time.Millisecond)

	assert.Equal(t, http.StatusNoContent, upload(t, g.addr, billingDump))
	assert.Equal(t, int64(1), u.Conns(), "the discarded upload reached the upstream")
}

func TestBrokenRulesFileReportsRecoverableErrorThenOK(t *testing.T) {
	cfg := testConfig("")
	cfg.RulesFile = rulesPath(t, "rules: [{match: {namespace: billing}, mode: drop}]")
	g := start(t, cfg)

	e := g.host.next(t)
	assert.Equal(t, componentstatus.StatusRecoverableError, e.Status())
	assert.ErrorContains(t, e.Err(), `rule 1: mode is "drop"`)
	assert.Equal(t, http.StatusNoContent, upload(t, g.addr, billingDump), "the listener serves meanwhile")

	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: billing}, mode: discard}]")
	assert.Equal(t, componentstatus.StatusOK, g.host.next(t).Status())
	testkit.RequireMetric(t, g.reader, telemetry.RulesReload, map[string]string{"surface": "dumps", "result": "failure"}, 1)
	testkit.RequireMetric(t, g.reader, telemetry.RulesReload, map[string]string{"surface": "dumps", "result": "success"}, 1)
}

func TestServeFailureAfterBindReportsAPermanentError(t *testing.T) {
	g := start(t, testConfig(""))
	require.NoError(t, g.ext.ln.Close())

	e := g.host.next(t)
	assert.Equal(t, componentstatus.StatusPermanentError, e.Status())
	failed := g.logs.FilterMessage("The dumps listener stopped serving").All()
	require.Len(t, failed, 1)
	assert.Equal(t, zapcore.ErrorLevel, failed[0].Level)
	assert.NoError(t, g.ext.Shutdown(context.Background()), "the extension still shuts down cleanly")
}

// holdingUpstream receives each request and answers 201 once release is
// closed.
func holdingUpstream(t *testing.T) (*httpfixture.Upstream, chan struct{}) {
	release := make(chan struct{})
	u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
		if _, err := c.Receive(); err != nil {
			return
		}
		select {
		case <-release:
			_ = c.Respond(http.StatusCreated, "")
		case <-c.Done():
		}
	})
	return u, release
}

func awaitReceived(t *testing.T, u *httpfixture.Upstream) {
	t.Helper()
	select {
	case <-u.Received:
	case <-time.After(long):
		t.Fatal("the upstream received no request")
	}
}

func TestShutdownWaitsForAnUpload(t *testing.T) {
	u, release := holdingUpstream(t)
	cfg := testConfig(u.URL.String())
	cfg.DrainTimeout = long
	g := start(t, cfg)
	c := httpfixture.Dial(t, g.addr)
	require.NoError(t, c.Send(http.MethodPut, billingDump, nil, []byte("dump"), false))
	awaitReceived(t, u)

	done := testkit.Do(func() (struct{}, error) { return struct{}{}, g.ext.Shutdown(context.Background()) })
	close(release)
	resp, _, err := c.Response(long)
	require.NoError(t, err)
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
	assert.NoError(t, testkit.Await(t, done, long).Err)
}

func TestShutdownAtTheDrainTimeoutReturnsTheJoinedError(t *testing.T) {
	u, release := holdingUpstream(t)
	defer close(release)
	cfg := testConfig(u.URL.String())
	cfg.DrainTimeout = 300 * time.Millisecond
	g := start(t, cfg)
	c := httpfixture.Dial(t, g.addr)
	require.NoError(t, c.Send(http.MethodPut, billingDump, nil, []byte("dump"), false))
	awaitReceived(t, u)

	err := testkit.Await(t, testkit.Do(func() (struct{}, error) {
		return struct{}{}, g.ext.Shutdown(context.Background())
	}), long).Err
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	_, _, err = c.Response(long)
	assert.Error(t, err, "the held upload got no answer")
}
