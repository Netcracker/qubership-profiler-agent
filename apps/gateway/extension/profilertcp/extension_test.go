package profilertcp

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap/confmaptest"
	"go.opentelemetry.io/collector/extension/extensiontest"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/common"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/tcp"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/tcpfixture"
)

const wait = 5 * time.Second

func str(s string) *string { return &s }

func TestDefaultConfig(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	assert.Equal(t, createDefaultConfig(), cfg)
	assert.Equal(t, 10*time.Minute, cfg.UpstreamWriteTimeout)
	assert.Equal(t, "4MiB", cfg.Discard.RequiredRotationSize.String())
	assert.EqualError(t, cfg.Validate(), "upstream is required when mode is passthrough")
}

func TestConfigFromTestdata(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	cfg := createDefaultConfig()
	sub, err := cm.Sub("profiler_tcp/custom")
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(cfg))
	want := &Config{
		Endpoint:             "127.0.0.1:11715",
		Upstream:             "profiler-collector-agent.profiler.svc.cluster.local.:1715",
		Mode:                 rules.Discard,
		ConnectTimeout:       2 * time.Second,
		HandshakeTimeout:     3 * time.Second,
		UpstreamReplyTimeout: 20 * time.Second,
		IdleTimeout:          90 * time.Second,
		UpstreamWriteTimeout: 5 * time.Minute,
		HalfCloseTimeout:     15 * time.Second,
		MaxConnections:       64,
		CopyBufferSize:       16 << 10,
		Discard:              DiscardConfig{RotationPeriod: 10 * time.Minute, RequiredRotationSize: 8 << 20},
		Rules:                []rules.Rule{{Match: rules.Match{Service: str("billing-*")}, Mode: rules.Passthrough}},
		RulesFile:            "/etc/gateway/rules/rules.yaml",
	}
	assert.Equal(t, want, cfg)
	assert.NoError(t, cfg.Validate())

	for name, msg := range map[string]string{
		"profiler_tcp/unknown_key":    "max_conns",
		"profiler_tcp/ambiguous_size": `ambiguous: write 64KiB`,
	} {
		sub, err := cm.Sub(name)
		require.NoError(t, err)
		assert.ErrorContains(t, sub.Unmarshal(createDefaultConfig()), msg, name)
	}
}

func validConfig() *Config {
	cfg := createDefaultConfig()
	cfg.Upstream = "collector:1715"
	return cfg
}

func TestValidateRejectsEachInvalidValue(t *testing.T) {
	for _, c := range []struct {
		name   string
		modify func(*Config)
		want   string
	}{
		{"empty endpoint", func(c *Config) { c.Endpoint = "" }, "endpoint must not be empty"},
		{"upstream without a port", func(c *Config) { c.Upstream = "collector" },
			`upstream "collector" must be host:port with a port from 1 to 65535`},
		{"upstream without a host", func(c *Config) { c.Upstream = ":1715" },
			`upstream ":1715" must be host:port with a port from 1 to 65535`},
		{"upstream port 0", func(c *Config) { c.Upstream = "collector:0" },
			`upstream "collector:0" must be host:port with a port from 1 to 65535`},
		{"passthrough without upstream", func(c *Config) { c.Upstream = "" },
			"upstream is required when mode is passthrough"},
		{"unknown mode", func(c *Config) { c.Mode = "reject" }, `mode "reject" must be passthrough or discard`},
		{"zero connect_timeout", func(c *Config) { c.ConnectTimeout = 0 }, "connect_timeout 0s must be positive"},
		{"zero handshake_timeout", func(c *Config) { c.HandshakeTimeout = 0 }, "handshake_timeout 0s must be positive"},
		{"zero upstream_reply_timeout", func(c *Config) { c.UpstreamReplyTimeout = 0 },
			"upstream_reply_timeout 0s must be positive"},
		{"negative idle_timeout", func(c *Config) { c.IdleTimeout = -time.Second },
			"idle_timeout -1s must be positive"},
		{"zero upstream_write_timeout", func(c *Config) { c.UpstreamWriteTimeout = 0 },
			"upstream_write_timeout 0s must be positive"},
		{"zero half_close_timeout", func(c *Config) { c.HalfCloseTimeout = 0 }, "half_close_timeout 0s must be positive"},
		{"zero max_connections", func(c *Config) { c.MaxConnections = 0 }, "max_connections 0 must be positive"},
		{"copy_buffer_size below 1KiB", func(c *Config) { c.CopyBufferSize = 1023 },
			"copy_buffer_size 1023B must be at least 1KiB"},
		{"negative rotation_period", func(c *Config) { c.Discard.RotationPeriod = -time.Millisecond },
			"discard.rotation_period -1ms must be a non-negative whole number of milliseconds"},
		{"fractional rotation_period", func(c *Config) { c.Discard.RotationPeriod = 1500 * time.Microsecond },
			"discard.rotation_period 1.5ms must be a non-negative whole number of milliseconds"},
		{"zero required_rotation_size", func(c *Config) { c.Discard.RequiredRotationSize = 0 },
			"discard.required_rotation_size 0B must be positive"},
		{"inline rule with dump_type", func(c *Config) {
			c.Rules = []rules.Rule{{Match: rules.Match{DumpType: []string{"td"}}, Mode: rules.Discard}}
		}, "rules: rule 1: the tcp surface does not evaluate all of its keys"},
		{"relative rules_file", func(c *Config) { c.RulesFile = "rules.yaml" },
			`rules_file "rules.yaml" must be an absolute path`},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := validConfig()
			c.modify(cfg)
			assert.EqualError(t, cfg.Validate(), c.want)
		})
	}
}

func TestValidateJoinsEveryError(t *testing.T) {
	cfg := validConfig()
	cfg.Endpoint, cfg.MaxConnections = "", 0
	assert.EqualError(t, cfg.Validate(), "endpoint must not be empty\nmax_connections 0 must be positive")
}

func TestDiscardModeNeedsNoUpstream(t *testing.T) {
	cfg := createDefaultConfig()
	cfg.Mode = rules.Discard
	assert.NoError(t, cfg.Validate())
}

// statusHost is a component.Host that records the statuses reported to it.
type statusHost struct {
	component.Host
	events chan *componentstatus.Event
}

func newStatusHost() statusHost {
	return statusHost{Host: componenttest.NewNopHost(), events: make(chan *componentstatus.Event, 10)}
}

func (h statusHost) Report(e *componentstatus.Event) { h.events <- e }

func (h statusHost) next(t *testing.T) componentstatus.Status {
	t.Helper()
	select {
	case e := <-h.events:
		return e.Status()
	case <-time.After(wait):
		t.Fatal("no status reported")
		return 0
	}
}

type started struct {
	ext    component.Component
	addr   string
	reader *sdkmetric.ManualReader
	logs   *observer.ObservedLogs
}

// start creates and starts the extension on a free loopback port. Cleanup
// shuts it down.
func start(t *testing.T, cfg *Config, host component.Host) started {
	t.Helper()
	cfg.Endpoint = tcpfixture.ClosedAddr(t)
	set := extensiontest.NewNopSettings(componentType)
	s := started{addr: cfg.Endpoint, reader: sdkmetric.NewManualReader()}
	set.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(s.reader))
	set.Logger, s.logs = testkit.NewLogger(zapcore.DebugLevel)
	ext, err := NewFactory().Create(context.Background(), set, cfg)
	require.NoError(t, err)
	require.NoError(t, ext.Start(context.Background(), host))
	s.ext = ext
	t.Cleanup(func() { assert.NoError(t, ext.Shutdown(context.Background())) })
	return s
}

func writeRules(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

// session connects an agent, opens a stream, and sends data with every ack
// drained.
func session(t *testing.T, addr, data string) *tcpfixture.Agent {
	t.Helper()
	a := tcpfixture.DialAgent(t, addr, "pod-1_1700000000000")
	_, err := a.ReadVersion()
	require.NoError(t, err)
	h, err := a.InitStream("trace")
	require.NoError(t, err)
	require.NotEqual(t, common.Uuid{}, h)
	require.NoError(t, a.Send(h, []byte(data)))
	require.NoError(t, a.Acks())
	return a
}

func TestStartServesAndShutdownResetsSessions(t *testing.T) {
	col := tcpfixture.StartCollector(t, wait)
	cfg := validConfig()
	cfg.Upstream = col.Addr
	set := extensiontest.NewNopSettings(componentType)
	ext, err := NewFactory().Create(context.Background(), set, cfg)
	require.NoError(t, err)
	// Shutdown before Start returns at once.
	require.NoError(t, ext.Shutdown(context.Background()))

	s := start(t, cfg, componenttest.NewNopHost())
	serving := s.logs.FilterMessage("Serving").All()
	require.Len(t, serving, 1)
	assert.Equal(t, map[string]any{"endpoint": s.addr, "mode": "passthrough", "upstream": col.Addr, "rules_file": ""},
		serving[0].ContextMap())

	a := session(t, s.addr, "data")
	assert.Equal(t, []byte("data"), col.Data("trace"))
	require.NoError(t, s.ext.Shutdown(context.Background()))
	testkit.RequireEnd(t, a.Conn, testkit.RST, wait)
}

func TestBrokenRulesFileIsRecoverable(t *testing.T) {
	cfg := validConfig()
	cfg.RulesFile = filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: ns}, mode: drop}]")
	host := newStatusHost()
	start(t, cfg, host)

	assert.Equal(t, componentstatus.StatusRecoverableError, host.next(t))
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: ns}, mode: discard}]")
	assert.Equal(t, componentstatus.StatusOK, host.next(t))
}

func TestFileRuleAppliesToTheFirstSession(t *testing.T) {
	col := tcpfixture.StartCollector(t, wait)
	cfg := validConfig()
	cfg.Upstream = col.Addr
	cfg.RulesFile = filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: ns}, mode: discard}]")
	s := start(t, cfg, newStatusHost())

	session(t, s.addr, "data")
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsTotal, map[string]string{"mode": "discard"}, 1)
	assert.Empty(t, col.Data("trace"))
}

func TestRulesEditMovesAConnectedAgentToDiscardAndBack(t *testing.T) {
	col := tcpfixture.StartCollector(t, time.Minute)
	cfg := validConfig()
	cfg.Upstream = col.Addr
	cfg.RulesFile = filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, cfg.RulesFile, "")
	s := start(t, cfg, newStatusHost())

	a := session(t, s.addr, "one")
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: ns}, mode: discard}]")
	testkit.RequireEnd(t, a.Conn, testkit.RST, wait)

	a = session(t, s.addr, "two")
	writeRules(t, cfg.RulesFile, "rules: []")
	testkit.RequireEnd(t, a.Conn, testkit.RST, wait)

	session(t, s.addr, "three")
	assert.Equal(t, []byte("onethree"), col.Data("trace"))
	closed := map[string]string{"reason": "reload"}
	for _, st := range []string{"relay", "discard"} {
		closed["state"] = st
		testkit.RequireMetric(t, s.reader, tcp.ConnectionsClosed, closed, 1)
	}
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsTotal, map[string]string{"mode": "passthrough"}, 2)
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsTotal, map[string]string{"mode": "discard"}, 1)
}

// podSession connects the agent of pod, opens stream, and sends data with
// every ack drained. It returns the agent and the stream handle.
func podSession(t *testing.T, addr, pod, stream, data string) (*tcpfixture.Agent, common.Uuid) {
	t.Helper()
	a := tcpfixture.DialAgent(t, addr, pod+"_1700000000000")
	_, err := a.ReadVersion()
	require.NoError(t, err)
	h, err := a.InitStream(stream)
	require.NoError(t, err)
	require.NoError(t, a.Send(h, []byte(data)))
	require.NoError(t, a.Acks())
	return a, h
}

func TestRulesEditResetsOnlyTheSessionWhoseModeChanged(t *testing.T) {
	col := tcpfixture.StartCollector(t, time.Minute)
	cfg := validConfig()
	cfg.Upstream = col.Addr
	cfg.RulesFile = filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, cfg.RulesFile, "")
	s := start(t, cfg, newStatusHost())

	a, _ := podSession(t, s.addr, "pod-a", "trace", "a1")
	b, hb := podSession(t, s.addr, "pod-b", "calls", "b1")
	writeRules(t, cfg.RulesFile, "rules: [{match: {pod: pod-a}, mode: discard}]")
	testkit.RequireEnd(t, a.Conn, testkit.RST, wait)

	// pod-b keeps relaying on its original connection.
	require.NoError(t, b.Send(hb, []byte("b2")))
	require.NoError(t, b.Acks())
	assert.Equal(t, []byte("b1b2"), col.Data("calls"))

	podSession(t, s.addr, "pod-a", "trace", "a2")
	assert.Equal(t, []byte("a1"), col.Data("trace"))

	// Two passthrough sessions in total: pod-b did not reconnect.
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsTotal, map[string]string{"mode": "passthrough"}, 2)
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsTotal, map[string]string{"mode": "discard"}, 1)
	testkit.RequireMetric(t, s.reader, tcp.ConnectionsClosed, map[string]string{"reason": "reload", "state": "relay"}, 1)
	var reloads int64
	for _, st := range tcp.States {
		n, _ := testkit.Sum(t, s.reader, tcp.ConnectionsClosed, map[string]string{"reason": "reload", "state": st})
		reloads += n
	}
	assert.Equal(t, int64(1), reloads, "connections closed on reload in every state")
}

func TestBindFailureStopsTheRulesWatcher(t *testing.T) {
	cfg := validConfig()
	cfg.Endpoint = tcpfixture.ClosedAddr(t)
	ln, err := net.Listen("tcp", cfg.Endpoint)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	cfg.RulesFile = filepath.Join(t.TempDir(), "rules.yaml")
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: ns}, mode: discard}]")
	set := extensiontest.NewNopSettings(componentType)
	var logs *observer.ObservedLogs
	set.Logger, logs = testkit.NewLogger(zapcore.DebugLevel)
	ext, err := NewFactory().Create(context.Background(), set, cfg)
	require.NoError(t, err)

	assert.ErrorContains(t, ext.Start(context.Background(), componenttest.NewNopHost()), "address already in use")
	require.Equal(t, 1, logs.FilterMessage("Loaded the rules file").Len())
	writeRules(t, cfg.RulesFile, "rules: [{match: {namespace: other}, mode: discard}]")
	assert.Never(t, func() bool { return logs.FilterMessage("Loaded the rules file").Len() > 1 },
		300*time.Millisecond, 10*time.Millisecond, "the rules watcher still runs after the failed Start")
	assert.NoError(t, ext.Shutdown(context.Background()))
}

func TestNullInlineRuleKeysAreRejected(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)
	load := func(id string) (*Config, error) {
		sub, err := cm.Sub("profiler_tcp/" + id)
		require.NoError(t, err)
		cfg := createDefaultConfig()
		return cfg, sub.Unmarshal(cfg)
	}
	for id, want := range map[string]string{
		"null_namespace": "rules: rule 1: namespace has no value; set one or remove the key",
		"null_match":     "rules: rule 1: match has no value; set one or remove the key",
		"null_mode":      "rules: rule 1: mode has no value; set one or remove the key",
	} {
		_, err := load(id)
		assert.ErrorContains(t, err, want, id)
	}
	for id, ns := range map[string]*string{"empty_match": nil, "empty_namespace": str("")} {
		cfg, err := load(id)
		require.NoError(t, err, id)
		assert.Equal(t, []rules.Rule{{Match: rules.Match{Namespace: ns}, Mode: rules.Discard}}, cfg.Rules, id)
	}
}
