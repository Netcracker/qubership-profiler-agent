package dumps_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/dumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

// Every budget in these tests is budget, and every wait for its effect
// allows budget plus twice the budget.
const (
	budget = 300 * time.Millisecond
	margin = 2 * budget
	// long bounds waits that no budget governs.
	long = 10 * time.Second
)

const scope = "github.com/Netcracker/qubership-profiler-agent/apps/gateway/extension/profilerdumps"

// gateway is a Server on 127.0.0.1 with a manual metric reader and a logger
// that hands each record to the test.
type gateway struct {
	srv    *dumps.Server
	addr   string
	reader *sdkmetric.ManualReader
	logs   chan observer.LoggedEntry
}

// config returns the test defaults: one slot, no slot wait, and every budget
// equal to budget.
func config(upstream *url.URL) dumps.Config {
	return dumps.Config{
		Upstream:              upstream,
		PathPrefix:            "/diagnostic",
		AllowedMethods:        []string{http.MethodPut, http.MethodPost, http.MethodDelete},
		StaticPathPrefixes:    []string{"/api/v1/"},
		ConnectTimeout:        budget,
		ReadHeaderTimeout:     budget,
		IdleTimeout:           budget,
		ResponseHeaderTimeout: budget,
		DrainTimeout:          budget,
		MaxBodySize:           10 * units.ByteSize(1<<30),
		MaxConcurrentUploads:  1,
	}
}

// start serves cfg. A nil cfg.Policy becomes a passthrough policy with the
// given inline rules.
func start(t *testing.T, cfg dumps.Config, inline ...rules.Rule) *gateway {
	t.Helper()
	g := &gateway{reader: sdkmetric.NewManualReader(), logs: make(chan observer.LoggedEntry, 256)}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(g.reader))
	shared, err := telemetry.New(mp, scope, "dumps")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Policy == nil {
		set, err := rules.Inline(inline, rules.Dumps)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Policy = rules.NewPolicy(rules.Passthrough, set, cfg.Upstream != nil,
			func() { shared.PassthroughWithoutUpstream(context.Background()) })
	}
	cfg.Metrics, cfg.MeterProvider, cfg.Scope = shared, mp, scope
	cfg.Logger = zap.New(chanCore{LevelEnabler: zapcore.DebugLevel, ch: g.logs})
	g.srv, err = dumps.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g.addr = ln.Addr().String()
	served := make(chan error, 1)
	go func() { served <- g.srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = g.srv.Shutdown(context.Background())
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve returned %v", err)
		}
	})
	return g
}

// next returns the next log record within d.
func (g *gateway) next(t *testing.T, d time.Duration) observer.LoggedEntry {
	t.Helper()
	select {
	case e := <-g.logs:
		return e
	case <-time.After(d):
		t.Fatalf("no log record within %v", d)
		return observer.LoggedEntry{}
	}
}

// decided waits up to d for the record of one decided upload and checks
// its outcome. finish records the metrics before the log, so the metrics are
// complete once it returns.
func (g *gateway) decided(t *testing.T, d time.Duration, outcome string) map[string]any {
	t.Helper()
	f := g.next(t, d).ContextMap()
	if f["outcome"] != outcome {
		t.Fatalf("outcome %v; want %s (record %v)", f["outcome"], outcome, f)
	}
	return f
}

// sum returns the value of the int64 sum name with exactly labels, or 0.
func (g *gateway) sum(t *testing.T, name string, labels map[string]string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := g.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var kvs []attribute.KeyValue
	for k, v := range labels {
		kvs = append(kvs, attribute.String(k, v))
	}
	want := attribute.NewSet(kvs...)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if s, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range s.DataPoints {
					if dp.Attributes.Equals(&want) {
						return dp.Value
					}
				}
			}
		}
	}
	return 0
}

var dumpsSurface = map[string]string{"surface": "dumps"}

func uploadBytes(typ, outcome string) map[string]string {
	return map[string]string{"dump_type": typ, "outcome": outcome}
}

// dumpPath is a diagtools upload path for file.
func dumpPath(ns, file string) string {
	return "/diagnostic/" + ns + "/2026/11/30/10/00/00/pod-1_1732924800000/" + file
}

var tdPath = dumpPath("ns", "thread.td.txt")

// requireForwarded sends a complete thread dump on a new connection and
// requires the upstream to answer 201 after it read the body through EOF.
func (g *gateway) requireForwarded(t *testing.T, u *httpfixture.Upstream) {
	t.Helper()
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, tdPath, nil, []byte("second"), false); err != nil {
		t.Fatal(err)
	}
	resp, _, err := c.Response(long)
	if err != nil {
		t.Fatalf("second upload: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("second upload got %d; want 201 from the upstream", resp.StatusCode)
	}
	requireReceived(t, u, "second")
	g.decided(t, long, "forwarded")
}

// requireReceived requires that the upstream has already read body through
// EOF.
func requireReceived(t *testing.T, u *httpfixture.Upstream, body string) {
	t.Helper()
	for {
		select {
		case r := <-u.Received:
			if string(r.Body) == body {
				if !r.Complete {
					t.Fatalf("the upstream got %q without its end", body)
				}
				return
			}
		default:
			t.Fatalf("the upstream had not read %q through EOF when the client got the answer", body)
		}
	}
}

// awaitReceived returns the next record the upstream read.
func awaitReceived(t *testing.T, u *httpfixture.Upstream) httpfixture.Recorded {
	t.Helper()
	select {
	case r := <-u.Received:
		return r
	case <-time.After(long):
		t.Fatal("the upstream read no request")
		return httpfixture.Recorded{}
	}
}

// sequence runs the i-th behavior on the i-th connection and the last one on
// every later connection.
func sequence(bs ...func(*httpfixture.Conn)) func(*httpfixture.Conn) {
	var n atomic.Int64
	return func(c *httpfixture.Conn) {
		bs[min(int(n.Add(1))-1, len(bs)-1)](c)
	}
}

var answer201 = httpfixture.Answer(http.StatusCreated, "")

// chanCore is a zap core that sends each entry with its fields to ch.
type chanCore struct {
	zapcore.LevelEnabler
	fields []zapcore.Field
	ch     chan observer.LoggedEntry
}

func (c chanCore) With(f []zapcore.Field) zapcore.Core {
	c.fields = append(slices.Clone(c.fields), f...)
	return c
}

func (c chanCore) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(e.Level) {
		return ce.AddCore(e, c)
	}
	return ce
}

func (c chanCore) Write(e zapcore.Entry, f []zapcore.Field) error {
	c.ch <- observer.LoggedEntry{Entry: e, Context: append(slices.Clone(c.fields), f...)}
	return nil
}

func (chanCore) Sync() error { return nil }

func ptr[T any](v T) *T { return &v }
