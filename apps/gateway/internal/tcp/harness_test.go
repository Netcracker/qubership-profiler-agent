package tcp

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/tcpfixture"
)

// budget is the one budget a test shortens. A test asserts an expiry within
// twice the budget.
const budget = 300 * time.Millisecond

// wait bounds every wait for an event that no budget governs.
const wait = 5 * time.Second

var hs = tcpfixture.Handshake("pod-1_1700000000000", "svc", "ns")

// harness is a Server on 127.0.0.1 in passthrough mode, an upstream whose
// connections the test scripts, and the metrics and logs the server records.
type harness struct {
	t      testing.TB
	srv    *Server
	addr   string
	ups    <-chan *net.TCPConn
	reader *sdkmetric.ManualReader
	mp     *sdkmetric.MeterProvider
	logger *zap.Logger
	policy *rules.Policy
	logs   *observer.ObservedLogs
	ends   chan string
	ended  string
}

// newHarness builds a server whose budgets are a minute unless cfg changes
// them. The server does not accept until serve.
func newHarness(t testing.TB, cfg func(*Config)) *harness {
	t.Helper()
	upAddr, ups := tcpfixture.Listen(t)
	c := Config{
		Upstream:             upAddr,
		ConnectTimeout:       time.Minute,
		HandshakeTimeout:     time.Minute,
		UpstreamReplyTimeout: time.Minute,
		IdleTimeout:          time.Minute,
		UpstreamWriteTimeout: time.Minute,
		HalfCloseTimeout:     time.Minute,
		MaxConnections:       8,
		CopyBufferSize:       32 << 10,
	}
	if cfg != nil {
		cfg(&c)
	}
	reader := sdkmetric.NewManualReader()
	logger, logs := testkit.NewLogger(zapcore.DebugLevel)
	policy := rules.NewPolicy(rules.Passthrough, nil, true, func() {})
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	srv, err := New(c, policy, failDiscarder{t}, mp, logger)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	h := &harness{t: t, srv: srv, ups: ups, reader: reader, mp: mp, logger: logger, policy: policy, logs: logs,
		ends: make(chan string, 64)}
	srv.onEnd = func(reason string) { h.ends <- reason }
	return h
}

// serve starts accepting on l, or on a new listener when l is nil. Cleanup
// shuts the server down and checks that Serve returned nil.
func (h *harness) serve(l net.Listener) *harness {
	h.t.Helper()
	if l == nil {
		var err error
		if l, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			h.t.Fatalf("listen: %v", err)
		}
	}
	h.addr = l.Addr().String()
	served := testkit.Do(func() (struct{}, error) { return struct{}{}, h.srv.Serve(l) })
	h.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		if err := h.srv.Shutdown(ctx); err != nil {
			h.t.Errorf("shutdown: %v", err)
		}
		if r := testkit.Await(h.t, served, wait); r.Err != nil {
			h.t.Errorf("serve: %v", r.Err)
		}
	})
	return h
}

func startHarness(t testing.TB, cfg func(*Config)) *harness {
	t.Helper()
	return newHarness(t, cfg).serve(nil)
}

// failDiscarder fails the test when a session is discarded.
type failDiscarder struct{ t testing.TB }

func (d failDiscarder) ServeConn(_ context.Context, c net.Conn) {
	d.t.Errorf("a passthrough test discarded a session")
	_ = c.Close()
}

func (failDiscarder) Stop() {}

// agent connects an agent that has not sent anything yet.
func (h *harness) agent() *net.TCPConn { return tcpfixture.Dial(h.t, h.addr) }

// upstreamReply returns an agent and the upstream leg of its session after
// the upstream received the replayed handshake.
func (h *harness) upstreamReply() (agent, up *net.TCPConn) {
	h.t.Helper()
	agent = h.agent()
	write(h.t, agent, hs)
	up = tcpfixture.Accept(h.t, h.ups, wait)
	if got := readN(h.t, up, len(hs)); string(got) != string(hs) {
		h.t.Fatalf("the upstream received %x; want the handshake %x", got, hs)
	}
	return agent, up
}

// relay returns an agent and the upstream leg of a session in relay: the
// agent has read the upstream's version reply.
func (h *harness) relay() (agent, up *net.TCPConn) {
	h.t.Helper()
	agent, up = h.upstreamReply()
	write(h.t, up, tcpfixture.Version())
	readN(h.t, agent, 8)
	return agent, up
}

// awaitEnd waits for the first session end and returns its reason.
func (h *harness) awaitEnd(d time.Duration) string {
	h.t.Helper()
	if h.ended != "" {
		return h.ended
	}
	select {
	case h.ended = <-h.ends:
		return h.ended
	case <-time.After(d):
		h.t.Fatalf("no session ended within %v", d)
		return ""
	}
}

// requireOpen fails the test if a session has ended.
func (h *harness) requireOpen() {
	h.t.Helper()
	select {
	case r := <-h.ends:
		h.t.Fatalf("a session ended with %s; want it open", r)
	default:
	}
}

// requireEnded checks the end counters, the upstream errors, that no
// session stays active, and the level of the end record.
func (h *harness) requireEnded(reason string, st state, upstreamErrors int64, level zapcore.Level) {
	h.t.Helper()
	if got := h.awaitEnd(wait); got != reason {
		h.t.Fatalf("the session ended with %s; want %s", got, reason)
	}
	testkit.RequireMetric(h.t, h.reader, ConnectionsClosed, map[string]string{"reason": reason, "state": st.String()}, 1)
	requireCount(h.t, h.reader, telemetry.UpstreamErrors, map[string]string{"surface": "tcp"}, upstreamErrors)
	testkit.RequireMetric(h.t, h.reader, ConnectionsActive, map[string]string{"mode": "passthrough"}, 0)
	testkit.RequireMetric(h.t, h.reader, ConnectionsActive, map[string]string{"mode": "discard"}, 0)
	if reason == reasonRefused {
		return
	}
	records := h.logs.FilterMessage("Agent connection ended").FilterField(zap.String("reason", reason)).All()
	if len(records) != 1 || records[0].Level != level {
		h.t.Fatalf("end records for %s: %v; want one at %v", reason, records, level)
	}
}

// requireCount is testkit.RequireMetric, except that a counter that never
// recorded counts as 0.
func requireCount(t testing.TB, reader *sdkmetric.ManualReader, name string, labels map[string]string, want int64) {
	t.Helper()
	if want == 0 {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("collect metrics: %v", err)
		}
		found := false
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				found = found || m.Name == name
			}
		}
		if !found {
			return
		}
	}
	testkit.RequireMetric(t, reader, name, labels, want)
}

func write(t testing.TB, c net.Conn, b []byte) {
	t.Helper()
	if _, err := c.Write(b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func readN(t testing.TB, c net.Conn, n int) []byte {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(wait)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(c, b); err != nil {
		t.Fatalf("read %d bytes: %v", n, err)
	}
	return b
}

func closeWrite(t testing.TB, c *net.TCPConn) {
	t.Helper()
	if err := c.CloseWrite(); err != nil {
		t.Fatalf("close write: %v", err)
	}
}
