package tcp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/common"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/tcpfixture"
)

// discardNS is a rules file that discards the namespace of every test agent.
const discardNS = "rules: [{match: {namespace: ns}, mode: discard}]"

const pod = "pod-1_1700000000000"

// discarding replaces the harness discarder with the real one.
func (h *harness) discarding() *harness {
	h.t.Helper()
	d, err := NewDiscarder(0, server.DefaultRequiredRotationSize, h.mp, h.logger)
	if err != nil {
		h.t.Fatalf("new discarder: %v", err)
	}
	h.srv.discarder = d
	return h
}

// setRules loads file as the rules file of the harness policy.
func (h *harness) setRules(file string) {
	h.t.Helper()
	f, err := rules.Load([]byte(file))
	if err != nil {
		h.t.Fatalf("load rules: %v", err)
	}
	h.policy.SetFile(f.For(rules.TCP))
}

// nextEnd returns the reason of the next session end.
func (h *harness) nextEnd() string {
	h.t.Helper()
	select {
	case r := <-h.ends:
		return r
	case <-time.After(wait):
		h.t.Fatalf("no session ended within %v", wait)
		return ""
	}
}

func TestDiscardServesAFullSessionAndLogsThroughZap(t *testing.T) {
	h := newHarness(t, nil).discarding()
	h.setRules(discardNS)
	h.serve(nil)

	stdout := log.CaptureAsString(func() {
		a := tcpfixture.DialAgent(t, h.addr, pod)
		if v, err := a.ReadVersion(); err != nil || v != server.ProtocolVersion {
			t.Fatalf("version reply %d, %v; want %d", v, err, server.ProtocolVersion)
		}
		handle, err := a.InitStream("trace")
		if err != nil || handle == (common.Uuid{}) {
			t.Fatalf("stream handle %v, %v; want a non-nil handle", handle, err)
		}
		for range 3 {
			if err := a.Send(handle, bytes.Repeat([]byte{'x'}, 1024)); err != nil {
				t.Fatalf("send: %v", err)
			}
			if err := a.Acks(); err != nil {
				t.Fatalf("acks: %v", err)
			}
		}
		closeWrite(t, a.Conn)
		testkit.RequireEnd(t, a.Conn, testkit.EOF, wait)
		h.requireEnded(reasonDiscardEnded, discard, 0, zapcore.DebugLevel)
	}, true)

	if stdout != "" {
		t.Fatalf("the discard server wrote to stdout: %q", stdout)
	}
	records := h.logs.FilterMessageSnippet("Received GET_PROTOCOL_VERSION_V2").All()
	if len(records) != 1 || records[0].Level != zapcore.DebugLevel {
		t.Fatalf("handshake records: %v; want one at debug", records)
	}
	want := map[string]any{"namespace": "ns", "service": "svc", "pod": pod}
	if got := records[0].ContextMap(); len(got) != len(want) || got["namespace"] != "ns" || got["service"] != "svc" ||
		got["pod"] != pod {
		t.Fatalf("handshake record fields %v; want %v", got, want)
	}
}

func TestDiscardCountsTheReplayedHandshake(t *testing.T) {
	h := newHarness(t, nil).discarding()
	h.setRules(discardNS)
	h.serve(nil)

	agent := h.agent()
	write(t, agent, hs)
	readN(t, agent, 8)
	closeWrite(t, agent)

	testkit.RequireEnd(t, agent, testkit.EOF, wait)
	h.requireEnded(reasonDiscardEnded, discard, 0, zapcore.DebugLevel)
	testkit.RequireMetric(t, h.reader, telemetry.BytesDiscarded, map[string]string{"surface": "tcp"}, int64(len(hs)))
	testkit.RequireMetric(t, h.reader, ConnectionsTotal, map[string]string{"mode": "discard"}, 1)
}

func TestZapLoggerMapsLevelsAndAddsTheConnection(t *testing.T) {
	logger, logs := testkit.NewLogger(zapcore.InfoLevel)
	z := zapLogger{logger}
	ctx := log.WithConnection(context.Background(), log.Connection{Namespace: "ns", Service: "svc", Pod: pod})
	for _, c := range []struct {
		in   log.Level
		want zapcore.Level
	}{
		{log.ERROR, zapcore.ErrorLevel},
		{log.WARNING, zapcore.WarnLevel},
		{log.INFO, zapcore.InfoLevel},
		{log.DEBUG, zapcore.DebugLevel},
		{log.TRACE, zapcore.DebugLevel},
		{log.EXTRA, zapcore.DebugLevel},
	} {
		if got := z.Enabled(ctx, c.in); got != (c.want >= zapcore.InfoLevel) {
			t.Errorf("Enabled(%s) = %v at the info level", c.in, got)
		}
		z.Log(ctx, c.in, string(c.in))
		if c.want < zapcore.InfoLevel {
			continue
		}
		records := logs.FilterMessage(string(c.in)).All()
		if len(records) != 1 || records[0].Level != c.want || records[0].ContextMap()["pod"] != pod {
			t.Errorf("records for %s: %v; want one at %v with the pod", c.in, records, c.want)
		}
	}
	if n := logs.Len(); n != 3 {
		t.Fatalf("%d records; want 3", n)
	}
}

func TestReloadMovesAConnectedAgentToDiscardAndBack(t *testing.T) {
	h := newHarness(t, nil).discarding().serve(nil)

	agent, up := h.relay()
	h.setRules(discardNS)
	h.srv.Reevaluate()
	testkit.RequireEnd(t, agent, testkit.RST, wait)
	testkit.RequireEnd(t, up, testkit.EOF, wait)
	if r := h.nextEnd(); r != reasonReload {
		t.Fatalf("the passthrough session ended with %s; want reload", r)
	}

	a := tcpfixture.DialAgent(t, h.addr, pod)
	if _, err := a.ReadVersion(); err != nil {
		t.Fatalf("read the version from the discarder: %v", err)
	}
	h.setRules("")
	h.srv.Reevaluate()
	testkit.RequireEnd(t, a.Conn, testkit.RST, wait)
	if r := h.nextEnd(); r != reasonReload {
		t.Fatalf("the discard session ended with %s; want reload", r)
	}

	h.relay()
	h.srv.Reevaluate()
	h.requireOpen()
	closed := map[string]string{"reason": reasonReload}
	for st, n := range map[state]int64{relay: 1, discard: 1} {
		closed["state"] = st.String()
		testkit.RequireMetric(t, h.reader, ConnectionsClosed, closed, n)
	}
	testkit.RequireMetric(t, h.reader, ConnectionsTotal, map[string]string{"mode": "passthrough"}, 2)
	testkit.RequireMetric(t, h.reader, ConnectionsTotal, map[string]string{"mode": "discard"}, 1)
}

func TestReloadResetsASessionInDial(t *testing.T) {
	h := newHarness(t, nil)
	dialing := make(chan struct{}, 1)
	h.srv.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
		dialing <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	h.serve(nil)

	agent := h.agent()
	write(t, agent, hs)
	select {
	case <-dialing:
	case <-time.After(wait):
		t.Fatalf("no dial within %v", wait)
	}
	h.setRules(discardNS)
	h.srv.Reevaluate()

	testkit.RequireEnd(t, agent, testkit.RST, wait)
	h.requireEnded(reasonReload, dial, 0, zapcore.InfoLevel)
}

func TestReloadResetsASessionInUpstreamReply(t *testing.T) {
	h := startHarness(t, nil)

	agent, up := h.upstreamReply()
	h.setRules(discardNS)
	h.srv.Reevaluate()

	testkit.RequireEnd(t, agent, testkit.RST, wait)
	testkit.RequireEnd(t, up, testkit.EOF, wait)
	h.requireEnded(reasonReload, upstreamReply, 0, zapcore.InfoLevel)
}

// blockingDiscarder serves a connection until it is closed and blocks Stop
// until release is closed.
type blockingDiscarder struct{ served, release chan struct{} }

func (d blockingDiscarder) ServeConn(_ context.Context, c net.Conn) {
	d.served <- struct{}{}
	_, _ = io.Copy(io.Discard, c)
	_ = c.Close()
}

func (d blockingDiscarder) Stop() { <-d.release }

func TestShutdownReturnsAtTheDeadlineWhenTheDiscarderBlocks(t *testing.T) {
	h := newHarness(t, nil)
	d := blockingDiscarder{served: make(chan struct{}, 1), release: make(chan struct{})}
	h.srv.discarder = d
	h.setRules(discardNS)
	h.serve(nil)
	t.Cleanup(func() { close(d.release) })

	agent := h.agent()
	write(t, agent, hs)
	select {
	case <-d.served:
	case <-time.After(wait):
		t.Fatalf("no discard session within %v", wait)
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	start := time.Now()
	err := h.srv.Shutdown(ctx)

	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > wait {
		t.Fatalf("shutdown returned %v after %v; want the deadline error at %v", err, time.Since(start), budget)
	}
	testkit.RequireEnd(t, agent, testkit.RST, wait)
	h.requireEnded(reasonShutdown, discard, 0, zapcore.DebugLevel)
}
