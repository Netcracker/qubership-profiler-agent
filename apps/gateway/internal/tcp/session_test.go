package tcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/emulator"
	wireio "github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	protocol "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/tcpfixture"
)

// TestSessionEnds has one row per session end reason and per event of each
// state. Each row checks how the agent leg ends (or, when the agent ended
// it, how the upstream leg ends), the end counter with its state, the
// upstream errors, the active gauge, and the level of the end record.
func TestSessionEnds(t *testing.T) {
	closedAddr := tcpfixture.ClosedAddr(t)
	rows := []struct {
		name    string
		cfg     func(*Config)
		prepare func(*harness)
		run     func(*harness)
		reason  string
		state   state
		upErrs  int64
		level   zapcore.Level
	}{
		{
			name: "a connection over max_connections is reset",
			cfg:  func(c *Config) { c.MaxConnections = 1 },
			run: func(h *harness) {
				h.agent() // takes the only slot and stays in handshake
				// The reset can arrive before the dial returns.
				c, err := net.Dial("tcp", h.addr)
				if err != nil {
					if !errors.Is(err, syscall.ECONNRESET) {
						h.t.Fatalf("dial: %v", err)
					}
					return
				}
				defer func() { _ = c.Close() }()
				testkit.RequireEnd(h.t, c, testkit.RST, wait)
			},
			reason: reasonRefused, state: admission,
		},
		{
			name: "an agent that sends nothing and closes is reset",
			run: func(h *harness) {
				a := h.agent()
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonBadHandshake, state: handshake, level: zapcore.DebugLevel,
		},
		{
			name: "an agent that closes mid-handshake is reset",
			run: func(h *harness) {
				a := h.agent()
				write(h.t, a, hs[:5])
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonBadHandshake, state: handshake, level: zapcore.InfoLevel,
		},
		{
			name: "a first command other than the handshake is reset",
			run: func(h *harness) {
				a := h.agent()
				write(h.t, a, []byte{byte(protocol.COMMAND_GET_PROTOCOL_VERSION)})
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonBadHandshake, state: handshake, level: zapcore.InfoLevel,
		},
		{
			name: "an agent that resets mid-handshake",
			run: func(h *harness) {
				a := h.agent()
				write(h.t, a, hs[:5])
				tcpfixture.Reset(a)
				h.awaitEnd(wait)
			},
			reason: reasonAgentError, state: handshake, level: zapcore.DebugLevel,
		},
		{
			name: "a handshake that does not arrive expires",
			cfg:  func(c *Config) { c.HandshakeTimeout = budget },
			run: func(h *harness) {
				testkit.RequireEnd(h.t, h.agent(), testkit.RST, 2*budget)
			},
			reason: reasonExpired, state: handshake, level: zapcore.InfoLevel,
		},
		{
			name: "a refused dial resets the agent",
			cfg:  func(c *Config) { c.Upstream = closedAddr },
			run: func(h *harness) {
				a := h.agent()
				write(h.t, a, hs)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonDialFailed, state: dial, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "a dial that hangs expires and is canceled",
			cfg:  func(c *Config) { c.ConnectTimeout = budget },
			prepare: func(h *harness) {
				h.srv.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
			},
			run: func(h *harness) {
				a := h.agent()
				write(h.t, a, hs)
				testkit.RequireEnd(h.t, a, testkit.RST, 2*budget)
			},
			reason: reasonExpired, state: dial, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that never answers the version expires",
			cfg:  func(c *Config) { c.UpstreamReplyTimeout = budget },
			run: func(h *harness) {
				a, up := h.upstreamReply()
				testkit.RequireEnd(h.t, a, testkit.RST, 2*budget)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
			},
			reason: reasonExpired, state: upstreamReply, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that closes before its reply",
			run: func(h *harness) {
				a, up := h.upstreamReply()
				_ = up.Close()
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonUpstreamClosed, state: upstreamReply, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that resets before its reply",
			run: func(h *harness) {
				a, up := h.upstreamReply()
				tcpfixture.Reset(up)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonUpstreamError, state: upstreamReply, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an agent that resets before the upstream reply",
			run: func(h *harness) {
				a, up := h.upstreamReply()
				tcpfixture.Reset(a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
			},
			reason: reasonAgentError, state: upstreamReply, level: zapcore.DebugLevel,
		},
		{
			name: "an agent EOF before the upstream reply half-closes and gets the reply",
			run: func(h *harness) {
				a, up := h.upstreamReply()
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
				write(h.t, up, tcpfixture.Version())
				_ = up.Close()
				if got := readN(h.t, a, 8); !bytes.Equal(got, tcpfixture.Version()) {
					h.t.Fatalf("the agent read %x; want the version", got)
				}
				testkit.RequireEnd(h.t, a, testkit.EOF, wait)
			},
			reason: reasonAgentClosed, state: halfClose, level: zapcore.DebugLevel,
		},
		{
			name: "an upstream that closes a relaying session",
			run: func(h *harness) {
				a, up := h.relay()
				_ = up.Close()
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonUpstreamClosed, state: relay, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that resets a relaying session",
			run: func(h *harness) {
				a, up := h.relay()
				tcpfixture.Reset(up)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonUpstreamError, state: relay, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an agent that resets a relaying session",
			run: func(h *harness) {
				a, up := h.relay()
				tcpfixture.Reset(a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
			},
			reason: reasonAgentError, state: relay, level: zapcore.DebugLevel,
		},
		{
			name: "an agent EOF in relay half-closes and the upstream finishes",
			run: func(h *harness) {
				a, up := h.relay()
				write(h.t, a, []byte("last"))
				closeWrite(h.t, a)
				readN(h.t, up, 4)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
				write(h.t, up, []byte("answer"))
				_ = up.Close()
				readN(h.t, a, 6)
				testkit.RequireEnd(h.t, a, testkit.EOF, wait)
			},
			reason: reasonAgentClosed, state: halfClose, level: zapcore.DebugLevel,
		},
		{
			name: "a relay with both copies reading expires at idle_timeout",
			cfg:  func(c *Config) { c.IdleTimeout = budget },
			run: func(h *harness) {
				a, _ := h.relay()
				testkit.RequireEnd(h.t, a, testkit.RST, 2*budget)
			},
			reason: reasonExpired, state: relay, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "a relay blocked writing to the upstream expires at upstream_write_timeout",
			cfg:  func(c *Config) { c.UpstreamWriteTimeout = budget },
			run: func(h *harness) {
				a, _ := h.relay()
				// The idle_timeout is a minute, so an end within the wait
				// comes from the upstream_write_timeout. The agent is blocked
				// writing, so the reset fails its write, and the read after
				// it sees only the end of the stream.
				select {
				case err := <-tcpfixture.Flood(a):
					if !isWriteReset(err) {
						h.t.Fatalf("the agent write failed with %v; want a reset", err)
					}
				case <-time.After(wait):
					h.t.Fatalf("the session did not end within %v", wait)
				}
			},
			reason: reasonExpired, state: relay, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "a relay blocked writing to an agent that stopped reading expires at idle_timeout",
			cfg:  func(c *Config) { c.IdleTimeout = budget },
			run: func(h *harness) {
				a, up := h.relay()
				tcpfixture.Flood(up)
				h.awaitEnd(wait)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonExpired, state: relay, level: zapcore.InfoLevel,
		},
		{
			name: "a write to an agent that stopped reading expires at idle_timeout while the agent sends",
			cfg:  func(c *Config) { c.IdleTimeout = budget },
			run: func(h *harness) {
				a, up := h.relay()
				tcpfixture.Flood(up)
				sent := trickle(a)
				h.awaitEnd(2 * budget)
				// Nothing reads the agent socket, so the reset fails its next write.
				requireWriteReset(h.t, sent)
			},
			reason: reasonExpired, state: relay, level: zapcore.InfoLevel,
		},
		{
			name: "a write to an upstream that stopped reading expires at upstream_write_timeout while it sends",
			cfg:  func(c *Config) { c.UpstreamWriteTimeout = budget },
			run: func(h *harness) {
				a, up := h.relay()
				flood := tcpfixture.Flood(a)
				trickle(up)
				h.awaitEnd(2 * budget)
				// The agent is blocked writing, so the reset fails its write.
				requireWriteReset(h.t, flood)
			},
			reason: reasonExpired, state: relay, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that keeps its side open after the agent EOF expires",
			cfg:  func(c *Config) { c.HalfCloseTimeout = budget },
			run: func(h *harness) {
				a, up := h.relay()
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
				testkit.RequireEnd(h.t, a, testkit.RST, 2*budget)
			},
			reason: reasonExpired, state: halfClose, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an agent that stops reading after its EOF expires in half_close",
			cfg:  func(c *Config) { c.HalfCloseTimeout = budget },
			run: func(h *harness) {
				a, up := h.relay()
				closeWrite(h.t, a)
				tcpfixture.Flood(up)
				h.awaitEnd(2 * budget)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonExpired, state: halfClose, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an upstream that resets after the agent EOF",
			run: func(h *harness) {
				a, up := h.relay()
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
				tcpfixture.Reset(up)
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonUpstreamError, state: halfClose, upErrs: 1, level: zapcore.WarnLevel,
		},
		{
			name: "an agent that resets after its EOF",
			run: func(h *harness) {
				a, up := h.relay()
				closeWrite(h.t, a)
				testkit.RequireEnd(h.t, up, testkit.EOF, wait)
				tcpfixture.Reset(a)
				tcpfixture.Flood(up)
				h.awaitEnd(wait)
			},
			reason: reasonAgentError, state: halfClose, level: zapcore.DebugLevel,
		},
		{
			name: "shutdown resets a relaying session",
			run: func(h *harness) {
				a, _ := h.relay()
				if err := h.srv.Shutdown(context.Background()); err != nil {
					h.t.Fatalf("shutdown: %v", err)
				}
				testkit.RequireEnd(h.t, a, testkit.RST, wait)
			},
			reason: reasonShutdown, state: relay, level: zapcore.DebugLevel,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, row.cfg)
			if row.prepare != nil {
				row.prepare(h)
			}
			h.serve(nil)
			row.run(h)
			h.requireEnded(row.reason, row.state, row.upErrs, row.level)
		})
	}
}

// trickle writes one byte to c every 50 ms, so the session sees progress on
// that leg, until a write fails. It sends the write error on the returned
// channel.
func trickle(c net.Conn) <-chan error {
	done := make(chan error, 1)
	go func() {
		for {
			if _, err := c.Write([]byte{0}); err != nil {
				done <- err
				return
			}
			<-time.After(50 * time.Millisecond)
		}
	}()
	return done
}

// isWriteReset reports whether err is how a write fails after the peer reset
// the connection: ECONNRESET, and on macOS also EPIPE. macOS returns EPIPE after
// a close with a FIN too, so there the check cannot tell a reset from a close.
// Linux keeps the two apart, so EPIPE is not accepted there.
func isWriteReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) ||
		runtime.GOOS == "darwin" && errors.Is(err, syscall.EPIPE)
}

// requireWriteReset fails the test unless the write that sends on failed
// ends with a reset within the wait.
func requireWriteReset(t testing.TB, failed <-chan error) {
	t.Helper()
	select {
	case err := <-failed:
		if !isWriteReset(err) {
			t.Fatalf("the agent write failed with %v; want a reset", err)
		}
	case <-time.After(wait):
		t.Fatalf("the agent write did not fail within %v", wait)
	}
}

// The leaking agent abandons a socket after its version read times out and
// reconnects on a new one. With max_connections=2 and an upstream that never
// answers, each abandoned session frees its slot within the
// upstream_reply_timeout, so a third agent gets in.
func TestLeakingAgentFreesItsSlotWithinUpstreamReplyTimeout(t *testing.T) {
	h := startHarness(t, func(c *Config) {
		c.MaxConnections = 2
		c.UpstreamReplyTimeout = budget
	})
	var leaked []*net.TCPConn
	for range 2 {
		a := h.agent()
		write(t, a, hs)
		tcpfixture.Accept(t, h.ups, wait)
		if err := a.SetReadDeadline(time.Now().Add(budget / 2)); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Read(make([]byte, 8)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("the version read ended with %v; want a timeout", err)
		}
		leaked = append(leaked, a)
	}
	testkit.RequireEnd(t, leaked[0], testkit.RST, budget)

	third := h.agent()
	write(t, third, hs)
	up := tcpfixture.Accept(t, h.ups, wait)
	readN(t, up, len(hs))
	write(t, up, tcpfixture.Version())
	readN(t, third, 8)

	testkit.RequireEnd(t, leaked[1], testkit.RST, budget)
	testkit.RequireMetric(t, h.reader, ConnectionsClosed, map[string]string{"reason": reasonExpired, "state": "upstream_reply"}, 2)
	testkit.RequireMetric(t, h.reader, telemetry.UpstreamErrors, map[string]string{"surface": "tcp"}, 2)
	testkit.RequireMetric(t, h.reader, ConnectionsActive, map[string]string{"mode": "passthrough"}, 1)
}

// An agent that goes silent mid-session leaves the collector to end the
// session at its read deadline. The scale is the real one divided by 100:
// the collector reads for 40 s, the agent times out at 30 s, and
// idle_timeout is 60 s.
func TestSilentAgentEndsAsAgentSilent(t *testing.T) {
	collector := tcpfixture.StartCollector(t, 400*time.Millisecond)
	h := newHarness(t, func(c *Config) {
		c.Upstream = collector.Addr
		c.IdleTimeout = 600 * time.Millisecond
	})
	h.srv.agentSilence = 300 * time.Millisecond
	h.serve(nil)

	a := tcpfixture.DialAgent(t, h.addr, "pod-1")
	if v, err := a.ReadVersion(); err != nil || v != protocol.PROTOCOL_VERSION_V2 {
		t.Fatalf("version %d, %v; want %d", v, err, protocol.PROTOCOL_VERSION_V2)
	}
	handle, err := a.InitStream("calls")
	if err != nil {
		t.Fatalf("init stream: %v", err)
	}
	if err := a.Send(handle, []byte("data")); err != nil {
		t.Fatalf("send: %v", err)
	}
	if err := a.Acks(); err != nil {
		t.Fatalf("acks: %v", err)
	}
	testkit.RequireEnd(t, a.Conn, testkit.RST, 2*400*time.Millisecond)
	h.requireEnded(reasonAgentSilent, relay, 0, zapcore.DebugLevel)
}

// A live agent whose ack reads lag 20 s behind a 60 s idle_timeout is never
// cut, at a third of the idle_timeout here.
func TestSlowButAliveAcksAreNotCut(t *testing.T) {
	const idle = 600 * time.Millisecond
	collector := tcpfixture.StartCollector(t, wait)
	h := startHarness(t, func(c *Config) {
		c.Upstream = collector.Addr
		c.IdleTimeout = idle
	})
	a := tcpfixture.DialAgent(t, h.addr, "pod-1")
	if _, err := a.ReadVersion(); err != nil {
		t.Fatalf("version: %v", err)
	}
	handle, err := a.InitStream("calls")
	if err != nil {
		t.Fatalf("init stream: %v", err)
	}
	start := time.Now()
	for time.Since(start) < 2*idle {
		if err := a.Send(handle, []byte("data")); err != nil {
			t.Fatalf("send: %v", err)
		}
		<-time.After(idle / 3)
		if err := a.Acks(); err != nil {
			t.Fatalf("acks: %v", err)
		}
	}
	h.requireOpen()
	closeWrite(t, a.Conn)
	testkit.RequireEnd(t, a.Conn, testkit.EOF, wait)
	h.requireEnded(reasonAgentClosed, halfClose, 0, zapcore.DebugLevel)
}

// An upstream that stops reading for longer than idle_timeout, and for less
// than upstream_write_timeout, delays the agent and does not cut it.
func TestUpstreamThatStopsReadingBelowUpstreamWriteTimeoutIsNotCut(t *testing.T) {
	const idle = budget
	h := startHarness(t, func(c *Config) { c.IdleTimeout = idle })
	a, up := h.relay()
	// More than the socket buffers of the three hops hold, so the gateway
	// blocks writing to the upstream.
	data := make([]byte, 32<<20)
	sent := testkit.Do(func() (int, error) {
		n, err := a.Write(data)
		if err == nil {
			err = a.CloseWrite()
		}
		return n, err
	})
	readN(t, up, 64<<10)
	<-time.After(2 * idle)
	if err := up.SetReadDeadline(time.Now().Add(wait)); err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, up)
	if err != nil || n != int64(len(data)-64<<10) {
		t.Fatalf("the upstream read %d bytes, %v; want %d", n, err, len(data)-64<<10)
	}
	if r := testkit.Await(t, sent, wait); r.Err != nil {
		t.Fatalf("agent write: %v", r.Err)
	}
	_ = up.Close()
	testkit.RequireEnd(t, a, testkit.EOF, wait)
	h.requireEnded(reasonAgentClosed, halfClose, 0, zapcore.DebugLevel)
}

// The upstream receives the agent's stream byte for byte: the handshake,
// the bytes read ahead with it, and the bytes copied after it.
func TestReplayAndCopyAreByteIdentical(t *testing.T) {
	h := startHarness(t, nil)
	a := h.agent()
	tail := make([]byte, 1<<20)
	_, _ = rand.Read(tail)
	stream := append(bytes.Clone(hs), tail...)
	sent := testkit.Do(func() (int, error) { return a.Write(stream) })
	up := tcpfixture.Accept(t, h.ups, wait)
	if got := readN(t, up, len(stream)); !bytes.Equal(got, stream) {
		t.Fatal("the upstream received a stream that differs from the agent's")
	}
	if r := testkit.Await(t, sent, wait); r.Err != nil {
		t.Fatalf("agent write: %v", r.Err)
	}
	// The half-close follows the last counted write, so the upstream EOF
	// orders the counter before the check.
	closeWrite(t, a)
	testkit.RequireEnd(t, up, testkit.EOF, wait)
	testkit.RequireMetric(t, h.reader, telemetry.BytesForwarded, map[string]string{"surface": "tcp"}, int64(len(stream)))
}

// The emulator agent relayed into a real collector delivers its data intact.
func TestPassthroughIntoACollectorKeepsDataIntact(t *testing.T) {
	collector := tcpfixture.StartCollector(t, wait)
	h := startHarness(t, func(c *Config) { c.Upstream = collector.Addr })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ac := emulator.PrepareAgent(ctx, cancel, nil, "pod-1").Prepare(emulator.ConnectionOpts{
		ProtocolAddress: h.addr,
		Timeout:         wireio.TcpTimeout{ConnectTimeout: wait, SessionTimeout: wait, ReadTimeout: wait, WriteTimeout: wait},
	})
	if err := ac.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := ac.InitializeConnection(protocol.PROTOCOL_VERSION_V3, "ns", "svc", "pod-1"); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if ac.ServerVersion() != protocol.PROTOCOL_VERSION_V2 {
		t.Fatalf("server version %d; want %d", ac.ServerVersion(), protocol.PROTOCOL_VERSION_V2)
	}
	handle, err := ac.CommandInitStream("calls", 0, true)
	if err != nil {
		t.Fatalf("init stream: %v", err)
	}
	var want []byte
	for range 64 {
		chunk := make([]byte, emulator.MaxBufSize)
		_, _ = rand.Read(chunk)
		want = append(want, chunk...)
		if err := ac.CommandRcvData("calls", handle, chunk); err != nil {
			t.Fatalf("rcv data: %v", err)
		}
	}
	if err := ac.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if !bytes.Equal(collector.Data("calls"), want) {
		t.Fatal("the collector stored data that differs from what the agent sent")
	}
	_ = ac.Close()
	h.requireEnded(reasonAgentClosed, halfClose, 0, zapcore.DebugLevel)
}
