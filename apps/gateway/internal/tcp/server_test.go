package tcp

import (
	"io"
	"net"
	"os"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/tcpfixture"
)

// failingListener fails its first fails accepts with EMFILE.
type failingListener struct {
	net.Listener
	fails atomic.Int32
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.fails.Add(-1) >= 0 {
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", syscall.EMFILE)}
	}
	return l.Listener.Accept()
}

func TestAcceptRetriesAfterEMFILE(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fl := &failingListener{Listener: ln}
	fl.fails.Store(3)
	h := newHarness(t, nil).serve(fl)

	a, _ := h.relay()
	_ = a.Close()
	if n := h.logs.FilterMessage("Accept failed; retrying with a backoff").Len(); n != 1 {
		t.Fatalf("%d accept failure records; want 1, the rest rate-limited", n)
	}
	recovered := h.logs.FilterMessage("Accept recovered").FilterField(zap.Int("failures", 3)).All()
	if len(recovered) != 1 || recovered[0].Level != zapcore.InfoLevel {
		t.Fatalf("recovery records %v; want one at info with 3 failures", recovered)
	}
}

func TestBadHandshakeRecordsAreRateLimited(t *testing.T) {
	h := startHarness(t, nil)
	for range 3 {
		a := h.agent()
		write(t, a, []byte{0x08})
		testkit.RequireEnd(t, a, testkit.RST, wait)
	}
	testkit.RequireMetric(t, h.reader, ConnectionsClosed, map[string]string{"reason": reasonBadHandshake, "state": "handshake"}, 3)
	if n := h.logs.FilterField(zap.String("reason", reasonBadHandshake)).Len(); n != 1 {
		t.Fatalf("%d bad handshake records; want 1 per minute", n)
	}
}

// echo serves each connection by writing back every byte it reads.
func echo(b *testing.B) string {
	addr, conns := tcpfixture.Listen(b)
	go func() {
		for c := range conns {
			go func() { _, _ = io.Copy(c, c) }()
		}
	}()
	return addr
}

// BenchmarkEchoRoundTrip1KiB measures one agent connection that writes
// 1 KiB and reads it back from an echoing upstream, per op. "direct" dials
// the upstream itself and "gateway" goes through a relaying session, so the
// difference is the latency the gateway adds to a round trip, two hops each
// way.
func BenchmarkEchoRoundTrip1KiB(b *testing.B) {
	upstream := echo(b)
	run := func(b *testing.B, c net.Conn) {
		msg, got := make([]byte, 1024), make([]byte, 1024)
		b.SetBytes(1024)
		b.ResetTimer()
		for range b.N {
			if _, err := c.Write(msg); err != nil {
				b.Fatal(err)
			}
			if _, err := io.ReadFull(c, got); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.Run("direct", func(b *testing.B) { run(b, tcpfixture.Dial(b, upstream)) })
	b.Run("gateway", func(b *testing.B) {
		h := startHarness(b, func(c *Config) { c.Upstream = upstream })
		a := h.agent()
		write(b, a, hs)
		readN(b, a, len(hs))
		run(b, a)
	})
}

// BenchmarkIdleSessionMemory opens 100 relaying sessions whose copies both
// block in reads, the state of a connected agent between flushes, and
// reports the growth of heap and stacks in use per session. The figure
// includes the benchmark's own two sockets per session.
func BenchmarkIdleSessionMemory(b *testing.B) {
	const n = 100
	h := startHarness(b, func(c *Config) { c.MaxConnections = n })
	var total float64
	for range b.N {
		before := inUse()
		conns := make([]*net.TCPConn, 0, 2*n)
		for range n {
			a, up := h.relay()
			conns = append(conns, a, up)
		}
		total += float64(inUse()-before) / n
		for _, c := range conns {
			tcpfixture.Reset(c)
		}
		for range n {
			<-h.ends
		}
	}
	b.ReportMetric(total/float64(b.N), "B/session")
}

func inUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse + m.StackInuse
}
