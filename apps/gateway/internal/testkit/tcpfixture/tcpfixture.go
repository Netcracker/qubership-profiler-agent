// Package tcpfixture holds the TCP peers the profiler_tcp tests run against:
// raw upstream and agent sockets that a test scripts step by step, a scripted
// agent that speaks the wire protocol, and a real libs/wire collector. Fixture
// goroutines report through channels and never call t.Fatal.
package tcpfixture

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/common"
	wireio "github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	protocol "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
)

// Listen starts a listener on 127.0.0.1 and sends each accepted connection
// on the returned channel. Cleanup closes the listener and every connection.
func Listen(t testing.TB) (string, <-chan *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	conns := make(chan *net.TCPConn, 64)
	var mu sync.Mutex
	var accepted []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, c)
			mu.Unlock()
			conns <- c.(*net.TCPConn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range accepted {
			_ = c.Close()
		}
	})
	return ln.Addr().String(), conns
}

// Accept returns the next connection from conns, or fails the test after d.
func Accept(t testing.TB, conns <-chan *net.TCPConn, d time.Duration) *net.TCPConn {
	t.Helper()
	select {
	case c := <-conns:
		return c
	case <-time.After(d):
		t.Fatalf("no connection within %v", d)
		return nil
	}
}

// ClosedAddr returns a loopback address with no listener behind it.
func ClosedAddr(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// Dial connects to addr. Cleanup closes the connection.
func Dial(t testing.TB, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c.(*net.TCPConn)
}

// Reset closes c with a TCP reset.
func Reset(c *net.TCPConn) {
	_ = c.SetLinger(0)
	_ = c.Close()
}

// Handshake returns the GET_PROTOCOL_VERSION_V2 command the agent opens
// every connection with.
func Handshake(pod, service, namespace string) []byte {
	var b bytes.Buffer
	w := wireio.PrepareTcpWriter(&b)
	ctx := context.Background()
	_ = w.WriteFixedByte(ctx, byte(protocol.COMMAND_GET_PROTOCOL_VERSION_V2))
	_ = w.WriteFixedLong(ctx, protocol.PROTOCOL_VERSION_V3)
	_ = w.WriteFixedString(ctx, pod)
	_ = w.WriteFixedString(ctx, service)
	_ = w.WriteFixedString(ctx, namespace)
	_ = w.Flush()
	return b.Bytes()
}

// Version returns the collector's reply to the handshake.
func Version() []byte {
	return binary.BigEndian.AppendUint64(nil, protocol.PROTOCOL_VERSION_V2)
}

// Flood writes to c until a write fails, and then sends the error on the
// returned channel.
func Flood(c net.Conn) <-chan error {
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 64<<10)
		for {
			if _, err := c.Write(buf); err != nil {
				done <- err
				return
			}
		}
	}()
	return done
}

// Agent speaks the agent side of the wire protocol over Conn, which the
// test owns.
type Agent struct {
	Conn    *net.TCPConn
	r       *wireio.TcpReader
	w       *wireio.TcpWriter
	pending int
}

// DialAgent connects an agent to addr and sends its handshake. Cleanup
// closes the connection.
func DialAgent(t testing.TB, addr, pod string) *Agent {
	t.Helper()
	c := Dial(t, addr)
	a := &Agent{Conn: c, r: wireio.PrepareTcpReader(c), w: wireio.PrepareTcpWriter(c)}
	if _, err := c.Write(Handshake(pod, "svc", "ns")); err != nil {
		t.Fatalf("write the handshake: %v", err)
	}
	return a
}

// ReadVersion reads the collector's reply to the handshake.
func (a *Agent) ReadVersion() (uint64, error) {
	return a.r.ReadFixedLong(context.Background())
}

// InitStream opens the stream name and returns its handle.
func (a *Agent) InitStream(name string) (common.Uuid, error) {
	ctx := context.Background()
	_ = a.w.WriteFixedByte(ctx, byte(protocol.COMMAND_INIT_STREAM_V2))
	_ = a.w.WriteFixedString(ctx, name)
	_ = a.w.WriteFixedInt(ctx, 0)
	_ = a.w.WriteFixedInt(ctx, 1)
	if err := a.w.Flush(); err != nil {
		return common.Uuid{}, err
	}
	h, err := a.r.ReadUuid(ctx)
	for range 2 {
		_, _ = a.r.ReadFixedLong(ctx)
	}
	_, _ = a.r.ReadFixedInt(ctx)
	return h, err
}

// Send writes one RCV_DATA command and a REQUEST_ACK_FLUSH, each of which
// the collector acknowledges.
func (a *Agent) Send(h common.Uuid, data []byte) error {
	ctx := context.Background()
	_ = a.w.WriteFixedByte(ctx, byte(protocol.COMMAND_RCV_DATA))
	_ = a.w.WriteUuid(ctx, h)
	_ = a.w.WriteFixedBuf(ctx, data)
	_ = a.w.WriteFixedByte(ctx, byte(protocol.COMMAND_REQUEST_ACK_FLUSH))
	a.pending += 2
	return a.w.Flush()
}

// Acks reads every pending acknowledgement. It returns an error for
// ACK_ERROR_MAGIC.
func (a *Agent) Acks() error {
	for ; a.pending > 0; a.pending-- {
		b, err := a.r.ReadFixedByte(context.Background())
		if err != nil {
			return err
		}
		if b == protocol.ACK_ERROR_MAGIC {
			return errors.New("the collector sent ACK_ERROR_MAGIC")
		}
	}
	return nil
}

// Collector is a real libs/wire collector on 127.0.0.1 that records the
// data of every stream.
type Collector struct {
	Addr string
	// Disconnected receives one value each time an agent connection ends.
	Disconnected chan struct{}

	mu      sync.Mutex
	streams map[common.UUID]string
	data    map[string][]byte
}

// StartCollector starts a collector whose reads time out after readTimeout.
// Cleanup stops it.
func StartCollector(t testing.TB, readTimeout time.Duration) *Collector {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	c := &Collector{Addr: ln.Addr().String(), Disconnected: make(chan struct{}, 64),
		streams: map[common.UUID]string{}, data: map[string][]byte{}}
	svc := server.PrepareServer(context.Background(), server.ConnectionOpts{
		Timeout: wireio.TcpTimeout{ReadTimeout: readTimeout, WriteTimeout: 2 * time.Second},
		Logger:  &testkit.WireLogger{},
	}, c)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go svc.ServeConn(context.Background(), conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		svc.Stop()
	})
	return c
}

// Data returns the bytes received on the stream name.
func (c *Collector) Data(name string) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Clone(c.data[name])
}

// RegisterPod accepts every pod.
func (c *Collector) RegisterPod(*server.ConnectedPod) error { return nil }

// RegisterStream records the stream name of the handle.
func (c *Collector) RegisterStream(_ context.Context, _ *server.ConnectedPod, h common.Uuid, name string,
	_, _, _ int, _, _ uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.streams[h.ToBin()] = name
	return nil
}

// AppendData records chunk on the stream of the handle.
func (c *Collector) AppendData(_ context.Context, _ *server.ConnectedPod, h common.Uuid, chunk string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := c.streams[h.ToBin()]
	c.data[name] = append(c.data[name], chunk...)
	return len(chunk), nil
}

// PodDisconnected signals Disconnected.
func (c *Collector) PodDisconnected(context.Context, *server.ConnectedPod) {
	c.Disconnected <- struct{}{}
}

// ReceivedCommand does nothing.
func (c *Collector) ReceivedCommand(context.Context, protocol.Command, time.Duration, error) {}

// Read does nothing.
func (c *Collector) Read(context.Context, int, time.Duration, error) {}

// Write does nothing.
func (c *Collector) Write(context.Context, int, time.Duration, error) {}

// PrintDebug does nothing.
func (c *Collector) PrintDebug(context.Context) {}

// Close does nothing.
func (c *Collector) Close(context.Context) {}
