package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	profio "github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	model "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// handshakeBytes encodes a GET_PROTOCOL_VERSION_V2 command the way the agent
// sends it.
func handshakeBytes(t *testing.T, pod, service, namespace string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := profio.PrepareTcpWriter(&buf)
	ctx := context.Background()
	require.NoError(t, w.WriteFixedByte(ctx, byte(model.COMMAND_GET_PROTOCOL_VERSION_V2)))
	require.NoError(t, w.WriteFixedLong(ctx, model.PROTOCOL_VERSION_V3))
	require.NoError(t, w.WriteFixedString(ctx, pod))
	require.NoError(t, w.WriteFixedString(ctx, service))
	require.NoError(t, w.WriteFixedString(ctx, namespace))
	require.NoError(t, w.Flush())
	return buf.Bytes()
}

// requireClosedWithoutData reads c until it ends and fails unless the end is
// EOF or a reset, arrives before the deadline, and no byte was read first.
func requireClosedWithoutData(t *testing.T, c net.Conn, within time.Duration) {
	t.Helper()
	assert.Zero(t, readUntilEnd(t, c, within), "the server must not reply")
}

// readUntilEnd reads c until it ends, fails unless the end is EOF or a reset
// before the deadline, and returns the number of bytes read.
func readUntilEnd(t *testing.T, c net.Conn, within time.Duration) int64 {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(within)); errors.Is(err, io.ErrClosedPipe) {
		return 0 // net.Pipe reports a closed peer here
	} else {
		require.NoError(t, err)
	}
	n, err := io.Copy(io.Discard, c)
	if err == nil {
		return n // io.Copy reports EOF as nil
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("the connection was still open after %v", within)
	}
	if !errors.Is(err, syscall.ECONNRESET) && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("unexpected end of the connection: %v", err)
	}
	return n
}

// readVersion reads the server's 8-byte handshake reply.
func readVersion(t *testing.T, c net.Conn) uint64 {
	t.Helper()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	var buf [8]byte
	_, err := io.ReadFull(c, buf[:])
	require.NoError(t, err)
	return binary.BigEndian.Uint64(buf[:])
}

type record struct {
	level log.Level
	msg   string
	conn  log.Connection
}

// recordingLogger records every record at every level.
type recordingLogger struct {
	mu      sync.Mutex
	records []record
}

func (l *recordingLogger) Enabled(context.Context, log.Level) bool { return true }

func (l *recordingLogger) Log(ctx context.Context, level log.Level, msg string) {
	c, _ := log.ConnectionFrom(ctx)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, record{level, msg, c})
}

func (l *recordingLogger) at(level log.Level) []record {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []record
	for _, r := range l.records {
		if r.level == level {
			out = append(out, r)
		}
	}
	return out
}

// podListener counts registered pods and remembers the last one.
type podListener struct {
	stubListener
	mu   sync.Mutex
	pods []*ConnectedPod
}

func (l *podListener) RegisterPod(p *ConnectedPod) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pods = append(l.pods, p)
	return nil
}

func (l *podListener) registered() []*ConnectedPod {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*ConnectedPod(nil), l.pods...)
}

func testOpts(logger log.Logger) ConnectionOpts {
	return ConnectionOpts{
		Timeout: profio.TcpTimeout{ReadTimeout: 30 * time.Second, WriteTimeout: 2 * time.Second},
		Logger:  logger,
	}
}

// startServer runs Start on an ephemeral port and returns once it is bound.
func startServer(t *testing.T, ss *Service) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- ss.Start(context.Background()) }()
	require.Eventually(t, func() bool { return ss.Addr() != nil }, 5*time.Second, 5*time.Millisecond)
	return done
}

func TestSecondHandshakeClosesTheConnectionWithoutReply(t *testing.T) {
	listener := &podListener{}
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), listener)
	done := startServer(t, ss)
	defer func() { ss.Stop(); require.NoError(t, <-done) }()

	c, err := net.Dial("tcp", ss.Addr().String())
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	hs := handshakeBytes(t, "pod-a_1700000000000", "svc", "ns")
	_, err = c.Write(hs)
	require.NoError(t, err)
	assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, c))

	_, err = c.Write(hs)
	require.NoError(t, err)
	// The read timeout is 30 s, so an end within 2 s comes from the rule.
	requireClosedWithoutData(t, c, 2*time.Second)
	assert.Len(t, listener.registered(), 1, "a second handshake registers no second pod")
}

func TestNonHandshakeFirstCommandClosesTheConnectionWithoutReply(t *testing.T) {
	listener := &podListener{}
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), listener)
	done := startServer(t, ss)
	defer func() { ss.Stop(); require.NoError(t, <-done) }()

	for _, first := range []model.Command{model.COMMAND_RCV_DATA, model.COMMAND_GET_PROTOCOL_VERSION, 0x00} {
		c, err := net.Dial("tcp", ss.Addr().String())
		require.NoError(t, err)
		_, err = c.Write([]byte{byte(first), 0, 0, 0, 0, 0, 0, 0, 0})
		require.NoError(t, err)
		requireClosedWithoutData(t, c, 2*time.Second)
		_ = c.Close()
	}
	assert.Empty(t, listener.registered())
}

// replayConn delivers pre-read bytes before the rest of the socket, the way a
// proxy that read the handshake hands the connection over.
type replayConn struct {
	net.Conn
	r io.Reader
}

func (c *replayConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func TestServeConnServesAReplayedHandshakeThroughTheHostLogger(t *testing.T) {
	logger := &recordingLogger{}
	listener := &podListener{}
	ss := PrepareServer(context.Background(), testOpts(logger), listener)

	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	hs := handshakeBytes(t, "pod-a_1700000000000", "svc", "ns")
	go func() { _, _ = client.Write(hs) }()

	// Read the handshake through a tee, as the gateway does, then replay it.
	var seen bytes.Buffer
	r := profio.PrepareTcpReader(io.TeeReader(server, &seen))
	h, err := model.ReadHandshake(context.Background(), r)
	require.NoError(t, err)
	assert.Equal(t, "ns", h.Namespace)

	handOff := time.Now()
	served := make(chan struct{})
	stdout := make(chan string, 1)
	go func() {
		stdout <- log.CaptureAsString(func() {
			ss.ServeConn(context.Background(), &replayConn{server, io.MultiReader(&seen, server)})
		}, true)
		close(served)
	}()

	assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, client))
	require.NoError(t, client.Close())
	<-served

	pods := listener.registered()
	require.Len(t, pods, 1)
	assert.Equal(t, "pod-a_1700000000000", pods[0].PodName)
	assert.GreaterOrEqual(t, pods[0].RestartTimeMs, handOff.UnixMilli(), "the restart time is taken at hand-off")

	var found bool
	for _, rec := range logger.at(log.DEBUG) {
		if bytes.Contains([]byte(rec.msg), []byte("Received GET_PROTOCOL_VERSION_V2")) {
			found = true
			assert.Equal(t, log.Connection{Namespace: "ns", Service: "svc", Pod: "pod-a_1700000000000"}, rec.conn)
		}
	}
	assert.True(t, found, "the debug record reaches the host logger")
	assert.Empty(t, <-stdout, "no record goes to stdout when a host logger is set")
}

func TestServeConnAfterStopClosesTheConnection(t *testing.T) {
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
	ss.Stop()
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	ss.ServeConn(context.Background(), server)
	requireClosedWithoutData(t, client, 2*time.Second)
}

func TestConcurrentCloseReturnsAfterTheSocketIsClosed(t *testing.T) {
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	sc := ss.prepareConnectionHandler(context.Background(), server)

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, sc.Close())
			_, err := server.Write([]byte{0})
			assert.ErrorIs(t, err, io.ErrClosedPipe, "Close returned before the socket was closed")
		}()
	}
	wg.Wait()
}

func TestClosingAConnectionItsOwnerClosedLogsOneDebugRecord(t *testing.T) {
	logger := &recordingLogger{}
	ss := PrepareServer(context.Background(), testOpts(logger), &podListener{})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	client, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer func() { _ = client.Close() }()

	sc := ss.prepareConnectionHandler(context.Background(), client)
	require.NoError(t, client.Close())
	assert.NoError(t, sc.Close())
	assert.Len(t, logger.at(log.DEBUG), 1)
	assert.Empty(t, logger.at(log.ERROR))
}

// TestStopLeavesNoConnectionOpen runs Stop concurrently with accepts and
// ServeConn calls and checks that every connection ends.
func TestStopLeavesNoConnectionOpen(t *testing.T) {
	for range 20 {
		ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
		done := startServer(t, ss)
		addr := ss.Addr().String()

		var wg sync.WaitGroup
		hs := handshakeBytes(t, "pod-a_1700000000000", "svc", "ns")
		clients := make(chan net.Conn, 16)
		for range 8 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				// The client writes its handshake at once, as the agent does. A
				// connection the kernel dropped from the accept queue is then
				// reset instead of staying half-open.
				if c, err := net.Dial("tcp", addr); err == nil {
					_, _ = c.Write(hs)
					clients <- c
				}
			}()
			go func() {
				defer wg.Done()
				client, server := net.Pipe()
				clients <- client
				ss.ServeConn(context.Background(), server)
			}()
		}
		stopped := make(chan struct{})
		go func() { ss.Stop(); close(stopped) }()
		wg.Wait()
		<-stopped
		require.NoError(t, <-done)
		close(clients)

		ss.mu.Lock()
		assert.Empty(t, ss.active)
		ss.mu.Unlock()
		for c := range clients {
			readUntilEnd(t, c, 2*time.Second)
			_ = c.Close()
		}
	}
}
