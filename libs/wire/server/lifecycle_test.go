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

// blockingCloseConn is a socket whose Close blocks until the test closes
// release.
type blockingCloseConn struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
}

func (c *blockingCloseConn) Close() error {
	c.entered <- struct{}{}
	<-c.release
	return nil
}

func TestConcurrentCloseReturnsAfterTheSocketIsClosed(t *testing.T) {
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
	client, server := net.Pipe()
	defer func() { _ = client.Close(); _ = server.Close() }()
	conn := &blockingCloseConn{Conn: server, entered: make(chan struct{}, 2), release: make(chan struct{})}
	sc := ss.prepareConnectionHandler(context.Background(), conn)

	firstDone := make(chan struct{})
	go func() { assert.NoError(t, sc.Close()); close(firstDone) }()
	<-conn.entered

	secondDone := make(chan struct{})
	go func() { assert.NoError(t, sc.Close()); close(secondDone) }()
	select {
	case <-secondDone:
		t.Fatal("the second Close returned while the first one was still closing the socket")
	case <-time.After(100 * time.Millisecond):
	}

	close(conn.release)
	<-firstDone
	<-secondDone
	assert.Len(t, conn.entered, 0, "the socket is closed once")
}

// ownerClosedConn replays a handshake and then blocks reads until Close. Its
// Close returns net.ErrClosed, as a socket whose owner already closed it does,
// so Close logs a record. Writes succeed, so the handshake completes.
type ownerClosedConn struct {
	net.Conn
	r    io.Reader
	once sync.Once
	done chan struct{}
}

func (c *ownerClosedConn) Read(p []byte) (int, error) {
	if n, err := c.r.Read(p); err != io.EOF {
		return n, err
	}
	<-c.done
	return 0, net.ErrClosed
}

func (c *ownerClosedConn) Write(p []byte) (int, error) { return len(p), nil }

func (c *ownerClosedConn) Close() error {
	c.once.Do(func() { close(c.done) })
	return net.ErrClosed
}

// TestStopDuringAReplayedHandshakeHasNoDataRace runs Stop while the handler
// reads a replayed handshake, so Close logs while the handler sets the
// connection context. Run it with -race.
func TestStopDuringAReplayedHandshakeHasNoDataRace(t *testing.T) {
	hs := handshakeBytes(t, "pod-a_1700000000000", "svc", "ns")
	for range 20 {
		ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
		client, server := net.Pipe()
		_ = client.Close()
		conn := &ownerClosedConn{Conn: server, r: bytes.NewReader(hs), done: make(chan struct{})}

		served := make(chan struct{})
		go func() { ss.ServeConn(context.Background(), conn); close(served) }()
		require.Eventually(t, func() bool {
			ss.mu.Lock()
			defer ss.mu.Unlock()
			return len(ss.active) == 1
		}, 5*time.Second, time.Millisecond)
		ss.Stop()
		<-served
	}
}

// commandListener records every ReceivedCommand call.
type commandListener struct {
	stubListener
	mu       sync.Mutex
	commands []model.Command
	errs     []error
}

func (l *commandListener) ReceivedCommand(_ context.Context, c model.Command, _ time.Duration, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.commands = append(l.commands, c)
	l.errs = append(l.errs, err)
}

func TestHandshakeReportsTheFirstCommandOnlyAfterItsFirstByte(t *testing.T) {
	hs := handshakeBytes(t, "pod-a_1700000000000", "svc", "ns")
	for _, tc := range []struct {
		name    string
		send    []byte
		want    []model.Command
		wantErr bool
	}{
		{name: "no byte", send: nil, want: nil},
		{name: "not a handshake", send: []byte{byte(model.COMMAND_RCV_DATA)},
			want: []model.Command{model.COMMAND_RCV_DATA}, wantErr: true},
		{name: "handshake", send: hs, want: []model.Command{model.COMMAND_GET_PROTOCOL_VERSION_V2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := &commandListener{}
			ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), listener)
			client, server := net.Pipe()
			served := make(chan struct{})
			go func() { ss.ServeConn(context.Background(), server); close(served) }()
			if len(tc.send) > 0 {
				_, err := client.Write(tc.send)
				require.NoError(t, err)
			}
			if tc.wantErr {
				requireClosedWithoutData(t, client, 2*time.Second)
			} else if len(tc.send) > 0 {
				assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, client))
			}
			require.NoError(t, client.Close())
			<-served

			listener.mu.Lock()
			defer listener.mu.Unlock()
			assert.Equal(t, tc.want, listener.commands)
			for _, err := range listener.errs {
				assert.Equal(t, tc.wantErr, err != nil)
			}
		})
	}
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

// blockingDisconnectListener closes entered when PodDisconnected starts and
// blocks PodDisconnected until the test closes release.
type blockingDisconnectListener struct {
	podListener
	entered chan struct{}
	release chan struct{}
}

func (l *blockingDisconnectListener) PodDisconnected(context.Context, *ConnectedPod) {
	close(l.entered)
	<-l.release
}

func TestStopReturnsOnlyAfterPodDisconnectedReturns(t *testing.T) {
	listener := &blockingDisconnectListener{entered: make(chan struct{}), release: make(chan struct{})}
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), listener)
	done := startServer(t, ss)

	c, err := net.Dial("tcp", ss.Addr().String())
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	_, err = c.Write(handshakeBytes(t, "pod-a_1700000000000", "svc", "ns"))
	require.NoError(t, err)
	assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, c))

	stopped := make(chan struct{})
	go func() { ss.Stop(); close(stopped) }()
	select {
	case <-listener.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop closed the connection, but PodDisconnected never ran")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while PodDisconnected was still running")
	case <-time.After(200 * time.Millisecond):
	}

	close(listener.release)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after PodDisconnected returned")
	}
	require.NoError(t, <-done)
}

func TestHandshakeArrivingOneByteAtATimeReportsItsOp(t *testing.T) {
	listener := &commandListener{}
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), listener)
	client, server := net.Pipe()
	served := make(chan struct{})
	go func() { ss.ServeConn(context.Background(), server); close(served) }()

	// Each one-byte write reaches the reader as its own fill, so the buffer
	// slot that held the op is overwritten before the handshake completes.
	for _, b := range handshakeBytes(t, "pod-a_1700000000000", "svc", "ns") {
		_, err := client.Write([]byte{b})
		require.NoError(t, err)
	}
	assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, client))
	require.NoError(t, client.Close())
	<-served

	listener.mu.Lock()
	defer listener.mu.Unlock()
	assert.Equal(t, []model.Command{model.COMMAND_GET_PROTOCOL_VERSION_V2}, listener.commands)
}

// stalledAckConn blocks every one-byte write, which only an ack flush
// produces, until the test closes release.
type stalledAckConn struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
}

func (c *stalledAckConn) Write(p []byte) (int, error) {
	if len(p) == 1 {
		c.entered <- struct{}{}
		<-c.release
	}
	return c.Conn.Write(p)
}

func TestServeConnReturnsOnlyAfterThePeriodicFlushExits(t *testing.T) {
	ss := PrepareServer(context.Background(), testOpts(&recordingLogger{}), &podListener{})
	client, server := net.Pipe()
	conn := &stalledAckConn{Conn: server, entered: make(chan struct{}, 1), release: make(chan struct{})}
	served := make(chan struct{})
	go func() { ss.ServeConn(context.Background(), conn); close(served) }()

	_, err := client.Write(handshakeBytes(t, "pod-a_1700000000000", "svc", "ns"))
	require.NoError(t, err)
	assert.Equal(t, model.PROTOCOL_VERSION_V2, readVersion(t, client))

	var buf bytes.Buffer
	w := profio.PrepareTcpWriter(&buf)
	ctx := context.Background()
	require.NoError(t, w.WriteFixedByte(ctx, byte(model.COMMAND_INIT_STREAM_V2)))
	require.NoError(t, w.WriteFixedString(ctx, model.StreamTrace))
	require.NoError(t, w.WriteFixedInt(ctx, 0))
	require.NoError(t, w.WriteFixedInt(ctx, 0))
	require.NoError(t, w.Flush())
	_, err = client.Write(buf.Bytes())
	require.NoError(t, err)
	reply := make([]byte, 16+8+8+4)
	_, err = io.ReadFull(client, reply)
	require.NoError(t, err)

	// RCV_DATA leaves one ack buffered for the periodic flush.
	buf.Reset()
	require.NoError(t, w.WriteFixedByte(ctx, byte(model.COMMAND_RCV_DATA)))
	require.NoError(t, w.Flush())
	buf.Write(reply[:16]) // the stream handle
	require.NoError(t, w.WriteFixedString(ctx, "x"))
	require.NoError(t, w.Flush())
	_, err = client.Write(buf.Bytes())
	require.NoError(t, err)

	<-conn.entered // the flusher is now blocked inside the socket write
	require.NoError(t, client.Close())
	returnedEarly := false
	select {
	case <-served:
		returnedEarly = true
	case <-time.After(200 * time.Millisecond):
	}
	close(conn.release)
	<-served
	assert.False(t, returnedEarly, "ServeConn returned while the periodic flush was still writing")
}
