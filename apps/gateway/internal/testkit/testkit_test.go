package testkit

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pair returns the client and server ends of a loopback TCP connection.
func pair(t *testing.T) (client, server *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	accepted := Do(func() (net.Conn, error) { return ln.Accept() })
	c, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	r := Await(t, accepted, 5*time.Second)
	require.NoError(t, r.Err)
	t.Cleanup(func() { _ = c.Close(); _ = r.V.Close() })
	return c.(*net.TCPConn), r.V.(*net.TCPConn)
}

func TestRequireEndSeesAFin(t *testing.T) {
	c, s := pair(t)
	_, err := s.Write([]byte("data before the close"))
	require.NoError(t, err)
	require.NoError(t, s.Close())
	RequireEnd(t, c, EOF, 5*time.Second)
}

func TestRequireEndSeesAReset(t *testing.T) {
	c, s := pair(t)
	require.NoError(t, s.SetLinger(0))
	require.NoError(t, s.Close())
	RequireEnd(t, c, RST, 5*time.Second)
}

func TestBoundaryBuildsBodiesAtAndOverTheCap(t *testing.T) {
	bodies := Boundary(3)
	require.Len(t, bodies, 4)
	assert.Len(t, bodies[0].Data, 3)
	assert.Len(t, bodies[2].Data, 4)
}
