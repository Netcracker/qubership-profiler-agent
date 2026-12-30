//go:build unix

package httpfixture

import (
	"errors"
	"net"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// Blackhole returns a 127.0.0.1 address whose TCP dials hang. It listens
// with a backlog of 1, never accepts, and fills the accept queue, after which
// Linux and older macOS drop every new SYN. The backlog is not 0 because macOS then
// queues up to kern.ipc.somaxconn connections.
//
// Blackhole skips the test where macOS resets a connection to the full queue
// instead of leaving the dial pending, as macOS 27 does.
func Blackhole(t testing.TB) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := syscall.Listen(fd, 1); err != nil {
		t.Fatalf("listen: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("getsockname: %v", err)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(sa.(*syscall.SockaddrInet4).Port))
	for range 16 {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if ne := (net.Error)(nil); errors.As(err, &ne) && ne.Timeout() {
			return addr
		}
		if runtime.GOOS == "darwin" && errors.Is(err, syscall.ECONNRESET) {
			t.Skipf("this macOS resets a connection to a full accept queue, so no dial hangs: %v", err)
		}
		if err != nil {
			t.Fatalf("fill the accept queue: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	t.Fatalf("the accept queue of %s did not fill", addr)
	return ""
}
