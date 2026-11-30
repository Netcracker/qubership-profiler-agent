// Package httpfixture holds fault-injecting HTTP peers for the dumps tests:
// an upstream that runs a test-supplied behavior on each raw connection, and
// a raw client that controls every byte it sends. Both use real sockets on
// 127.0.0.1. Their goroutines never call t.Fatal; they report through
// channels and return values.
package httpfixture

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Recorded is one request an upstream connection read.
type Recorded struct {
	Method   string
	URI      string
	Header   http.Header
	Body     []byte
	Complete bool // the body was read through EOF
}

// Upstream accepts TCP connections on 127.0.0.1 and runs a behavior on each.
type Upstream struct {
	// URL is the http URL of the listener.
	URL *url.URL
	// Received gets each request that Receive or ReceiveN read, before the
	// behavior answers it.
	Received chan Recorded

	ln    net.Listener
	conns atomic.Int64
	done  chan struct{}
	wg    sync.WaitGroup
	mu    sync.Mutex
	open  map[net.Conn]struct{}
}

// StartUpstream starts an upstream that runs behave on each accepted
// connection and closes the connection when behave returns. At cleanup it
// closes Done, closes every connection, and waits for the behaviors.
func StartUpstream(t testing.TB, behave func(*Conn)) *Upstream {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	u := &Upstream{
		URL:      &url.URL{Scheme: "http", Host: ln.Addr().String()},
		Received: make(chan Recorded, 64),
		ln:       ln,
		done:     make(chan struct{}),
		open:     map[net.Conn]struct{}{},
	}
	u.wg.Add(1)
	go func() {
		defer u.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			u.conns.Add(1)
			u.mu.Lock()
			u.open[c] = struct{}{}
			u.mu.Unlock()
			u.wg.Add(1)
			go func() {
				defer u.wg.Done()
				behave(&Conn{Conn: c, R: bufio.NewReader(c), u: u})
				_ = c.Close()
			}()
		}
	}()
	t.Cleanup(func() {
		close(u.done)
		_ = ln.Close()
		u.mu.Lock()
		for c := range u.open {
			_ = c.Close()
		}
		u.mu.Unlock()
		u.wg.Wait()
	})
	return u
}

// Conns returns the number of connections accepted so far.
func (u *Upstream) Conns() int64 { return u.conns.Load() }

// TLSURL returns an https URL to the same listener, for a behavior that
// stalls the TLS handshake.
func (u *Upstream) TLSURL() *url.URL { return &url.URL{Scheme: "https", Host: u.URL.Host} }

// Done is closed when the test ends.
func (u *Upstream) Done() <-chan struct{} { return u.done }

// Conn is one accepted upstream connection.
type Conn struct {
	net.Conn
	R *bufio.Reader
	u *Upstream
}

// Done is closed when the test ends.
func (c *Conn) Done() <-chan struct{} { return c.u.done }

// Stall blocks until the test ends, reading nothing.
func (c *Conn) Stall() { <-c.u.done }

// Receive reads one request and its whole body, and sends the record to
// Received.
func (c *Conn) Receive() (Recorded, error) { return c.ReceiveN(-1) }

// ReceiveN reads one request and at most n bytes of its body, or the whole
// body when n is negative, and sends the record to Received.
func (c *Conn) ReceiveN(n int64) (Recorded, error) {
	req, err := http.ReadRequest(c.R)
	if err != nil {
		return Recorded{}, err
	}
	var body io.Reader = req.Body
	if n >= 0 {
		body = io.LimitReader(req.Body, n)
	}
	data, err := io.ReadAll(body)
	rec := Recorded{Method: req.Method, URI: req.RequestURI, Header: req.Header, Body: data}
	// A read that stops at the limit leaves the rest unknown and unread.
	rec.Complete = err == nil && (n < 0 || int64(len(data)) < n)
	c.u.Received <- rec
	return rec, err
}

// Respond writes a complete response with a Content-Length.
func (c *Conn) Respond(status int, body string) error {
	_, err := fmt.Fprintf(c, "HTTP/1.1 %d %s\r\nContent-Length: %d\r\n\r\n%s",
		status, http.StatusText(status), len(body), body)
	return err
}

// Raw writes s as is.
func (c *Conn) Raw(s string) error {
	_, err := io.WriteString(c, s)
	return err
}

// Trickle reads the rest of the connection in pieces of size bytes with a
// pause of gap between them, until the peer closes or the test ends.
func (c *Conn) Trickle(size int, gap time.Duration) {
	buf := make([]byte, size)
	for {
		if _, err := io.ReadFull(c.R, buf); err != nil {
			return
		}
		select {
		case <-time.After(gap):
		case <-c.u.done:
			return
		}
	}
}

// Answer returns a behavior that receives the whole request and answers it
// with status and body.
func Answer(status int, body string) func(*Conn) {
	return func(c *Conn) {
		if _, err := c.Receive(); err == nil {
			_ = c.Respond(status, body)
		}
	}
}

// Pattern returns n bytes of a repeating pattern, so a reordered or
// truncated copy differs from the original.
func Pattern(n int) []byte {
	return bytes.Repeat([]byte("0123456789abcdefghijklmnopqrstuvwxyz"), n/36+1)[:n]
}
