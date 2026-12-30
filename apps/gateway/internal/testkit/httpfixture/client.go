package httpfixture

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"
)

// Client is a raw HTTP/1.1 client on one connection. It writes headers and
// body bytes only when told to, so a test controls every stall and the last
// body byte.
type Client struct {
	*net.TCPConn
	R       *bufio.Reader
	chunked bool
}

// Dial connects to addr and closes the connection at cleanup.
func Dial(t testing.TB, addr string) *Client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &Client{TCPConn: c.(*net.TCPConn), R: bufio.NewReader(c)}
}

// Headers writes a request head. A negative length sends the body chunked;
// otherwise the head declares Content-Length: length.
func (c *Client) Headers(method, target string, h http.Header, length int64) error {
	c.chunked = length < 0
	w := bufio.NewWriter(c)
	_, _ = fmt.Fprintf(w, "%s %s HTTP/1.1\r\nHost: gateway\r\n", method, target)
	if c.chunked {
		_, _ = io.WriteString(w, "Transfer-Encoding: chunked\r\n")
	} else {
		_, _ = fmt.Fprintf(w, "Content-Length: %d\r\n", length)
	}
	_ = h.Write(w)
	_, _ = io.WriteString(w, "\r\n")
	return w.Flush()
}

// Body writes p, as one chunk when the body is chunked.
func (c *Client) Body(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if c.chunked {
		if _, err := fmt.Fprintf(c, "%x\r\n%s\r\n", len(p), p); err != nil {
			return err
		}
		return nil
	}
	_, err := c.Write(p)
	return err
}

// End writes the last chunk of a chunked body; it does nothing for a
// declared one.
func (c *Client) End() error {
	if !c.chunked {
		return nil
	}
	_, err := io.WriteString(c, "0\r\n\r\n")
	return err
}

// Send writes a whole request.
func (c *Client) Send(method, target string, h http.Header, body []byte, chunked bool) error {
	length := int64(len(body))
	if chunked {
		length = -1
	}
	if err := c.Headers(method, target, h, length); err != nil {
		return err
	}
	if err := c.Body(body); err != nil {
		return err
	}
	return c.End()
}

// Trickle writes p in pieces with a pause of gap before each one.
func (c *Client) Trickle(p []byte, pieces int, gap time.Duration) error {
	size := (len(p) + pieces - 1) / pieces
	for len(p) > 0 {
		<-time.After(gap)
		n := min(size, len(p))
		if err := c.Body(p[:n]); err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}

// Response reads one response to a request other than HEAD, and its body,
// within d.
func (c *Client) Response(d time.Duration) (*http.Response, []byte, error) {
	if err := c.SetReadDeadline(time.Now().Add(d)); err != nil {
		return nil, nil, err
	}
	resp, err := http.ReadResponse(c.R, nil)
	if err != nil {
		return nil, nil, err
	}
	body, err := io.ReadAll(resp.Body)
	return resp, body, err
}

// NoAnswerWithin returns nil when no response byte and no connection end
// arrive within d.
func (c *Client) NoAnswerWithin(d time.Duration) error {
	if err := c.SetReadDeadline(time.Now().Add(d)); err != nil {
		return err
	}
	_, err := c.R.Peek(1)
	_ = c.SetReadDeadline(time.Time{})
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil
	}
	if err == nil {
		return errors.New("an answer arrived")
	}
	return fmt.Errorf("the connection ended: %w", err)
}

// Abort resets the connection.
func (c *Client) Abort() {
	_ = c.SetLinger(0)
	_ = c.Close()
}
