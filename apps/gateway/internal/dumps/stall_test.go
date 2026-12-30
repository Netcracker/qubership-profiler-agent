package dumps_test

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/dumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
)

// requireNoAnswer requires that the connection of c ends with EOF or a reset
// within long, before any response byte arrives.
func requireNoAnswer(t *testing.T, c *httpfixture.Client) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(long)); err != nil {
		t.Fatal(err)
	}
	_, err := c.R.Peek(1)
	switch {
	case err == nil:
		t.Fatal("a response byte arrived; want the connection to end without an answer")
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
	case errors.Is(err, os.ErrDeadlineExceeded):
		t.Fatalf("the connection did not end within %v", long)
	default:
		t.Fatalf("read ended with %v; want EOF or a reset", err)
	}
}

// requireStatus reads one response within d and checks its status.
func requireStatus(t *testing.T, c *httpfixture.Client, d time.Duration, status int) (*http.Response, []byte) {
	t.Helper()
	resp, body, err := c.Response(d)
	if err != nil {
		t.Fatalf("want %d: %v", status, err)
	}
	if resp.StatusCode != status {
		t.Fatalf("got %d; want %d", resp.StatusCode, status)
	}
	return resp, body
}

// sendLastByteLate sends all of body but its last byte, requires no answer
// within d, and then sends the last byte. A gateway that answers before it
// read the whole body fails here.
func sendLastByteLate(t *testing.T, c *httpfixture.Client, body []byte, d time.Duration) {
	t.Helper()
	if err := c.Body(body[:len(body)-1]); err != nil {
		t.Fatal(err)
	}
	if err := c.NoAnswerWithin(d); err != nil {
		t.Fatalf("before the last body byte: %v", err)
	}
	if err := c.Body(body[len(body)-1:]); err != nil {
		t.Fatal(err)
	}
	if err := c.End(); err != nil {
		t.Fatal(err)
	}
}

func TestClientStallAfterHeadersFreesTheSlot(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	if err := c.Headers(http.MethodPut, tdPath, nil, -1); err != nil {
		t.Fatal(err)
	}
	f := g.decided(t, budget+margin, "client_aborted")
	if f["phase"] != "request_body" {
		t.Fatalf("phase %v", f["phase"])
	}
	requireNoAnswer(t, c)
	if r := awaitReceived(t, u); r.Complete {
		t.Fatal("the upstream got a complete body from a stalled client")
	}
	g.requireForwarded(t, u)
}

func TestClientStallMidBodyFreesTheSlot(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	if err := c.Headers(http.MethodPut, tdPath, nil, 100); err != nil {
		t.Fatal(err)
	}
	if err := c.Body(bytes.Repeat([]byte("a"), 50)); err != nil {
		t.Fatal(err)
	}
	g.decided(t, budget+margin, "client_aborted")
	requireNoAnswer(t, c)
	if r := awaitReceived(t, u); r.Complete || len(r.Body) != 50 {
		t.Fatalf("the upstream got %d bytes, complete %v; want the 50 sent, incomplete", len(r.Body), r.Complete)
	}
	if got := g.sum(t, telemetry.UpstreamErrors, dumpsSurface); got != 0 {
		t.Fatalf("upstream errors %d; a client stall is not one", got)
	}
	g.requireForwarded(t, u)
}

func TestUpstreamDialFaultsAnswer502AfterTheDrain(t *testing.T) {
	stalled := httpfixture.StartUpstream(t, (*httpfixture.Conn).Stall)
	// Each target is built inside its subtest, so that a skip from Blackhole
	// leaves the other subtest running.
	for name, target := range map[string]func(*testing.T) *url.URL{
		"dial blackholed": func(t *testing.T) *url.URL {
			return &url.URL{Scheme: "http", Host: httpfixture.Blackhole(t)}
		},
		"HTTPS handshake stalled": func(*testing.T) *url.URL { return stalled.TLSURL() },
	} {
		t.Run(name, func(t *testing.T) {
			g := start(t, config(target(t)))
			for range 2 { // the second upload finds the slot free
				c := httpfixture.Dial(t, g.addr)
				begin := time.Now()
				if err := c.Send(http.MethodPut, tdPath, nil, []byte("body"), true); err != nil {
					t.Fatal(err)
				}
				requireStatus(t, c, budget+margin, http.StatusBadGateway)
				if f := g.decided(t, long, "upstream_error"); f["phase"] != "dial" {
					t.Fatalf("phase %v", f["phase"])
				}
				if d := time.Since(begin); d < budget {
					t.Fatalf("answered after %v, before connect_timeout", d)
				}
			}
			testkit.RequireMetric(t, g.reader, telemetry.UpstreamErrors, dumpsSurface, 2)
			testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", "upstream_error"), 8)
			testkit.RequireMetric(t, g.reader, telemetry.BytesDiscarded, dumpsSurface, 8)
		})
	}
}

// The transport keeps dialing after the watchdog cancels the request, so
// only its own timeouts end a stalled TLS handshake.
func TestStalledTLSHandshakeEndsAtTheConnectTimeout(t *testing.T) {
	ended := make(chan struct{}, 16)
	u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
		_, _ = io.Copy(io.Discard, c.Conn) // the ClientHello, then EOF or a reset
		ended <- struct{}{}
	})
	g := start(t, config(u.TLSURL()))
	up := httpfixture.Dial(t, g.addr)
	if err := up.Send(http.MethodPut, tdPath, nil, []byte("body"), false); err != nil {
		t.Fatal(err)
	}
	requireStatus(t, up, budget+margin, http.StatusBadGateway)
	down := httpfixture.Dial(t, g.addr)
	if err := down.Headers(http.MethodGet, "/api/v1/tool.tar", nil, 0); err != nil {
		t.Fatal(err)
	}
	requireStatus(t, down, budget+margin, http.StatusBadGateway)
	expired := time.After(budget + margin)
	for n := int64(0); n < u.Conns(); n++ {
		select {
		case <-ended:
		case <-expired:
			t.Fatalf("%d of %d upstream connections still open after connect_timeout", u.Conns()-n, u.Conns())
		}
	}
	if u.Conns() < 2 {
		t.Fatalf("%d upstream connections; want one per route", u.Conns())
	}
}

func TestUpstreamThatStopsReadingGets502AfterTheDrain(t *testing.T) {
	u := httpfixture.StartUpstream(t, sequence(func(c *httpfixture.Conn) {
		_, _ = c.ReceiveN(64 << 10)
		c.Stall()
	}, answer201))
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	body := httpfixture.Pattern(32 << 20) // more than the socket buffers hold
	sent := testkit.Do(func() (struct{}, error) {
		return struct{}{}, c.Send(http.MethodPut, tdPath, nil, body, false)
	})
	requireStatus(t, c, long, http.StatusBadGateway)
	if r := testkit.Await(t, sent, long); r.Err != nil {
		t.Fatalf("the client could not send its whole body: %v", r.Err)
	}
	if f := g.decided(t, long, "upstream_error"); f["phase"] != "request_body" {
		t.Fatalf("phase %v", f["phase"])
	}
	forwarded := g.sum(t, telemetry.BytesForwarded, dumpsSurface)
	discarded := g.sum(t, telemetry.BytesDiscarded, dumpsSurface)
	if forwarded+discarded != int64(len(body)) || discarded == 0 {
		t.Fatalf("forwarded %d + discarded %d; want %d with drained bytes discarded", forwarded, discarded, len(body))
	}
	testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", "upstream_error"), int64(len(body)))
	testkit.RequireMetric(t, g.reader, telemetry.UpstreamErrors, dumpsSurface, 1)
	g.requireForwarded(t, u)
}

func TestUpstreamResponseRows(t *testing.T) {
	big := string(httpfixture.Pattern(100 << 10))
	for _, tc := range []struct {
		name           string
		behave         func(*httpfixture.Conn)
		status         int
		body           string
		noLength       bool
		outcome        string
		upstreamErrors int64
	}{
		{"never sends headers", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			c.Stall()
		}, 502, "", false, "upstream_error", 1},
		{"201 headers then a stalled body", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Raw("HTTP/1.1 201 Created\r\nContent-Length: 100\r\n\r\npart")
			c.Stall()
		}, 201, "part", true, "forwarded", 1},
		{"500 headers then a stalled body", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Raw("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\npart")
			c.Stall()
		}, 500, "part", true, "upstream_rejected", 1},
		{"a body over 64 KiB", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Respond(201, big)
		}, 201, big[:64<<10], true, "forwarded", 0},
		{"103 before the final status", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Raw("HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\n")
			_ = c.Respond(201, "")
		}, 201, "", false, "forwarded", 0},
		{"101 as the final status", func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Raw("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\n")
			c.Stall()
		}, 502, "", false, "upstream_error", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := httpfixture.StartUpstream(t, sequence(tc.behave, answer201))
			g := start(t, config(u.URL))
			c := httpfixture.Dial(t, g.addr)
			if err := c.Send(http.MethodPut, tdPath, nil, []byte("first"), true); err != nil {
				t.Fatal(err)
			}
			resp, body := requireStatus(t, c, budget+margin, tc.status)
			if string(body) != tc.body {
				t.Fatalf("body of %d bytes; want %d", len(body), len(tc.body))
			}
			if tc.noLength && resp.Header.Get("Content-Length") != "" {
				t.Fatal("a cut body kept its Content-Length")
			}
			if tc.status != 502 {
				requireReceived(t, u, "first")
			}
			g.decided(t, long, tc.outcome)
			if got := g.sum(t, telemetry.UpstreamErrors, dumpsSurface); got != tc.upstreamErrors {
				t.Fatalf("upstream errors %d; want %d", got, tc.upstreamErrors)
			}
			g.requireForwarded(t, u)
		})
	}
}

func TestEarlyAnswersComeAfterTheDrain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		closes  bool
		want    int
		outcome string
	}{
		{"201 early then close", 201, true, 502, "upstream_error"},
		{"413 early", 413, false, 413, "upstream_rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := httpfixture.StartUpstream(t, sequence(func(c *httpfixture.Conn) {
				if _, err := c.ReceiveN(1000); err == nil {
					_ = c.Respond(tc.status, "")
					if !tc.closes {
						c.Stall()
					}
				}
			}, answer201))
			g := start(t, config(u.URL))
			c := httpfixture.Dial(t, g.addr)
			body := httpfixture.Pattern(2000)
			if err := c.Headers(http.MethodPut, tdPath, nil, int64(len(body))); err != nil {
				t.Fatal(err)
			}
			if err := c.Body(body[:1000]); err != nil {
				t.Fatal(err)
			}
			awaitReceived(t, u) // the upstream has answered
			sendLastByteLate(t, c, body[1000:], budget/3)
			requireStatus(t, c, long, tc.want)
			g.decided(t, long, tc.outcome)
			testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", tc.outcome), 2000)
			g.requireForwarded(t, u)
		})
	}
}

func TestOverConcurrency(t *testing.T) {
	const wait = 200 * time.Millisecond
	setup := func(t *testing.T, slotWait time.Duration) (*gateway, *httpfixture.Upstream, chan struct{}) {
		release := make(chan struct{})
		u := httpfixture.StartUpstream(t, sequence(func(c *httpfixture.Conn) {
			if _, err := c.Receive(); err == nil {
				select {
				case <-release:
					_ = c.Respond(201, "")
				case <-c.Done():
				}
			}
		}, answer201))
		cfg := config(u.URL)
		cfg.SlotWaitTimeout = slotWait
		cfg.ResponseHeaderTimeout = long
		g := start(t, cfg)
		holder := httpfixture.Dial(t, g.addr)
		if err := holder.Send(http.MethodPut, dumpPath("ns", "holder.td.txt"), nil, []byte("holder"), false); err != nil {
			t.Fatal(err)
		}
		awaitReceived(t, u) // the holder has the slot
		return g, u, release
	}

	t.Run("a slot frees during the wait", func(t *testing.T) {
		g, u, release := setup(t, wait)
		c := httpfixture.Dial(t, g.addr)
		if err := c.Send(http.MethodPut, tdPath, nil, []byte("second"), false); err != nil {
			t.Fatal(err)
		}
		// Half the wait with no answer shows the upload waiting for the slot.
		if err := c.NoAnswerWithin(wait / 2); err != nil {
			t.Fatalf("before the slot freed: %v", err)
		}
		close(release)
		requireStatus(t, c, long, http.StatusCreated)
		requireReceived(t, u, "second")
	})
	t.Run("no slot frees for a thread dump", func(t *testing.T) {
		g, u, _ := setup(t, wait)
		c := httpfixture.Dial(t, g.addr)
		body := []byte("thread dump")
		if err := c.Headers(http.MethodPut, tdPath, nil, int64(len(body))); err != nil {
			t.Fatal(err)
		}
		sendLastByteLate(t, c, body, 2*wait)
		requireStatus(t, c, long, http.StatusNoContent)
		g.decided(t, long, "over_concurrency")
		testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", "over_concurrency"), int64(len(body)))
		if u.Conns() != 1 {
			t.Fatalf("%d upstream connections; want only the holder's", u.Conns())
		}
	})
	t.Run("no slot frees for a heap dump", func(t *testing.T) {
		g, u, _ := setup(t, wait)
		c := httpfixture.Dial(t, g.addr)
		sent := time.Now()
		if err := c.Headers(http.MethodPut, dumpPath("ns", "heap.hprof"), nil, 1000); err != nil {
			t.Fatal(err)
		}
		// No body byte is sent: the 503 has to come first.
		resp, _ := requireStatus(t, c, wait+margin, http.StatusServiceUnavailable)
		if d := time.Since(sent); d < wait {
			t.Fatalf("the 503 came after %v, before slot_wait_timeout", d)
		}
		if !resp.Close {
			t.Fatal("the 503 does not close the connection")
		}
		g.decided(t, long, "over_concurrency")
		testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("hprof", "over_concurrency"), 0)
		if u.Conns() != 1 {
			t.Fatalf("%d upstream connections; want only the holder's", u.Conns())
		}
	})
	t.Run("a drain whose client stalls", func(t *testing.T) {
		g, _, _ := setup(t, wait)
		c := httpfixture.Dial(t, g.addr)
		if err := c.Headers(http.MethodPut, tdPath, nil, 100); err != nil {
			t.Fatal(err)
		}
		if err := c.Body([]byte("part")); err != nil {
			t.Fatal(err)
		}
		f := g.decided(t, wait+budget+margin, "client_aborted")
		if f["phase"] != "drain" {
			t.Fatalf("phase %v", f["phase"])
		}
		requireNoAnswer(t, c)
	})
	t.Run("a client that leaves during the wait", func(t *testing.T) {
		g, u, _ := setup(t, long)
		c := httpfixture.Dial(t, g.addr)
		// The server notices a closed connection only after the body ends,
		// so the upload has an empty body.
		if err := c.Headers(http.MethodPut, tdPath, nil, 0); err != nil {
			t.Fatal(err)
		}
		<-time.After(budget) // the upload waits for the slot
		_ = c.Close()
		if f := g.decided(t, margin, "client_aborted"); f["phase"] != "slot_wait" {
			t.Fatalf("phase %v", f["phase"])
		}
		if u.Conns() != 1 {
			t.Fatalf("%d upstream connections; want only the holder's", u.Conns())
		}
	})
}

func TestKeptAliveConnectionIdlesOut(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	for _, body := range []string{"one", "two"} {
		if err := c.Send(http.MethodPut, tdPath, nil, []byte(body), false); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, long, http.StatusCreated)
		g.decided(t, long, "forwarded")
	}
	_ = c.SetReadDeadline(time.Time{})
	testkit.RequireEnd(t, c, testkit.EOF, budget+margin)
	if u.Conns() != 2 {
		t.Fatalf("%d upstream connections; want one per upload", u.Conns())
	}
}

func TestSlowButMovingUploadsAreForwarded(t *testing.T) {
	gap := budget / 3
	t.Run("request body", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, answer201)
		g := start(t, config(u.URL))
		c := httpfixture.Dial(t, g.addr)
		body := httpfixture.Pattern(5000)
		if err := c.Headers(http.MethodPut, tdPath, nil, -1); err != nil {
			t.Fatal(err)
		}
		if err := c.Trickle(body, 6, gap); err != nil {
			t.Fatal(err)
		}
		if err := c.End(); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, long, http.StatusCreated)
		g.decided(t, long, "forwarded")
	})
	t.Run("upstream reads", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
			req, err := http.ReadRequest(c.R)
			if err != nil {
				return
			}
			buf := make([]byte, 1<<20)
			for {
				if _, err := io.ReadFull(req.Body, buf); err != nil {
					break
				}
				<-time.After(gap)
			}
			_ = c.Respond(201, "")
		})
		cfg := config(u.URL)
		cfg.ResponseHeaderTimeout = long // the upstream reads the buffered rest after EOF
		g := start(t, cfg)
		c := httpfixture.Dial(t, g.addr)
		body := httpfixture.Pattern(8 << 20)
		sent := testkit.Do(func() (struct{}, error) {
			return struct{}{}, c.Send(http.MethodPut, tdPath, nil, body, false)
		})
		requireStatus(t, c, long, http.StatusCreated)
		if r := testkit.Await(t, sent, long); r.Err != nil {
			t.Fatal(r.Err)
		}
		g.decided(t, long, "forwarded")
	})
	t.Run("response body", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
			if _, err := c.Receive(); err != nil {
				return
			}
			_ = c.Raw("HTTP/1.1 201 Created\r\nContent-Length: 6\r\n\r\n")
			for range 6 {
				<-time.After(gap)
				_ = c.Raw("x")
			}
		})
		cfg := config(u.URL)
		cfg.ResponseHeaderTimeout = long // this row times the response body, not the header wait
		g := start(t, cfg)
		c := httpfixture.Dial(t, g.addr)
		if err := c.Send(http.MethodPut, tdPath, nil, []byte("a"), false); err != nil {
			t.Fatal(err)
		}
		if _, body := requireStatus(t, c, long, http.StatusCreated); string(body) != "xxxxxx" {
			t.Fatalf("body %q", body)
		}
		g.decided(t, long, "forwarded")
	})
}
