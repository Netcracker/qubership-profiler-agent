package dumps_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
)

const download = "/api/v1/diagnostic/tools/tool.tar"

// staticRecord waits for the log record of one download and checks its
// level and its upstream error count.
func (g *gateway) staticRecord(t *testing.T, d time.Duration, level zapcore.Level, upstreamErrors int64) {
	t.Helper()
	e := g.next(t, d)
	if e.Level != level {
		t.Fatalf("logged %q at %v; want %v", e.Message, e.Level, level)
	}
	if got := g.sum(t, telemetry.UpstreamErrors, dumpsSurface); got != upstreamErrors {
		t.Fatalf("upstream errors %d; want %d", got, upstreamErrors)
	}
}

func TestStaticUpstreamFaults(t *testing.T) {
	t.Run("upstream never answers", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			c.Stall()
		})
		g := start(t, config(u.URL))
		c := httpfixture.Dial(t, g.addr)
		if err := c.Headers(http.MethodGet, download, nil, 0); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, budget+margin, http.StatusBadGateway)
		g.staticRecord(t, long, zapcore.WarnLevel, 1)
	})
	t.Run("body stalls mid-download", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
			_, _ = c.Receive()
			_ = c.Raw("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" + strings.Repeat("x", 100))
			c.Stall()
		})
		g := start(t, config(u.URL))
		c := httpfixture.Dial(t, g.addr)
		if err := c.Headers(http.MethodGet, download, nil, 0); err != nil {
			t.Fatal(err)
		}
		// The client sees the response cut, or no complete head at all.
		if resp, _, err := c.Response(budget + margin); err == nil {
			t.Fatalf("got a complete %d; want a cut response", resp.StatusCode)
		}
		g.staticRecord(t, long, zapcore.WarnLevel, 1)
	})
	t.Run("client stops reading", func(t *testing.T) {
		u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
			if _, err := c.Receive(); err != nil {
				return
			}
			_ = c.Raw("HTTP/1.1 200 OK\r\nContent-Length: 1073741824\r\n\r\n")
			chunk := httpfixture.Pattern(1 << 20)
			for c.Raw(string(chunk)) == nil {
			}
		})
		g := start(t, config(u.URL))
		c := httpfixture.Dial(t, g.addr)
		_ = c.SetReadBuffer(4096)
		if err := c.Headers(http.MethodGet, download, nil, 0); err != nil {
			t.Fatal(err)
		}
		g.staticRecord(t, long, zapcore.DebugLevel, 0)
	})
}

func TestStaticPassesUpstreamAnswersThrough(t *testing.T) {
	var paths []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path) // the handler runs once per request, in order
		if strings.HasSuffix(r.URL.Path, "/missing") {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader("hello"))
	}))
	t.Cleanup(up.Close)
	base, _ := url.Parse(up.URL + "/base")
	g := start(t, config(base))
	client := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	get := func(method, p string, h http.Header) (*http.Response, string) {
		t.Helper()
		req, _ := http.NewRequest(method, "http://"+g.addr+p, nil)
		req.Header = h
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		g.staticRecord(t, long, zapcore.DebugLevel, 0)
		return resp, string(body)
	}

	if resp, body := get(http.MethodGet, "/api/v1/diagnostic/tool", nil); resp.StatusCode != 200 || body != "hello" {
		t.Fatalf("GET: %d %q", resp.StatusCode, body)
	}
	if resp, _ := get(http.MethodGet, "/api/v1/missing", nil); resp.StatusCode != 404 {
		t.Fatalf("missing: %d", resp.StatusCode)
	}
	if resp, body := get(http.MethodHead, "/api/v1/diagnostic/tool", nil); resp.StatusCode != 200 ||
		resp.ContentLength != 5 || body != "" {
		t.Fatalf("HEAD: %d, length %d, %q", resp.StatusCode, resp.ContentLength, body)
	}
	resp, body := get(http.MethodGet, "/api/v1/diagnostic/tool", http.Header{"Range": {"bytes=1-2"}})
	if resp.StatusCode != http.StatusPartialContent || body != "el" {
		t.Fatalf("Range: %d %q", resp.StatusCode, body)
	}
	if paths[0] != "/base/api/v1/diagnostic/tool" {
		t.Fatalf("the upstream got %q; want the base path prefixed", paths[0])
	}
}

func TestStaticRejects(t *testing.T) {
	for name, tc := range map[string]struct {
		upstream *url.URL
		target   string
		status   int
	}{
		"non-canonical path": {&url.URL{Scheme: "http", Host: "127.0.0.1:1"}, "/api/v1//tool", 400},
		"no upstream":        {nil, download, 404},
	} {
		t.Run(name, func(t *testing.T) {
			g := start(t, config(tc.upstream))
			c := httpfixture.Dial(t, g.addr)
			if err := c.Headers(http.MethodGet, tc.target, nil, 0); err != nil {
				t.Fatal(err)
			}
			requireStatus(t, c, long, tc.status)
		})
	}
}

func TestStaticRejectsARequestWithABody(t *testing.T) {
	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, "hello")
	}))
	t.Cleanup(up.Close)
	base, _ := url.Parse(up.URL)
	g := start(t, config(base))

	for name, length := range map[string]int64{"declared body never sent": 10, "chunked body": -1} {
		t.Run(name, func(t *testing.T) {
			c := httpfixture.Dial(t, g.addr)
			if err := c.Headers(http.MethodGet, download, nil, length); err != nil {
				t.Fatal(err)
			}
			if length < 0 {
				if err := c.Body([]byte("x")); err != nil {
					t.Fatal(err)
				}
			}
			resp, _ := requireStatus(t, c, budget+margin, http.StatusBadRequest)
			if !resp.Close {
				t.Fatal("the answer does not close the connection")
			}
			// The server closes the connection once the read deadline ends the
			// body discard, so no goroutine is left serving it.
			if err := c.SetReadDeadline(time.Now().Add(budget + margin)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.R.ReadByte(); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("the connection is still open: %v", err)
			}
		})
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the upstream got %d requests; want none", n)
	}

	c := httpfixture.Dial(t, g.addr)
	if err := c.Headers(http.MethodGet, download, nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, body := requireStatus(t, c, long, http.StatusOK); string(body) != "hello" {
		t.Fatalf("a GET without a body got %q; want the upstream answer", body)
	}
}
