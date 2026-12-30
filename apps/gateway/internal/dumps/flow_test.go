package dumps_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"testing"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/dumps"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/units"
)

// holdingUpstream answers its first connection only after release closes,
// and every later one with 201 at once.
func holdingUpstream(t *testing.T, later func(*httpfixture.Conn)) (*httpfixture.Upstream, chan struct{}) {
	release := make(chan struct{})
	u := httpfixture.StartUpstream(t, sequence(func(c *httpfixture.Conn) {
		if _, err := c.Receive(); err == nil {
			select {
			case <-release:
				_ = c.Respond(201, "")
			case <-c.Done():
			}
		}
	}, later))
	return u, release
}

func TestRuleDiscardedUploadTakesNoSlot(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	cfg := config(u.URL)
	cfg.IdleTimeout = long
	g := start(t, cfg, rules.Rule{Match: rules.Match{Namespace: ptr("drop")}, Mode: rules.Discard})
	dropped := httpfixture.Dial(t, g.addr)
	body := []byte("discarded body")
	if err := dropped.Headers(http.MethodPut, dumpPath("drop", "a.td.txt"), nil, int64(len(body))); err != nil {
		t.Fatal(err)
	}
	if err := dropped.Body(body[:3]); err != nil {
		t.Fatal(err)
	}
	g.requireForwarded(t, u)
	sendLastByteLate(t, dropped, body[3:], budget/3)
	requireStatus(t, dropped, long, http.StatusNoContent)
	g.decided(t, long, "discarded")
	testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", "discarded"), int64(len(body)))
	if u.Conns() != 1 {
		t.Fatalf("%d upstream connections; the discarded upload reached the upstream", u.Conns())
	}
}

func TestDeleteReachesTheStoreWhileEverySlotIsTaken(t *testing.T) {
	u, release := holdingUpstream(t, httpfixture.Answer(http.StatusNotFound, ""))
	defer close(release)
	cfg := config(u.URL)
	cfg.ResponseHeaderTimeout = long
	g := start(t, cfg)
	holder := httpfixture.Dial(t, g.addr)
	if err := holder.Send(http.MethodPut, tdPath, nil, []byte("holder"), false); err != nil {
		t.Fatal(err)
	}
	awaitReceived(t, u)
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodDelete, dumpPath("ns", "gc.log.0"), nil, nil, false); err != nil {
		t.Fatal(err)
	}
	requireStatus(t, c, long, http.StatusNotFound)
	if r := awaitReceived(t, u); r.Method != http.MethodDelete {
		t.Fatalf("the upstream got %s", r.Method)
	}
	g.decided(t, long, "forwarded")
}

func TestUploadsInARowUseTwoUpstreamConnections(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	for range 2 {
		if err := c.Send(http.MethodPut, tdPath, nil, []byte("x"), false); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, long, http.StatusCreated)
	}
	if u.Conns() != 2 {
		t.Fatalf("%d upstream connections; want 2", u.Conns())
	}
}

func TestOverCapUploadsAreDrainedAndDiscarded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		chunked bool
		size    int
		perType bool
	}{
		{"declared", false, 1001, false},
		{"chunked", true, 1500, false},
		{"under a per-type cap above the global one", false, 1500, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := httpfixture.StartUpstream(t, answer201)
			cfg := config(u.URL)
			cfg.MaxBodySize = 1000
			if tc.perType {
				cfg.MaxBodySizePerType = map[string]units.ByteSize{"td": 2000}
			}
			g := start(t, cfg)
			c := httpfixture.Dial(t, g.addr)
			body := httpfixture.Pattern(tc.size)
			length := int64(len(body))
			if tc.chunked {
				length = -1
			}
			if err := c.Headers(http.MethodPut, tdPath, nil, length); err != nil {
				t.Fatal(err)
			}
			sendLastByteLate(t, c, body, budget/3)
			if tc.perType {
				requireStatus(t, c, long, http.StatusCreated)
				g.decided(t, long, "forwarded")
				return
			}
			requireStatus(t, c, long, http.StatusNoContent)
			g.decided(t, long, "over_cap")
			testkit.RequireMetric(t, g.reader, dumps.UploadBytes, uploadBytes("td", "over_cap"), int64(tc.size))
			if got := g.sum(t, telemetry.UpstreamErrors, dumpsSurface); got != 0 {
				t.Fatalf("upstream errors %d; the cap is not an upstream fault", got)
			}
			if !tc.chunked && u.Conns() != 0 {
				t.Fatal("a declared over-cap upload dialed the upstream")
			}
		})
	}
}

func TestBoundaryBodies(t *testing.T) {
	for _, b := range testkit.Boundary(1000) {
		t.Run(b.Name, func(t *testing.T) {
			u := httpfixture.StartUpstream(t, answer201)
			cfg := config(u.URL)
			cfg.MaxBodySize = 1000
			g := start(t, cfg)
			c := httpfixture.Dial(t, g.addr)
			if err := c.Send(http.MethodPut, tdPath, nil, b.Data, !b.Declared); err != nil {
				t.Fatal(err)
			}
			want, outcome := http.StatusCreated, "forwarded"
			if len(b.Data) > 1000 {
				want, outcome = http.StatusNoContent, "over_cap"
			}
			requireStatus(t, c, long, want)
			g.decided(t, long, outcome)
		})
	}
}

func TestWithoutAnUpstreamUploadsAreDiscarded(t *testing.T) {
	g := start(t, config(nil), rules.Rule{Match: rules.Match{Namespace: ptr("keep")}, Mode: rules.Passthrough})
	for _, ns := range []string{"keep", "other"} {
		c := httpfixture.Dial(t, g.addr)
		body := []byte("body")
		if err := c.Headers(http.MethodPut, dumpPath(ns, "a.td.txt"), nil, -1); err != nil {
			t.Fatal(err)
		}
		sendLastByteLate(t, c, body, budget/3)
		requireStatus(t, c, long, http.StatusNoContent)
		g.decided(t, long, "discarded")
	}
	testkit.RequireMetric(t, g.reader, telemetry.PassthroughWithoutUpstream, dumpsSurface, 1)
}

func TestChunkedPutArrivesByteIdentical(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	body := httpfixture.Pattern(3<<20 + 7)
	sent := testkit.Do(func() (struct{}, error) {
		return struct{}{}, c.Send(http.MethodPut, tdPath+"?x=1", nil, body, true)
	})
	requireStatus(t, c, long, http.StatusCreated)
	if r := testkit.Await(t, sent, long); r.Err != nil {
		t.Fatal(r.Err)
	}
	r := awaitReceived(t, u)
	if !bytes.Equal(r.Body, body) || !r.Complete {
		t.Fatalf("the upstream got %d bytes; want the %d sent", len(r.Body), len(body))
	}
	if r.URI != tdPath+"?x=1" || r.Header.Get("Content-Length") != "" {
		t.Fatalf("URI %q, Content-Length %q", r.URI, r.Header.Get("Content-Length"))
	}
	g.decided(t, long, "forwarded")
	testkit.RequireMetric(t, g.reader, telemetry.BytesForwarded, dumpsSurface, int64(len(body)))
	testkit.RequireMetric(t, g.reader, telemetry.BytesDiscarded, dumpsSurface, 0)
}

// diagtools builds paths with url.JoinPath, which escapes a space as "%20"
// and leaves "(" and ")" unescaped, and net/url then sets a raw path. The
// upstream receives the bytes the client sent, and the rules read the
// unescaped segments.
func TestEscapedPathCharactersReachTheUpstreamUnchanged(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	base := *u.URL
	base.Path = "/store"
	g := start(t, config(&base), rules.Rule{Match: rules.Match{Namespace: ptr("x (1)")}, Mode: rules.Discard})
	for _, tc := range []struct {
		target string
		status int
		name   string // the file name the upstream stores
	}{
		{dumpPath("ns", "core%20(2)"), http.StatusCreated, "core (2)"},
		{dumpPath("ns", "core%20%282%29"), http.StatusCreated, "core (2)"},
		{dumpPath("ns", "core(2)"), http.StatusCreated, "core(2)"},
		{dumpPath("ns", "core!*'(2)"), http.StatusCreated, "core!*'(2)"},
		{dumpPath("x(1)", "core(2)"), http.StatusCreated, "core(2)"},
		{dumpPath("x%20(1)", "core(2)"), http.StatusNoContent, ""}, // the rule reads the unescaped segment
		{dumpPath("ns", "a%2Fb"), http.StatusBadRequest, ""},
	} {
		c := httpfixture.Dial(t, g.addr)
		if err := c.Send(http.MethodPut, tc.target, nil, []byte("x"), false); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, long, tc.status)
		if tc.status != http.StatusCreated {
			continue
		}
		r := awaitReceived(t, u)
		if r.URI != "/store"+tc.target {
			t.Fatalf("the upstream got %q; want %q", r.URI, "/store"+tc.target)
		}
		stored, err := url.ParseRequestURI(r.URI)
		if err != nil {
			t.Fatal(err)
		}
		if got := path.Base(stored.Path); got != tc.name {
			t.Fatalf("the upstream stores %q; want %q", got, tc.name)
		}
		g.decided(t, long, "forwarded")
	}
}

func TestMultipartPostIsForwardedRaw(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	ct := "multipart/form-data; boundary=XyZ"
	body := []byte("--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"h.hprof\"\r\n\r\n" +
		string(httpfixture.Pattern(1<<20)) + "\r\n--XyZ--\r\n")
	if err := c.Send(http.MethodPost, dumpPath("ns", "h.hprof"), http.Header{"Content-Type": {ct}}, body, false); err != nil {
		t.Fatal(err)
	}
	requireStatus(t, c, long, http.StatusCreated)
	r := awaitReceived(t, u)
	if !bytes.Equal(r.Body, body) || r.Header.Get("Content-Type") != ct ||
		r.Header.Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("the upstream got %d bytes, Content-Type %q, Content-Length %q",
			len(r.Body), r.Header.Get("Content-Type"), r.Header.Get("Content-Length"))
	}
}

func TestInFlightGaugeCountsAnUploadThatHoldsASlot(t *testing.T) {
	u, release := holdingUpstream(t, answer201)
	cfg := config(u.URL)
	cfg.ResponseHeaderTimeout = long
	g := start(t, cfg)
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, tdPath, nil, []byte("x"), false); err != nil {
		t.Fatal(err)
	}
	awaitReceived(t, u)
	testkit.RequireMetric(t, g.reader, dumps.UploadsInFlight, nil, 1)
	close(release)
	requireStatus(t, c, long, http.StatusCreated)
	g.decided(t, long, "forwarded")
	testkit.RequireMetric(t, g.reader, dumps.UploadsInFlight, nil, 0)
}

func TestClientGoneAfterItsBodyGetsNoAnswer(t *testing.T) {
	u := httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
		_, _ = c.Receive()
		c.Stall()
	})
	g := start(t, config(u.URL))
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, tdPath, nil, []byte("x"), false); err != nil {
		t.Fatal(err)
	}
	awaitReceived(t, u)
	c.Abort()
	g.decided(t, budget+margin, "client_aborted")
	if got := g.sum(t, telemetry.UpstreamErrors, dumpsSurface); got != 0 {
		t.Fatalf("upstream errors %d; the client left first", got)
	}
}

func TestRejectPath(t *testing.T) {
	u := httpfixture.StartUpstream(t, answer201)
	g := start(t, config(u.URL))
	for _, tc := range []struct {
		method, target string
		status         int
	}{
		{http.MethodPut, "/diagnostic//ns/a.td.txt", 400},
		{http.MethodPut, "/diagnostic/./a.td.txt", 400},
		{http.MethodPut, "/diagnostic/x/../a.td.txt", 400},
		{http.MethodPut, "/diagnostic/a%2Fb.td.txt", 400},
		{http.MethodPut, "/diagnostic/%2E%2E/a.td.txt", 400},
		{http.MethodPut, "/diagnostic/x%ZZ.td.txt", 400},
		{http.MethodGet, "/api/v1/../diagnostic/a", 400},
		{http.MethodPut, "/diagnosticX/a.td.txt", 404},
		{http.MethodPut, "/health", 404},
		{http.MethodGet, "/diagnostic/a.td.txt", 405},
		{http.MethodPatch, "/diagnostic/a.td.txt", 405},
	} {
		c := httpfixture.Dial(t, g.addr)
		if err := c.Headers(tc.method, tc.target, nil, 10); err != nil {
			t.Fatal(err)
		}
		resp, _ := requireStatus(t, c, long, tc.status)
		if !resp.Close {
			t.Errorf("%s %s: no Connection: close", tc.method, tc.target)
		}
		if tc.status == 405 && resp.Header.Get("Allow") != "PUT, POST, DELETE" {
			t.Errorf("Allow %q", resp.Header.Get("Allow"))
		}
		// The unread body never arrives, so the read deadline ends the connection.
		testkit.RequireEnd(t, c, testkit.EOF, budget+margin)
	}
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, "/diagnostic", nil, []byte("x"), false); err != nil {
		t.Fatal(err)
	}
	requireStatus(t, c, long, http.StatusCreated)
	if u.Conns() != 1 {
		t.Fatalf("%d upstream connections; rejected requests reached the upstream", u.Conns())
	}
}

func TestShutdownWaitsForAnUpload(t *testing.T) {
	u, release := holdingUpstream(t, answer201)
	cfg := config(u.URL)
	cfg.DrainTimeout = long
	cfg.ResponseHeaderTimeout = long
	g := start(t, cfg)
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, tdPath, nil, []byte("x"), false); err != nil {
		t.Fatal(err)
	}
	awaitReceived(t, u)
	done := testkit.Do(func() (struct{}, error) { return struct{}{}, g.srv.Shutdown(context.Background()) })
	close(release)
	requireStatus(t, c, long, http.StatusCreated)
	if r := testkit.Await(t, done, long); r.Err != nil {
		t.Fatalf("Shutdown: %v", r.Err)
	}
}

func TestShutdownClosesAtTheDrainTimeout(t *testing.T) {
	u, release := holdingUpstream(t, answer201)
	defer close(release)
	cfg := config(u.URL)
	cfg.ResponseHeaderTimeout = long
	g := start(t, cfg)
	c := httpfixture.Dial(t, g.addr)
	if err := c.Send(http.MethodPut, tdPath, nil, []byte("x"), false); err != nil {
		t.Fatal(err)
	}
	awaitReceived(t, u)
	done := testkit.Do(func() (struct{}, error) { return struct{}{}, g.srv.Shutdown(context.Background()) })
	r := testkit.Await(t, done, budget+margin)
	if !errors.Is(r.Err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown returned %v; want the drain deadline", r.Err)
	}
	requireNoAnswer(t, c)
}
