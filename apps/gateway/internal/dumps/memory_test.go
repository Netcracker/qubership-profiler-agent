//go:build !race

// The race detector inflates every allocation, so this file builds only
// without it.

package dumps_test

import (
	"io"
	"net/http"
	"runtime"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/testkit/httpfixture"
)

const (
	// concurrentUploads is the default max_concurrent_uploads.
	concurrentUploads = 16
	// perUploadCeiling is the plan's bound on the memory that one more
	// concurrent upload adds to the gateway.
	perUploadCeiling = 128 << 10
	// heldBytes is the part of each body that the clients send before they
	// hold. It is twice the pump buffer, so every buffer on the path holds
	// data.
	heldBytes = 64 << 10
)

// TestConcurrentUploadsCostLessThan128KiBEach measures the live heap and the
// goroutine stacks with one upload in flight and with 16, each held mid-body,
// and bounds the difference over 15. The fixtures run in the same process, so
// the test measures their cost the same way, with the clients connected
// straight to an upstream, and subtracts it.
func TestConcurrentUploadsCostLessThan128KiBEach(t *testing.T) {
	direct := midBodyUpstream(t)
	fixtures := perUpload(t, direct, direct.URL.Host)

	held := midBodyUpstream(t)
	cfg := config(held.URL)
	cfg.MaxConcurrentUploads = concurrentUploads
	cfg.ReadHeaderTimeout, cfg.IdleTimeout, cfg.ResponseHeaderTimeout = long, long, long
	g := start(t, cfg)
	total := perUpload(t, held, g.addr)

	cost := total - fixtures
	t.Logf("per upload: %.1f KiB with the fixtures, %.1f KiB for the fixtures, %.1f KiB for the gateway",
		total/1024, fixtures/1024, cost/1024)
	if cost >= perUploadCeiling {
		t.Fatalf("one more concurrent upload costs %.1f KiB; want less than %d KiB", cost/1024, perUploadCeiling>>10)
	}
}

// holding is an upstream that reads the head and the first heldBytes of each
// body, signals arrived, and waits for release before it reads the rest and
// answers 201.
type holding struct {
	*httpfixture.Upstream
	arrived chan struct{}
	release chan struct{}
}

func midBodyUpstream(t *testing.T) *holding {
	h := &holding{arrived: make(chan struct{}, concurrentUploads), release: make(chan struct{})}
	h.Upstream = httpfixture.StartUpstream(t, func(c *httpfixture.Conn) {
		req, err := http.ReadRequest(c.R)
		if err != nil {
			return
		}
		// io.Discard reads through a pooled buffer, so the fixture
		// allocates none of its own per connection.
		if _, err := io.CopyN(io.Discard, req.Body, heldBytes); err != nil {
			return
		}
		h.arrived <- struct{}{}
		select {
		case <-h.release:
		case <-c.Done():
			return
		}
		if _, err := io.Copy(io.Discard, req.Body); err == nil {
			_ = c.Respond(http.StatusCreated, "")
		}
	})
	return h
}

// perUpload starts concurrentUploads uploads to addr that h holds, and
// returns the memory in use with all of them held, less the memory with the
// first one held, over concurrentUploads-1. It then releases the uploads and
// requires a 201 for each.
func perUpload(t *testing.T, h *holding, addr string) float64 {
	t.Helper()
	body := httpfixture.Pattern(heldBytes)
	clients := make([]*httpfixture.Client, concurrentUploads)
	var first uint64
	for i := range clients {
		c := httpfixture.Dial(t, addr)
		if err := c.Headers(http.MethodPut, tdPath, nil, -1); err != nil {
			t.Fatal(err)
		}
		if err := c.Body(body); err != nil {
			t.Fatal(err)
		}
		clients[i] = c
		if i == 0 {
			awaitArrivals(t, h, 1)
			first = inUse()
		}
	}
	awaitArrivals(t, h, concurrentUploads-1)
	all := inUse()

	close(h.release)
	for _, c := range clients {
		if err := c.End(); err != nil {
			t.Fatal(err)
		}
		requireStatus(t, c, long, http.StatusCreated)
	}
	return (float64(all) - float64(first)) / (concurrentUploads - 1)
}

func awaitArrivals(t *testing.T, h *holding, n int) {
	t.Helper()
	for range n {
		select {
		case <-h.arrived:
		case <-time.After(long):
			t.Fatalf("an upload did not reach the upstream within %v", long)
		}
	}
}

// inUse returns the live heap and the goroutine stacks after two
// collections. The second collection frees what the first one only
// finalized or moved to the sync.Pool victim cache.
func inUse() uint64 {
	runtime.GC()
	runtime.GC()
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64() + s[1].Value.Uint64()
}
