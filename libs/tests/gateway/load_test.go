//go:build load

package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	loadSize       = 10_000_000_000 // 10 GB, under the default 10GiB max_body_size
	loadConcurrent = 16             // the default max_concurrent_uploads
	loadEach       = 1 << 30
	loadDeadline   = 5 * time.Minute
	// rssCeiling bounds the gateway RSS during each batch. A gateway that
	// buffered a body would exceed it during the first upload. The bound says
	// nothing about the cost of one upload, which the dumps package measures
	// in process.
	rssCeiling = 128 << 20
)

// TestGatewayLoad sends a 10 GB chunked upload through the gateway in
// passthrough, to a sink in the test process, and in discard. In each mode
// it then runs 16 concurrent uploads of 1 GiB. The peak RSS while each batch
// runs must stay below rssCeiling, which shows that the gateway streams the
// bodies. Go seldom returns memory to the system after a peak, so the RSS of
// one batch says little about the next, and the test bounds each peak alone.
func TestGatewayLoad(t *testing.T) {
	s := newStack(t)
	dir := sharedDir(t)
	rulesDir := filepath.Join(dir, "rules")
	require.NoError(t, os.Mkdir(rulesDir, 0o755))
	writeRules(t, rulesDir, "")

	l, port := hostListener(t)
	var received atomic.Int64
	sink := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		received.Add(n)
		w.WriteHeader(http.StatusCreated)
	})}
	go func() { _ = sink.Serve(l) }()
	t.Cleanup(func() { _ = sink.Close() })

	s.gateway(render(t, dir, "load.yaml", "dumps.enabled=true",
		fmt.Sprintf("dumps.upstream=http://host.docker.internal:%d", port),
		"traces.otlp.mode=discard", "traces.jaeger.enabled=false", "traces.zipkin.enabled=false"), rulesDir)
	gw, gwMetrics := s.addr("gw", "8080"), s.addr("gw", "8889")

	for i, mode := range []string{"passthrough", "discard"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "discard" {
				writeRules(t, rulesDir, "rules:\n  - match: { namespace: \"*\" }\n    mode: discard\n")
				eventually(t, gwMetrics, "the rules edit never reloaded", func(m metrics) bool {
					return m.value("profiler_gateway_rules_reload_total", "result", "success") >= float64(i+1)
				})
			}
			// The sink answers 201 to a forwarded upload; the gateway answers
			// 204 to a discarded one.
			status, forwarded := http.StatusCreated, int64(1)
			if mode == "discard" {
				status, forwarded = http.StatusNoContent, 0
			}
			received.Store(0)
			peak1, took := uploads(t, gw, gwMetrics, 1, loadSize, status)
			assert.Equal(t, forwarded*loadSize, received.Load(), "bytes the sink received")
			t.Logf("%s: 10 GB in %v, %.1f MB/s, peak RSS %.1f MiB", mode, took.Round(time.Millisecond),
				loadSize/took.Seconds()/1e6, peak1/(1<<20))
			assert.Less(t, took, loadDeadline)
			assert.Less(t, peak1, float64(rssCeiling), "peak RSS during the 10 GB upload")

			received.Store(0)
			peak16, took16 := uploads(t, gw, gwMetrics, loadConcurrent, loadEach, status)
			assert.Equal(t, forwarded*loadConcurrent*loadEach, received.Load(), "bytes the sink received")
			t.Logf("%s: %d concurrent uploads of 1 GiB in %v, %.1f MB/s, peak RSS %.1f MiB", mode,
				loadConcurrent, took16.Round(time.Millisecond), loadConcurrent*loadEach/took16.Seconds()/1e6,
				peak16/(1<<20))
			assert.Less(t, peak16, float64(rssCeiling), "peak RSS during the concurrent uploads")
		})
	}
}

// uploads runs n concurrent chunked uploads of size bytes each, requires
// status for each, and returns the peak gateway RSS seen while they ran and
// their duration. A scrape counts only when an upload of this batch was
// active both before it started and after it returned, so a sample taken
// after the batch ended cannot set the peak.
func uploads(t *testing.T, addr, metricsAddr string, n int, size int64, status int) (float64, time.Duration) {
	peak, accepted := 0.0, 0
	var active atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				before := active.Load()
				m, err := tryScrape(metricsAddr)
				if err == nil && before > 0 && active.Load() > 0 {
					peak = max(peak, m.value("otelcol_process_memory_rss"))
					accepted++
				}
			}
		}
	}()

	// A stalled upload fails at the deadline instead of holding the test until
	// the package timeout.
	ctx, cancel := context.WithTimeout(t.Context(), loadDeadline)
	defer cancel()
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			active.Add(1)
			defer active.Add(-1)
			url := fmt.Sprintf("http://%s/diagnostic/load-ns/2026/11/30/12/00/00/load-pod_1/%d-%d.hprof.zip",
				addr, time.Now().UnixNano(), i)
			// An unknown length makes the client send the body chunked.
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, &filler{left: size})
			if err != nil {
				errs <- err
				return
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errs <- err
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode != status {
				errs <- fmt.Errorf("upload %d: %s; want %d", i, resp.Status, status)
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	close(stop)
	<-sampled
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Positive(t, accepted, "no RSS sample of the gateway was taken while the uploads ran")
	// A scrape without the RSS series reads as 0, which would pass the ceiling.
	require.Positive(t, peak, "no scrape taken while the uploads ran carried otelcol_process_memory_rss")
	return peak, took
}

// filler reads left bytes of whatever its caller's buffer holds.
type filler struct{ left int64 }

func (f *filler) Read(p []byte) (int, error) {
	if f.left <= 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), f.left))
	f.left -= int64(n)
	return n, nil
}
