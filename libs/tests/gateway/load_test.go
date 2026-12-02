//go:build load

package gateway

import (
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
	// rssPerUpload is the plan's ceiling for the RSS one more concurrent
	// upload adds.
	rssPerUpload = 128 << 10
)

// TestGatewayLoad sends a 10 GB chunked upload through the gateway in
// passthrough, to a sink in the test process, and in discard. In each mode
// it then runs 16 concurrent uploads and compares the peak RSS with the
// single upload's peak: the difference over 15 is the cost of one more
// concurrent upload.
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
					return m.value("profiler_gateway_rules_reload_total", "result", "success") == float64(i+1)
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

			received.Store(0)
			peak16, took16 := uploads(t, gw, gwMetrics, loadConcurrent, loadEach, status)
			assert.Equal(t, forwarded*loadConcurrent*loadEach, received.Load(), "bytes the sink received")
			per := (peak16 - peak1) / (loadConcurrent - 1)
			t.Logf("%s: %d concurrent uploads of 1 GiB in %v, peak RSS %.1f MiB, %.1f KiB per upload",
				mode, loadConcurrent, took16.Round(time.Millisecond), peak16/(1<<20), per/1024)
			assert.Less(t, per, float64(rssPerUpload))
		})
	}
}

// uploads runs n concurrent chunked uploads of size bytes each, requires
// status for each, and returns the peak gateway RSS seen while they ran and
// their duration.
func uploads(t *testing.T, addr, metricsAddr string, n int, size int64, status int) (float64, time.Duration) {
	peak := 0.0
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
				if m, err := tryScrape(metricsAddr); err == nil {
					peak = max(peak, m.value("otelcol_process_memory_rss"))
				}
			}
		}
	}()

	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			url := fmt.Sprintf("http://%s/diagnostic/load-ns/2026/11/30/12/00/00/load-pod_1/%d-%d.hprof.zip",
				addr, time.Now().UnixNano(), i)
			// An unknown length makes the client send the body chunked.
			req, err := http.NewRequest(http.MethodPut, url, &filler{left: size})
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
	require.Positive(t, peak, "no RSS sample of the gateway while the uploads ran")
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
