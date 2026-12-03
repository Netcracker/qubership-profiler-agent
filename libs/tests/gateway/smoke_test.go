//go:build smoke_gateway

package gateway

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/emulator"
	wireio "github.com/Netcracker/qubership-profiler-agent/libs/wire/io"
	model "github.com/Netcracker/qubership-profiler-agent/libs/wire/protocol"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/server"
	"github.com/Netcracker/qubership-profiler-backend/libs/tests/integration"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	smokeNamespace = "smoke-ns"
	smokePod       = "smoke-pod_1764547200000"
	agentCount     = 10
	discardAll     = "rules:\n  - match: { namespace: \"*\" }\n    mode: discard\n"
	passthroughAll = "rules:\n  - match: { namespace: \"*\" }\n    mode: passthrough\n"
)

// recorderConfig is the Collector config of the recording upstream: an OTLP
// gRPC receiver whose accepted spans the test counts on :8889/metrics.
const recorderConfig = `receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
exporters:
  nop: {}
service:
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [nop]
  telemetry:
    metrics:
      readers:
        - pull:
            exporter:
              prometheus:
                host: 0.0.0.0
                port: 8889
`

// TestGatewaySmoke covers the merge rows of the plan's §14.5. The first
// gateway renders the chart with both extensions in passthrough, and a rules
// edit then moves dumps and agent sessions to discard. The second gateway
// renders every trace protocol in discard and has no dumps or TCP upstream.
func TestGatewaySmoke(t *testing.T) {
	s := newStack(t)
	dir := sharedDir(t)
	rulesDir := filepath.Join(dir, "rules")
	require.NoError(t, os.Mkdir(rulesDir, 0o755))
	writeRules(t, rulesDir, "")

	recorder := filepath.Join(dir, "recorder.yaml")
	require.NoError(t, os.WriteFile(recorder, []byte(recorderConfig), 0o644))
	s.run("rec", []string{"8889"}, []string{"-v", recorder + ":/conf/otel.yaml:ro"}, gatewayImage, "--config=/conf/otel.yaml")
	s.run("dc", []string{"8080"}, []string{"-e", "DIAG_PV_MOUNT_PATH=/diag"}, dumpsImage)
	collector, collectorPort := startCollector(t)
	waitHTTP(t, "http://"+s.addr("rec", "8889")+"/metrics")
	waitHTTP(t, "http://"+s.addr("dc", "8080")+"/probes/ready")

	s.gateway(render(t, dir, "passthrough.yaml",
		"dumps.enabled=true", "tcp.enabled=true",
		"traces.upstream.endpoint="+s.name("rec")+":4317",
		"dumps.upstream=http://"+s.name("dc")+":8080",
		fmt.Sprintf("tcp.upstream=host.docker.internal:%d", collectorPort)), rulesDir)
	gwMetrics := s.addr("gw", "8889")

	t.Run("idle RSS", func(t *testing.T) {
		// Let start-up garbage settle before the reading.
		time.Sleep(5 * time.Second)
		rss := scrape(t, gwMetrics).value("otelcol_process_memory_rss")
		require.Positive(t, rss)
		line := fmt.Sprintf("Gateway idle RSS: %.1f MiB (%.0f bytes)", rss/(1<<20), rss)
		t.Log(line)
		if summary := os.Getenv("GITHUB_STEP_SUMMARY"); summary != "" {
			f, err := os.OpenFile(summary, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
			require.NoError(t, err)
			_, _ = fmt.Fprintln(f, line)
			_ = f.Close()
		}
	})

	t.Run("spans pass through", func(t *testing.T) {
		rec := s.addr("rec", "8889")
		for _, ss := range spanSenders {
			before := acceptedSpans(scrape(t, rec))
			require.NoError(t, ss.send(s.addr("gw", ss.port)), ss.protocol)
			eventually(t, rec, ss.protocol+" span never reached the upstream", func(m metrics) bool {
				return acceptedSpans(m) == before+1
			})
		}
	})

	t.Run("dumps collector answers only after the last body byte", func(t *testing.T) {
		pausedUpload(t, s.addr("dc", "8080"))
	})

	t.Run("diagtools uploads pass through", func(t *testing.T) {
		before := storedFiles(t, s)
		sent := diagtoolsScan(t, s.addr("gw", "8080"))
		after := storedFiles(t, s)
		require.Len(t, after, len(before)+len(sent), "stored files: %v", after)
		// diagtools sends each file to /diagnostic/<namespace>/<date>/<pod>/<file>,
		// where <pod> is the content of pod.name with surrounding space trimmed,
		// and the dumps collector stores it at the same path under /diag.
		nsDir := "/diag/diagnostic/" + smokeNamespace + "/"
		pod := strings.TrimSpace(smokePod)
		// The new stored path of each sent file, by its key in sent.
		stored := map[string]string{}
		for _, path := range after {
			if slices.Contains(before, path) {
				continue
			}
			require.True(t, strings.HasPrefix(path, nsDir) && filepath.Base(filepath.Dir(path)) == pod,
				"stored path %s is not under %s<date>/%s/", path, nsDir, pod)
			name := filepath.Base(path)
			if strings.HasSuffix(name, ".hprof.zip") {
				name = "heap.hprof"
			}
			stored[name] = path
		}
		for name := range sent {
			require.Contains(t, stored, name, "no stored file for %s under %s<date>/%s/: %v", name, nsDir, pod, after)
		}
		for name, path := range stored {
			got := output(t, "docker", "exec", s.name("dc"), "cat", path)
			if name == "heap.hprof" {
				got = unzipOne(t, got)
			}
			assert.Equal(t, sent[name], got, "stored bytes of %s", path)
		}
		m := scrape(t, gwMetrics)
		for _, typ := range []string{"hprof", "td", "gc"} {
			assert.Positive(t, m.value("profiler_gateway_upload_bytes_total", "dump_type", typ, "outcome", "forwarded"), typ)
		}
	})

	agents := make([]*emulator.AgentConnection, agentCount)
	t.Run("agents pass through", func(t *testing.T) {
		for i := range agents {
			ac, err := dialAgent(s.addr("gw", "1715"), fmt.Sprintf("agent-%d_1764547200000", i))
			require.NoError(t, err)
			agents[i] = ac
			require.NoError(t, flushData(ac), "agent %d", i)
		}
		assert.EqualValues(t, agentCount, collector.handshakes.Load())
		eventually(t, gwMetrics, "passthrough sessions", func(m metrics) bool {
			return m.value("profiler_gateway_connections_active", "mode", "passthrough") == agentCount
		})
	})

	t.Run("a rules edit moves every agent to discard", func(t *testing.T) {
		// The watcher can coalesce or split the events of one write, so each
		// surface reloads at least once more than before it.
		before := scrape(t, gwMetrics)
		tcpBefore := before.value("profiler_gateway_rules_reload_total", "surface", "tcp", "result", "success")
		dumpsBefore := before.value("profiler_gateway_rules_reload_total", "surface", "dumps", "result", "success")
		writeRules(t, rulesDir, discardAll)
		eventually(t, gwMetrics, "the rules edit never reloaded", func(m metrics) bool {
			return m.value("profiler_gateway_rules_reload_total", "surface", "tcp", "result", "success") >= tcpBefore+1 &&
				m.value("profiler_gateway_rules_reload_total", "surface", "dumps", "result", "success") >= dumpsBefore+1
		})
		for i, ac := range agents {
			// The gateway resets the session; the agent notices on its next exchange.
			require.Eventually(t, func() bool { return flushData(ac) != nil }, 30*time.Second, 100*time.Millisecond,
				"agent %d was never reset", i)
			_ = ac.Close()
			ac, err := dialAgent(s.addr("gw", "1715"), fmt.Sprintf("agent-%d_1764547200000", i))
			require.NoError(t, err, "agent %d reconnect", i)
			require.NoError(t, flushData(ac), "agent %d acks in discard", i)
			agents[i] = ac
		}
		assert.EqualValues(t, agentCount, collector.handshakes.Load(), "a discarded session reached the upstream")
		m := scrape(t, gwMetrics)
		assert.EqualValues(t, agentCount, m.value("profiler_gateway_connections_active", "mode", "discard"))
		assert.EqualValues(t, agentCount, m.value("profiler_gateway_connections_closed_total", "reason", "reload"))
		for _, ac := range agents {
			_ = ac.Close()
		}
	})

	t.Run("diagtools uploads are discarded", func(t *testing.T) {
		before := storedFiles(t, s)
		diagtoolsScan(t, s.addr("gw", "8080"))
		assert.Equal(t, before, storedFiles(t, s), "a discarded upload reached the store")
		m := scrape(t, gwMetrics)
		for _, typ := range []string{"hprof", "td", "gc"} {
			assert.Positive(t, m.value("profiler_gateway_upload_bytes_total", "dump_type", typ, "outcome", "discarded"), typ)
		}
	})

	t.Run("a stopped dumps collector gets 502", func(t *testing.T) {
		dumpsBefore := scrape(t, gwMetrics).value("profiler_gateway_rules_reload_total", "surface", "dumps",
			"result", "success")
		writeRules(t, rulesDir, "")
		eventually(t, gwMetrics, "the rules edit never reloaded", func(m metrics) bool {
			return m.value("profiler_gateway_rules_reload_total", "surface", "dumps", "result", "success") >=
				dumpsBefore+1
		})
		s.stop("dc")
		req, err := http.NewRequest(http.MethodPut, "http://"+s.addr("gw", "8080")+
			"/diagnostic/"+smokeNamespace+"/2026/11/30/12/00/00/"+smokePod+"/20261130T120000.td.txt", strings.NewReader("td"))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadGateway, resp.StatusCode)
		assert.EqualValues(t, 1, scrape(t, gwMetrics).value("profiler_gateway_upstream_errors_total", "surface", "dumps"))
	})

	first := scrape(t, gwMetrics)
	s.stop("gw")

	writeRules(t, rulesDir, passthroughAll)
	s.gateway(render(t, dir, "all-discard.yaml",
		"dumps.enabled=true", "tcp.enabled=true",
		// The recorder as upstream makes a forwarding discard pipeline visible there.
		"traces.upstream.endpoint="+s.name("rec")+":4317",
		"traces.otlp.mode=discard", "traces.jaeger.mode=discard", "traces.zipkin.mode=discard",
		"dumps.mode=discard", "dumps.upstream=", "tcp.mode=discard", "tcp.upstream="), rulesDir)
	gwMetrics = s.addr("gw", "8889")

	t.Run("spans are discarded", func(t *testing.T) {
		rec := s.addr("rec", "8889")
		before := acceptedSpans(scrape(t, rec))
		require.NoError(t, sendSpans(s, "gw"))
		eventually(t, gwMetrics, "the gateway receivers never accepted every span", func(m metrics) bool {
			return acceptedSpans(m) == float64(len(spanSenders))
		})
		// The passthrough pipelines exported within a second; give a leak twice that.
		time.Sleep(2 * time.Second)
		assert.Equal(t, before, acceptedSpans(scrape(t, rec)), "a discarded span reached the upstream")
	})

	t.Run("passthrough rules without an upstream discard", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPut, "http://"+s.addr("gw", "8080")+
			"/diagnostic/"+smokeNamespace+"/2026/11/30/12/00/00/"+smokePod+"/20261130T120000.td.txt", strings.NewReader("td"))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusNoContent, resp.StatusCode)
		ac, err := dialAgent(s.addr("gw", "1715"), "agent-orphan_1764547200000")
		require.NoError(t, err)
		require.NoError(t, flushData(ac))
		_ = ac.Close()
		m := scrape(t, gwMetrics)
		assert.EqualValues(t, 1, m.value("profiler_gateway_passthrough_without_upstream_total", "surface", "dumps"))
		assert.EqualValues(t, 1, m.value("profiler_gateway_passthrough_without_upstream_total", "surface", "tcp"))
	})

	t.Run("exposition", func(t *testing.T) {
		checkExposition(t, first, scrape(t, gwMetrics))
	})
}

// acceptedSpans sums the spans every receiver of a Collector accepted.
func acceptedSpans(m metrics) float64 {
	return m.value("otelcol_receiver_accepted_spans")
}

// pausedUpload sends a chunked PUT to the dumps collector, pauses after the
// first chunk, and checks that no answer arrives before the last chunk.
func pausedUpload(t *testing.T, addr string) {
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = fmt.Fprintf(conn, "PUT /diagnostic/%s/2026/11/30/12/00/00/%s/pause.td.txt HTTP/1.1\r\n"+
		"Host: dumps\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nfirst\r\n", smokeNamespace, smokePod)
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	n, err := conn.Read(make([]byte, 1))
	var netErr net.Error
	require.True(t, errors.As(err, &netErr) && netErr.Timeout(), "answered mid-body: %d bytes, %v", n, err)

	_, err = io.WriteString(conn, "4\r\nlast\r\n0\r\n\r\n")
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, 2, resp.StatusCode/100, "status after the last byte: %s", resp.Status)
}

// storedFiles lists the files the dumps collector holds in its volume.
func storedFiles(t *testing.T, s *stack) []string {
	out := command(t, "docker", "exec", s.name("dc"), "find", "/diag/diagnostic", "-type", "f")
	files := strings.Fields(out)
	sort.Strings(files)
	return files
}

// diagtoolsScan writes a heap dump, a thread dump, and a rotated GC log, runs
// `diagtools scan` against the gateway at addr, and checks that diagtools
// deleted every file, which it does only after a 2xx. It returns the bytes it
// wrote by the file name the store keeps; the heap dump goes as a zip.
func diagtoolsScan(t *testing.T, addr string) map[string][]byte {
	dir := t.TempDir()
	dumps, home := filepath.Join(dir, "dumps"), filepath.Join(dir, "home")
	require.NoError(t, os.Mkdir(dumps, 0o755))
	require.NoError(t, os.Mkdir(home, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(home, "pod.name"), []byte(smokePod), 0o644))
	heap := make([]byte, 256<<10)
	_, _ = rand.Read(heap)
	sent := map[string][]byte{
		"heap.hprof":             heap,
		"20261130T120000.td.txt": []byte("\"main\" #1 prio=5 os_prio=0 tid=0x1 nid=0x1 runnable\n"),
		"gc.log.0":               []byte("[0.010s][info][gc] Using G1\n"),
	}
	for name, b := range sent {
		require.NoError(t, os.WriteFile(filepath.Join(dumps, name), b, 0o644))
	}

	cmd := exec.Command(diagtoolsBin, "scan",
		dumps+"/*.hprof*", dumps+"/*.td.txt", dumps+"/gc.log.*")
	cmd.Env = append(os.Environ(),
		// diagtools appends the namespace to a host without a dot; an IP has dots.
		"NC_DIAGNOSTIC_AGENT_SERVICE=http://"+addr,
		"CLOUD_NAMESPACE="+smokeNamespace,
		"NC_DIAGNOSTIC_FOLDER="+home,
		"NC_DIAGNOSTIC_LOGS_FOLDER="+filepath.Join(dir, "log"),
		"LOG_TO_CONSOLE=true")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "diagtools: %s", out)
	left, err := filepath.Glob(filepath.Join(dumps, "*"))
	require.NoError(t, err)
	require.Empty(t, left, "diagtools kept files it did not upload:\n%s", out)
	return sent
}

func unzipOne(t *testing.T, b []byte) []byte {
	zr, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	require.NoError(t, err)
	require.Len(t, zr.File, 1)
	f, err := zr.File[0].Open()
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	out, err := io.ReadAll(f)
	require.NoError(t, err)
	return out
}

// upstreamCollector is the profiler collector's own wire server, run in the
// test process, counting the handshakes that reach it.
type upstreamCollector struct {
	*integration.MockServerListener
	handshakes atomic.Int32
}

func (u *upstreamCollector) RegisterPod(pod *server.ConnectedPod) error {
	u.handshakes.Add(1)
	return u.MockServerListener.RegisterPod(pod)
}

func startCollector(t *testing.T) (*upstreamCollector, int) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	u := &upstreamCollector{MockServerListener: integration.CreateMockServerListener()}
	sc := server.PrepareServer(ctx, server.ConnectionOpts{Timeout: server.DefaultAgentTimeout}, u)
	go func() { _ = sc.Start(ctx) }()
	t.Cleanup(sc.Stop)
	require.Eventually(t, func() bool { return sc.Addr() != nil }, 10*time.Second, 10*time.Millisecond)
	return u, sc.Addr().(*net.TCPAddr).Port
}

// dialAgent connects an emulated agent and completes its handshake.
func dialAgent(addr, pod string) (*emulator.AgentConnection, error) {
	ac := emulator.PrepareAgent(context.Background(), nil, integration.CreateMockAgentListener(), pod).
		Prepare(emulator.ConnectionOpts{ProtocolAddress: addr, Timeout: wireio.TcpTimeout{
			ConnectTimeout: 5 * time.Second,
			SessionTimeout: 10 * time.Minute,
			ReadTimeout:    5 * time.Second,
			WriteTimeout:   5 * time.Second,
		}})
	if err := ac.Connect(); err != nil {
		return nil, err
	}
	if err := ac.InitializeConnection(model.PROTOCOL_VERSION_V3, smokeNamespace, "smoke-svc", pod); err != nil {
		_ = ac.Close()
		return nil, err
	}
	return ac, nil
}

// flushData opens a dictionary stream, sends five RCV_DATA commands, flushes,
// and waits for every ack.
func flushData(ac *emulator.AgentConnection) error {
	handle, err := ac.CommandInitStream(model.StreamDictionary, 0, false)
	if err != nil {
		return err
	}
	for i := 0; i < 5; i++ {
		if err := ac.CommandRcvData(model.StreamDictionary, handle, []byte("word")); err != nil {
			return err
		}
	}
	if err := ac.Flush(); err != nil {
		return err
	}
	return ac.WaitForAcks()
}
