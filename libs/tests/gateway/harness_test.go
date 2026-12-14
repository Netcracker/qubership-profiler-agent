//go:build smoke_gateway || load

// Package gateway runs the test Collector with both gateway extensions in
// Docker and checks it end to end. The smoke_gateway tag runs the smoke test,
// a merge gate; the load tag runs the 10 GB upload test, a release check.
//
// Run `make smoke-gateway` or `make load-gateway` from the repository root.
// Both targets build the images and binaries the tests take from the
// GATEWAY_* variables below, and the tests need Docker and Helm.
package gateway

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
)

var (
	gatewayImage = envOr("GATEWAY_SMOKE_IMAGE", "gateway-smoke/otelcol:dev")
	dumpsImage   = envOr("GATEWAY_SMOKE_DUMPS_IMAGE", "gateway-smoke/dumps-collector:dev")
	diagtoolsBin = envOr("GATEWAY_SMOKE_DIAGTOOLS", "/tmp/gateway-smoke/diagtools")
	chartDir     = envOr("GATEWAY_SMOKE_CHART", "../../../deploy/charts/gateway")
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// output runs name with args and returns its stdout. It fails the test with
// the combined output when the command fails.
func output(t *testing.T, name string, args ...string) []byte {
	t.Helper()
	var stdout, stderr bytes.Buffer
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	require.NoError(t, cmd.Run(), "%s %s: %s%s", name, strings.Join(args, " "), stdout.String(), stderr.String())
	return stdout.Bytes()
}

// command is output with surrounding white space trimmed.
func command(t *testing.T, name string, args ...string) string {
	t.Helper()
	return strings.TrimSpace(string(output(t, name, args...)))
}

// stack is one Docker network with the containers of one test. Every
// container can reach the test process as host.docker.internal.
type stack struct {
	t       *testing.T
	network string
}

func newStack(t *testing.T) *stack {
	s := &stack{t: t, network: fmt.Sprintf("gwtest-%d", os.Getpid())}
	command(t, "docker", "network", "create", s.network)
	t.Cleanup(func() { _ = exec.Command("docker", "network", "rm", s.network).Run() })
	return s
}

// name prefixes a container name with the network name, so parallel runs on
// one Docker daemon do not collide.
func (s *stack) name(short string) string { return s.network + "-" + short }

// run starts a detached container on the stack's network. ports are container
// ports published on loopback; flags go before the image, args after it. The
// container's logs go to the test log when the test fails.
func (s *stack) run(short string, ports []string, flags []string, image string, args ...string) string {
	s.t.Helper()
	name := s.name(short)
	all := []string{"run", "-d", "--name", name, "--network", s.network,
		"--add-host", "host.docker.internal:host-gateway"}
	for _, p := range ports {
		all = append(all, "-p", "127.0.0.1::"+p)
	}
	all = append(all, flags...)
	all = append(all, image)
	all = append(all, args...)
	command(s.t, "docker", all...)
	s.t.Cleanup(func() {
		if s.t.Failed() {
			out, _ := exec.Command("docker", "logs", "--tail", "100", name).CombinedOutput()
			s.t.Logf("logs of %s:\n%s", name, out)
		}
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	return name
}

// stop removes a container before the test ends.
func (s *stack) stop(short string) {
	command(s.t, "docker", "rm", "-f", s.name(short))
}

// addr returns the loopback address a container port is published on.
func (s *stack) addr(short, port string) string {
	s.t.Helper()
	out := command(s.t, "docker", "port", s.name(short), port+"/tcp")
	return strings.Split(out, "\n")[0]
}

// gateway starts the test Collector with config, mounting rulesDir at the
// chart's rules path, and waits for /probes/ready. Both paths must be
// readable by the image's nonroot user.
func (s *stack) gateway(config, rulesDir string) {
	s.t.Helper()
	s.run("gw", []string{"4317", "4318", "14250", "14268", "9411", "8080", "1715", "8888", "8889"},
		[]string{"-v", config + ":/conf/otel.yaml:ro", "-v", rulesDir + ":/etc/gateway/rules:ro"},
		gatewayImage, "--config=/conf/otel.yaml")
	waitHTTP(s.t, "http://"+s.addr("gw", "8888")+"/probes/ready")
}

// waitHTTP polls url until it answers 200.
func waitHTTP(t *testing.T, url string) {
	t.Helper()
	require.Eventually(t, func() bool {
		resp, err := http.Get(url)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, time.Minute, 200*time.Millisecond, "%s never answered 200", url)
}

// render writes the Collector config of the gateway chart with the given
// --set values to dir/name and returns its path.
func render(t *testing.T, dir, name string, sets ...string) string {
	t.Helper()
	args := []string{"template", "gateway", chartDir, "--set", "image.tag=smoke",
		"--show-only", "templates/configmap.yaml"}
	for _, s := range sets {
		args = append(args, "--set", s)
	}
	out := command(t, "helm", args...)
	// otel.yaml is the last key under data, indented by four spaces.
	_, cfg, ok := strings.Cut(out, "  otel.yaml: |\n")
	require.True(t, ok, "no otel.yaml in the rendered ConfigMap:\n%s", out)
	var b strings.Builder
	for _, line := range strings.Split(cfg, "\n") {
		b.WriteString(strings.TrimPrefix(line, "    "))
		b.WriteByte('\n')
	}
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(b.String()), 0o644))
	return path
}

// sharedDir returns a temporary directory that the containers' users can
// read: t.TempDir creates it with mode 0700.
func sharedDir(t *testing.T) string {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o755))
	return dir
}

// writeRules replaces dir/rules.yaml with an atomic rename, the way the
// kubelet swaps a ConfigMap directory.
func writeRules(t *testing.T, dir, rules string) {
	t.Helper()
	tmp := filepath.Join(dir, ".rules.yaml.tmp")
	require.NoError(t, os.WriteFile(tmp, []byte(rules), 0o644))
	require.NoError(t, os.Rename(tmp, filepath.Join(dir, "rules.yaml")))
}

// family is one metric family of a scrape.
type family struct {
	typ    string
	series []series
}

type series struct {
	labels map[string]string
	value  float64
}

// metrics is one scrape of a Prometheus text endpoint, by family name.
type metrics map[string]family

func scrape(t *testing.T, addr string) metrics {
	t.Helper()
	m, err := tryScrape(addr)
	require.NoError(t, err)
	return m
}

// tryScrape is scrape for callers off the test goroutine, such as the
// conditions of require.Eventually.
// scrapeClient bounds each scrape, so a stalled metrics endpoint cannot hold a
// test until the package timeout.
var scrapeClient = &http.Client{Timeout: 10 * time.Second}

func tryScrape(addr string) (metrics, error) {
	resp, err := scrapeClient.Get("http://" + addr + "/metrics")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	mfs, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, err
	}
	m := metrics{}
	for name, mf := range mfs {
		f := family{typ: mf.GetType().String()}
		for _, s := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range s.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			v := s.GetCounter().GetValue() + s.GetGauge().GetValue() + s.GetUntyped().GetValue()
			f.series = append(f.series, series{labels: labels, value: v})
		}
		m[name] = f
	}
	return m, nil
}

// value sums the series of name whose labels include every name and value
// pair in labels.
func (m metrics) value(name string, labels ...string) float64 {
	sum := 0.0
	for _, s := range m[name].series {
		match := true
		for i := 0; i+1 < len(labels); i += 2 {
			match = match && s.labels[labels[i]] == labels[i+1]
		}
		if match {
			sum += s.value
		}
	}
	return sum
}

// eventually polls a scrape of addr until cond holds.
func eventually(t *testing.T, addr, what string, cond func(metrics) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		m, err := tryScrape(addr)
		return err == nil && cond(m)
	}, time.Minute, 250*time.Millisecond, what)
}

// hostListener listens on every interface, so containers reach it through
// host.docker.internal, and returns it with its port.
func hostListener(t *testing.T) (net.Listener, int) {
	t.Helper()
	l, err := net.Listen("tcp4", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, l.Addr().(*net.TCPAddr).Port
}
