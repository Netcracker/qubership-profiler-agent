package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const minimalSpec = `
run:
  name: t2-bytes
  testid: t2-bytes-test
endpoints:
  k6: http://localhost:6565
  vm: http://localhost:8429
  collector: http://localhost:8081
ramp:
  levels: [10, 20, 40]
  hold:
    plateau:
      series:
        ingest-bytes: sum(rate(profiler_ingest_bytes_total[1m]))
detectors:
  - name: ingest-paused
    kind: sticky-share
    share: 0.05
    query: max(profiler_backpressure_ingest_paused)
`

func writeSpec(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "spec.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o644))
	return path
}

func TestLoadSpecDefaults(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, minimalSpec))
	require.NoError(t, err)
	assert.Equal(t, "t2-bytes", s.Run.Name)
	assert.Equal(t, []int{10, 20, 40}, s.Ramp.Levels)
	assert.Equal(t, 3*time.Minute, s.Ramp.Confirm.Timeout.std())
	assert.Equal(t, 15*time.Minute, s.Ramp.Hold.Max.std())
	assert.Equal(t, 2*time.Minute, s.Ramp.Hold.Plateau.Window.std())
	assert.Equal(t, 0.05, s.Ramp.Hold.Plateau.SlopeTolerance)
	assert.Equal(t, []float64{0.7, 1.0}, s.Pprof.Points)
	assert.Equal(t, []string{"profile", "heap", "goroutine"}, s.Pprof.Profiles)
	assert.Equal(t, "runs", s.Outputs)
}

func TestLoadSpecIngestDefaults(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, `
run: {name: t4, testid: t}
endpoints: {k6: a, vm: b, collector: c}
ramp:
  levels: [20]
  confirm:
    ingest: {bytesPerVU: 19650}
  hold:
    plateau:
      series:
        ingest-bytes: sum(rate(profiler_ingest_bytes_total[1m]))
`))
	require.NoError(t, err)
	ing := s.Ramp.Confirm.Ingest
	assert.Equal(t, 0.25, ing.Tolerance, "tolerance defaults to 0.25")
	assert.Equal(t, "sum(rate(profiler_ingest_bytes_total[1m]))", ing.Query,
		"query defaults to the ingest-bytes plateau series")
}

func TestLoadSpecIngestNeedsAQuery(t *testing.T) {
	body := `
run: {name: t2, testid: t}
endpoints: {k6: a, vm: b, collector: c}
ramp:
  levels: [10]
  confirm:
    ingest: {bytesPerVU: 100}
  hold: {plateau: {series: {x: q}}}
`
	_, err := LoadSpec(writeSpec(t, body))
	require.Error(t, err, "no ingest-bytes plateau series and no explicit query")
}

// TestSpecTemplatesLoad keeps every committed template in ../specs loadable:
// a template that stops parsing is a broken runbook.
func TestSpecTemplatesLoad(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "specs", "*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no spec templates found next to the runner")
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			_, err := LoadSpec(path)
			assert.NoError(t, err)
		})
	}
}

func TestLoadSpecRejects(t *testing.T) {
	for name, mutate := range map[string]string{
		"missing testid": `
run: {name: t2}
endpoints: {k6: a, vm: b, collector: c}
ramp:
  levels: [1]
  hold: {plateau: {series: {x: q}}}
`,
		"non-increasing levels": `
run: {name: t2, testid: t}
endpoints: {k6: a, vm: b, collector: c}
ramp:
  levels: [10, 10]
  hold: {plateau: {series: {x: q}}}
`,
		"unknown detector kind": `
run: {name: t2, testid: t}
endpoints: {k6: a, vm: b, collector: c}
ramp:
  levels: [10]
  hold: {plateau: {series: {x: q}}}
detectors: [{name: d, kind: sometimes, query: q}]
`,
		"unknown field": `
run: {name: t2, testid: t}
endpoints: {k6: a, vm: b, collector: c}
rampp: {}
`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadSpec(writeSpec(t, mutate))
			require.Error(t, err)
		})
	}
}

var (
	minioGroupingRef = regexp.MustCompile(`\b(?:by|without)\s*\(([^)]*)\)`)
	minioMatcherRef  = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*\\?"([^"\\]*)`)
	minioLegendRef   = regexp.MustCompile(`\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}`)

	// allowedMinioLabels lists every label a cdt_minio_* query in the load-test
	// specs and dashboards may reference: the metric's own operation label, the
	// histogram bucket bound, and the Kubernetes scrape labels used here.
	allowedMinioLabels = map[string]bool{
		s3.OperationLabel: true,
		"le":              true,
		"namespace":       true,
		"pod":             true,
	}

	validMinioOperations = map[string]bool{
		s3.OperationGet:        true,
		s3.OperationList:       true,
		s3.OperationPut:        true,
		s3.OperationRemove:     true,
		s3.OperationRemoveMany: true,
	}
)

// Every label referenced on a cdt_minio_* query in the load-test specs and
// dashboards must be a label those series carry (with operations spelled
// [s3.OperationLabel]), and every literal (`=` or `!=`) operation matcher
// value must be one of the exported operation constants. A legend line is
// checked with the query line above it, since the legend names the label the
// query grouped by.
func TestMinioQueriesUseMetricLabel(t *testing.T) {
	var files []string
	for _, pattern := range []string{"../specs/*.yaml", "../dashboards/*.json"} {
		matches, err := filepath.Glob(pattern)
		require.NoError(t, err)
		files = append(files, matches...)
	}
	require.NotEmpty(t, files)

	checked := 0
	for _, file := range files {
		body, err := os.ReadFile(file)
		require.NoError(t, err)
		lines := strings.Split(string(body), "\n")
		for i, line := range lines {
			if !strings.Contains(line, "cdt_minio_") {
				continue
			}
			text := line
			if i+1 < len(lines) && strings.Contains(lines[i+1], "legendFormat") {
				text += "\n" + lines[i+1]
			}
			checked++
			for _, problem := range validateMinioQueryLabels(text) {
				assert.Failf(t, "invalid cdt_minio_* label reference", "%s:%d: %s (%s)",
					file, i+1, problem, strings.TrimSpace(line))
			}
		}
	}
	assert.NotZero(t, checked, "no cdt_minio_ query found in %v", files)
}

func TestValidateMinioQueryLabels(t *testing.T) {
	t.Run("accepts valid labels and operation values", func(t *testing.T) {
		valid := []string{
			`s3-put-latency-p95: histogram_quantile(0.95, sum(rate(cdt_minio_operation_latency_seconds_bucket{namespace="profiler-load", operation="put"}[5m])) by (le))`,
			`"expr": "histogram_quantile(0.95, sum by (le, operation) (rate(cdt_minio_operation_latency_seconds_bucket{namespace=\"$namespace\", pod=~\".*query.*\"}[$__rate_interval])))"` + "\n" + `"legendFormat": "{{operation}}"`,
		}
		for _, q := range valid {
			assert.Empty(t, validateMinioQueryLabels(q), q)
		}
	})

	t.Run("rejects unknown labels and unknown operation values", func(t *testing.T) {
		invalid := []struct {
			name  string
			query string
		}{
			{"short op label", `s3-put-latency-p95: histogram_quantile(0.95, sum(rate(cdt_minio_operation_latency_seconds_bucket{op="put"}[5m])) by (le))`},
			{"legacy operation_type label", `s3-lists: sum(rate(cdt_minio_operation_latency_seconds_count{operation_type="list"}[5m]))`},
			{"unknown grouping label", `"expr": "sum by (method) (rate(cdt_minio_operation_latency_seconds_count{namespace=\"$namespace\"}[$__rate_interval]))"`},
			{"unknown legend label", `"expr": "sum by (operation) (rate(cdt_minio_operation_latency_seconds_count[5m]))"` + "\n" + `"legendFormat": "{{op}}"`},
			{"misspelled operation value", `s3-lists: sum(rate(cdt_minio_operation_latency_seconds_count{namespace="profiler-load", operation="lst"}[5m]))`},
		}
		for _, c := range invalid {
			t.Run(c.name, func(t *testing.T) {
				assert.NotEmpty(t, validateMinioQueryLabels(c.query))
			})
		}
	})
}

// validateMinioQueryLabels reports any label name in text outside
// allowedMinioLabels and any operation matcher value outside
// validMinioOperations.
func validateMinioQueryLabels(text string) []string {
	var problems []string
	for _, m := range minioGroupingRef.FindAllStringSubmatch(text, -1) {
		for _, name := range strings.Split(m[1], ",") {
			name = strings.TrimSpace(name)
			if name != "" && !allowedMinioLabels[name] {
				problems = append(problems, "unknown grouping label "+name)
			}
		}
	}
	for _, m := range minioMatcherRef.FindAllStringSubmatch(text, -1) {
		name, op, val := m[1], m[2], m[3]
		if !allowedMinioLabels[name] {
			problems = append(problems, "unknown matcher label "+name)
			continue
		}
		if name == s3.OperationLabel && (op == "=" || op == "!=") && !validMinioOperations[val] {
			problems = append(problems, "unknown operation value "+val)
		}
	}
	for _, m := range minioLegendRef.FindAllStringSubmatch(text, -1) {
		name := strings.TrimSpace(m[1])
		if name != "" && !allowedMinioLabels[name] {
			problems = append(problems, "unknown legend label "+name)
		}
	}
	return problems
}
