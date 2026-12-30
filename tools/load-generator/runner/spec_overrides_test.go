package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadSpecOverridesFillTheGaps(t *testing.T) {
	path := writeSpec(t, minimalSpec+`
guard:
  generator-cpu:
    query: sum(rate(container_cpu_usage_seconds_total{pod=~"cdt-loader.*"}[1m])) and on() k6_vus{testid="$TESTID"}
context:
  vus: max(k6_vus{testid="$TESTID"})
`)
	s, err := loadSpec(path, specOverrides{TestID: "t2-bytes-20261215T120000Z", Toxiproxy: "http://toxiproxy:8474"})
	require.NoError(t, err)
	assert.Equal(t, "t2-bytes-20261215T120000Z", s.Run.TestID)
	assert.Equal(t, "http://toxiproxy:8474", s.Endpoints.Toxiproxy, "an empty endpoint takes the override")
	assert.Contains(t, s.Guard.GeneratorCPU.Query, `k6_vus{testid="t2-bytes-20261215T120000Z"}`)
	assert.Equal(t, `max(k6_vus{testid="t2-bytes-20261215T120000Z"})`, s.Context["vus"])
}

func TestMaxDurationCoversEveryHold(t *testing.T) {
	s, err := LoadSpec(writeSpec(t, minimalSpec))
	require.NoError(t, err)
	// 3 levels and 2 pprof points at the defaults: confirm 3m, hold.max 15m,
	// a settle of hold.min (3m), 3 profiles of 30 s, and the 15m margin.
	assert.Equal(t, 87*time.Minute, s.maxDuration())
}

// make svt-run gives the Job a deadline of SVT_HOURS (30 by default). Every
// shipped spec must end on its own bound before that, with time left for the
// termination grace and the final sync.
func TestShippedSpecsFitTheDefaultJobDeadline(t *testing.T) {
	paths, err := filepath.Glob("../specs/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			s, err := loadSpec(path, specOverrides{TestID: "t-x"})
			require.NoError(t, err)
			assert.LessOrEqual(t, s.maxDuration(), 30*time.Hour-15*time.Minute)
		})
	}
}

// A spec written for the Job names no endpoints; the Job's URLs are the only
// source, and validation must accept them.
func TestLoadSpecTakesEveryEndpointFromTheJob(t *testing.T) {
	path := writeSpec(t, `
run:
  name: t2-bytes
  testid: t2-bytes-test
ramp:
  levels: [10]
  hold:
    plateau:
      series:
        ingest-bytes: sum(rate(profiler_ingest_bytes_total[1m]))
`)
	_, err := LoadSpec(path)
	require.Error(t, err, "without the Job's URLs the spec has no endpoints")

	s, err := loadSpec(path, specOverrides{
		K6: "http://k6:6565", VM: "http://vm:8429", Collector: "http://collector:8081", Toxiproxy: "http://toxi:8474",
	})
	require.NoError(t, err)
	assert.Equal(t, "http://k6:6565", s.Endpoints.K6)
	assert.Equal(t, "http://vm:8429", s.Endpoints.VM)
	assert.Equal(t, "http://collector:8081", s.Endpoints.Collector)
	assert.Equal(t, "http://toxi:8474", s.Endpoints.Toxiproxy)
}

func TestLoadSpecOverridesReplaceTheSpecsEndpoints(t *testing.T) {
	plain, err := LoadSpec(writeSpec(t, minimalSpec))
	require.NoError(t, err)
	s, err := loadSpec(writeSpec(t, minimalSpec), specOverrides{K6: "http://in-cluster:6565", HelmValues: "/etc/snap.yaml"})
	require.NoError(t, err)
	assert.Equal(t, "http://in-cluster:6565", s.Endpoints.K6, "the Job's endpoint replaces the spec's port-forward")
	assert.Equal(t, plain.Endpoints.VM, s.Endpoints.VM, "an endpoint without an override stays")
	assert.Equal(t, "/etc/snap.yaml", s.HelmValues)
}

func TestTestIDExpandsInEveryQuery(t *testing.T) {
	path := writeSpec(t, `
run:
  name: t2-bytes
  testid: CHANGE-ME
endpoints:
  k6: http://localhost:6565
  vm: http://localhost:8429
  collector: http://localhost:8081
ramp:
  levels: [10]
  confirm:
    connectionsQuery: sum(k6_vdumper_connections{testid="$TESTID"})
    ingest:
      query: sum(rate(k6_vdumper_bytes_total{testid="$TESTID"}[1m]))
  hold:
    plateau:
      series:
        sent-bytes: sum(rate(k6_vdumper_bytes_total{testid="$TESTID"}[1m]))
detectors:
  - name: ack-errors
    kind: sticky-share
    share: 0.05
    query: sum(rate(k6_vdumper_ack_errors_total{testid="$TESTID"}[1m]))
guard:
  generator-cpu:
    query: k6_vus{testid="$TESTID"}
context:
  vus: max(k6_vus{testid="$TESTID"})
`)
	s, err := loadSpec(path, specOverrides{TestID: "t2-x"})
	require.NoError(t, err)

	for name, q := range map[string]string{
		"confirm connections": s.Ramp.Confirm.ConnectionsQuery,
		"confirm ingest":      s.Ramp.Confirm.Ingest.Query,
		"plateau series":      s.Ramp.Hold.Plateau.Series["sent-bytes"],
		"detector":            s.Detectors[0].Query,
		"guard":               s.Guard.GeneratorCPU.Query,
		"context":             s.Context["vus"],
	} {
		assert.Contains(t, q, `testid="t2-x"`, name)
		assert.NotContains(t, q, "$TESTID", name)
	}
}

func TestLoadSpecRefusesATestIDThatCannotKeyTheRegistry(t *testing.T) {
	_, err := loadSpec(writeSpec(t, minimalSpec), specOverrides{TestID: "soak:42"})
	require.ErrorContains(t, err, `run.testid "soak:42"`)
}

func TestLoadSpecRejectsUnexpandedPlaceholdersAndAllowsRegexAnchors(t *testing.T) {
	t.Run("braced TESTID in detector fails naming detector", func(t *testing.T) {
		path := writeSpec(t, minimalSpec+`
  - name: ack-errors
    kind: nonzero
    query: sum(rate(k6_vdumper_ack_errors_total{testid="${TESTID}"}[1m]))
`)
		_, err := loadSpec(path, specOverrides{TestID: "t2-x"})
		require.ErrorContains(t, err, "detector ack-errors")
		assert.ErrorContains(t, err, "${TESTID}")
	})

	t.Run("CHANGE-ME in context query fails naming key", func(t *testing.T) {
		path := writeSpec(t, minimalSpec+`
context:
  vus: max(k6_vus{testid="CHANGE-ME"})
`)
		_, err := loadSpec(path, specOverrides{TestID: "t2-x"})
		require.ErrorContains(t, err, "context.vus")
		assert.ErrorContains(t, err, "CHANGE-ME")
	})

	t.Run("PromQL regex dollar anchor stays valid", func(t *testing.T) {
		path := writeSpec(t, minimalSpec+`
context:
  collector: sum(container_memory_working_set_bytes{pod=~"collector-0$"})
`)
		s, err := loadSpec(path, specOverrides{TestID: "t2-x"})
		require.NoError(t, err)
		assert.Equal(t, `sum(container_memory_working_set_bytes{pod=~"collector-0$"})`, s.Context["collector"])
	})
}
